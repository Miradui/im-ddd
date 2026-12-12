package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

const (
	seqKeyPrefix      = "im:seq:conv:"
	seqInitLockPrefix = "im:lock:seq_init:"

	defaultSeqInitLockTTL    = 5 * time.Second
	defaultSeqInitRetryDelay = 15 * time.Millisecond
	defaultSeqInitMaxRetries = 50
)

// Compile-time port conformance assertion.
var _ outbound.SequenceAllocator = (*SequenceAllocator)(nil)

// MaxSeqLoader queries the authoritative persistence store (MongoDB) for the highest
// persisted sequence number of a conversation when Redis lacks the sequence key.
type MaxSeqLoader interface {
	MaxSeq(ctx context.Context, convID string) (uint64, error)
}

var (
	// incrIfExistsScript atomically checks whether KEYS[1] exists; if so, increments and returns it.
	// Returning -1 signals a cold-start cache miss requiring DB recovery under a distributed lock.
	incrIfExistsScript = goredis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then
	return redis.call('INCR', KEYS[1])
end
return -1
`)

	// initAndIncrScript atomically seeds KEYS[1] with ARGV[1] if absent (NX), then increments and returns it.
	initAndIncrScript = goredis.NewScript(`
redis.call('SET', KEYS[1], ARGV[1], 'NX')
return redis.call('INCR', KEYS[1])
`)

	// releaseLockScript deletes KEYS[1] only if its value still matches the caller's lock token.
	releaseLockScript = goredis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
	return redis.call('DEL', KEYS[1])
end
return 0
`)
)

// SequenceAllocator implements Redis-backed atomic sequence allocation with safe MongoDB
// cold-start recovery so Redis restarts never reset per-conversation sequences to 1.
type SequenceAllocator struct {
	client     goredis.UniversalClient
	loader     MaxSeqLoader
	lockTTL    time.Duration
	retryDelay time.Duration
	maxRetries int
}

// NewSequenceAllocator constructs a SequenceAllocator backed by Redis and a MongoDB MaxSeqLoader.
func NewSequenceAllocator(client goredis.UniversalClient, loader MaxSeqLoader) *SequenceAllocator {
	return &SequenceAllocator{
		client:     client,
		loader:     loader,
		lockTTL:    defaultSeqInitLockTTL,
		retryDelay: defaultSeqInitRetryDelay,
		maxRetries: defaultSeqInitMaxRetries,
	}
}

// NextSeq returns the next strictly increasing sequence number for convID.
func (a *SequenceAllocator) NextSeq(ctx context.Context, convID model.ConversationID) (uint64, error) {
	if a == nil || a.client == nil {
		return 0, errors.New("redis seq allocator: nil client")
	}
	if a.loader == nil {
		return 0, errors.New("redis seq allocator: nil max seq loader")
	}
	if convID.IsZero() {
		return 0, model.ErrInvalidConversationID
	}

	seqKey := seqKeyPrefix + convID.String()
	lockKey := seqInitLockPrefix + convID.String()

	// Fast path: key already exists in Redis -> atomic INCR.
	if seq, hit, err := a.tryFastIncr(ctx, seqKey); err != nil {
		return 0, err
	} else if hit {
		return seq, nil
	}

	// Cold-start recovery path: acquire short distributed lock -> load max seq from MongoDB -> SET NX + INCR.
	for attempt := 0; attempt < a.maxRetries; attempt++ {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}

		token := newLockToken()
		acquired, err := a.client.SetNX(ctx, lockKey, token, a.lockTTL).Result()
		if err != nil {
			return 0, fmt.Errorf("redis seq allocator: acquire init lock %s: %w", lockKey, err)
		}

		if acquired {
			defer func() {
				unlockCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_, _ = releaseLockScript.Run(unlockCtx, a.client, []string{lockKey}, token).Result()
			}()

			// Double-check in case another node initialized right before we acquired the lock.
			if seq, hit, err := a.tryFastIncr(ctx, seqKey); err != nil {
				return 0, err
			} else if hit {
				return seq, nil
			}

			maxSeq, err := a.loader.MaxSeq(ctx, convID.String())
			if err != nil {
				return 0, fmt.Errorf("redis seq allocator: load max seq for %s: %w", convID.String(), err)
			}

			nextVal, err := initAndIncrScript.Run(ctx, a.client, []string{seqKey}, maxSeq).Int64()
			if err != nil {
				return 0, fmt.Errorf("redis seq allocator: init and incr %s: %w", seqKey, err)
			}
			if nextVal <= 0 {
				return 0, fmt.Errorf("redis seq allocator: invalid seq %d for %s", nextVal, convID.String())
			}
			return uint64(nextVal), nil
		}

		// Another instance holds the init lock: wait briefly and retry fast path.
		timer := time.NewTimer(a.retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, ctx.Err()
		case <-timer.C:
		}

		if seq, hit, err := a.tryFastIncr(ctx, seqKey); err != nil {
			return 0, err
		} else if hit {
			return seq, nil
		}
	}

	return 0, fmt.Errorf("redis seq allocator: timed out waiting for seq initialization of %s", convID.String())
}

func (a *SequenceAllocator) tryFastIncr(ctx context.Context, seqKey string) (uint64, bool, error) {
	res, err := incrIfExistsScript.Run(ctx, a.client, []string{seqKey}).Int64()
	if err != nil {
		return 0, false, fmt.Errorf("redis seq allocator: fast incr %s: %w", seqKey, err)
	}
	if res < 0 {
		return 0, false, nil
	}
	return uint64(res), true, nil
}

func newLockToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("lock-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}
