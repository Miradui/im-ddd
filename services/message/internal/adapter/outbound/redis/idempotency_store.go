package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

const (
	idempKeyPrefix  = "im:idemp:msg:"
	defaultIdempTTL = 10 * time.Minute
)

// Compile-time port conformance assertions.
var (
	_ outbound.IdempotencyStore      = (*IdempotencyStore)(nil)
	_ outbound.BatchIdempotencyStore = (*IdempotencyStore)(nil)
)

type idempotencyCacheValue struct {
	MsgID          uint64 `json:"msg_id"`
	ConversationID string `json:"conv_id"`
	Seq            uint64 `json:"seq"`
	ServerTsMs     int64  `json:"server_ts_ms"`
}

// IdempotencyStore caches recent send acknowledgments in Redis under
// im:idemp:msg:{sender_id}:{client_msg_id} with a 10-minute default TTL.
type IdempotencyStore struct {
	client goredis.UniversalClient
	ttl    time.Duration
}

// NewIdempotencyStore constructs a Redis-backed IdempotencyStore.
func NewIdempotencyStore(client goredis.UniversalClient, ttl time.Duration) *IdempotencyStore {
	if ttl <= 0 {
		ttl = defaultIdempTTL
	}
	return &IdempotencyStore{
		client: client,
		ttl:    ttl,
	}
}

// Get retrieves a cached send acknowledgment if present.
func (s *IdempotencyStore) Get(ctx context.Context, senderID uint64, clientMsgID string) (*outbound.IdempotencyRecord, bool, error) {
	if s == nil || s.client == nil {
		return nil, false, errors.New("redis idempotency store: nil client")
	}
	key := formatIdempKey(senderID, clientMsgID)
	raw, err := s.client.Get(ctx, key).Bytes()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("redis idempotency store: get %s: %w", key, err)
	}

	var val idempotencyCacheValue
	if err := json.Unmarshal(raw, &val); err != nil {
		return nil, false, fmt.Errorf("redis idempotency store: unmarshal %s: %w", key, err)
	}

	return &outbound.IdempotencyRecord{
		MsgID:          val.MsgID,
		ConversationID: val.ConversationID,
		Seq:            val.Seq,
		ServerTsMs:     val.ServerTsMs,
	}, true, nil
}

// Set stores a send acknowledgment in Redis with the configured TTL.
func (s *IdempotencyStore) Set(ctx context.Context, senderID uint64, clientMsgID string, rec outbound.IdempotencyRecord) error {
	if s == nil || s.client == nil {
		return errors.New("redis idempotency store: nil client")
	}
	key := formatIdempKey(senderID, clientMsgID)
	data, err := json.Marshal(idempotencyCacheValue{
		MsgID:          rec.MsgID,
		ConversationID: rec.ConversationID,
		Seq:            rec.Seq,
		ServerTsMs:     rec.ServerTsMs,
	})
	if err != nil {
		return fmt.Errorf("redis idempotency store: marshal %s: %w", key, err)
	}
	if err := s.client.Set(ctx, key, data, s.ttl).Err(); err != nil {
		return fmt.Errorf("redis idempotency store: set %s: %w", key, err)
	}
	return nil
}

// GetMany fetches cached send acknowledgments for all keys in a single Redis MGET round-trip.
// Missing or unreadable entries are returned as nil at their corresponding index.
func (s *IdempotencyStore) GetMany(ctx context.Context, keys []outbound.IdempotencyKey) ([]*outbound.IdempotencyRecord, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if s == nil || s.client == nil {
		return nil, errors.New("redis idempotency store: nil client")
	}

	redisKeys := make([]string, len(keys))
	for i, k := range keys {
		redisKeys[i] = formatIdempKey(k.SenderID, k.ClientMsgID)
	}
	rawVals, err := s.client.MGet(ctx, redisKeys...).Result()
	if err != nil {
		return nil, fmt.Errorf("redis idempotency store: mget (%d keys): %w", len(keys), err)
	}

	out := make([]*outbound.IdempotencyRecord, len(keys))
	for i, raw := range rawVals {
		if i >= len(out) || raw == nil {
			continue
		}
		var b []byte
		switch v := raw.(type) {
		case string:
			b = []byte(v)
		case []byte:
			b = v
		default:
			continue
		}
		var val idempotencyCacheValue
		if err := json.Unmarshal(b, &val); err != nil {
			continue
		}
		out[i] = &outbound.IdempotencyRecord{
			MsgID:          val.MsgID,
			ConversationID: val.ConversationID,
			Seq:            val.Seq,
			ServerTsMs:     val.ServerTsMs,
		}
	}
	return out, nil
}

// SetMany stores multiple send acknowledgments in a single Redis pipeline round-trip.
func (s *IdempotencyStore) SetMany(ctx context.Context, entries []outbound.IdempotencyEntry) error {
	if len(entries) == 0 {
		return nil
	}
	if s == nil || s.client == nil {
		return errors.New("redis idempotency store: nil client")
	}
	if len(entries) == 1 {
		return s.Set(ctx, entries[0].SenderID, entries[0].ClientMsgID, entries[0].Record)
	}

	pipe := s.client.Pipeline()
	for _, entry := range entries {
		key := formatIdempKey(entry.SenderID, entry.ClientMsgID)
		data, err := json.Marshal(idempotencyCacheValue{
			MsgID:          entry.Record.MsgID,
			ConversationID: entry.Record.ConversationID,
			Seq:            entry.Record.Seq,
			ServerTsMs:     entry.Record.ServerTsMs,
		})
		if err != nil {
			return fmt.Errorf("redis idempotency store: marshal %s: %w", key, err)
		}
		pipe.Set(ctx, key, data, s.ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis idempotency store: pipeline set (%d entries): %w", len(entries), err)
	}
	return nil
}

func formatIdempKey(senderID uint64, clientMsgID string) string {
	return fmt.Sprintf("%s%d:%s", idempKeyPrefix, senderID, clientMsgID)
}
