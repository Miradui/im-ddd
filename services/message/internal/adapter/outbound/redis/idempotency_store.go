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

// Compile-time port conformance assertion.
var _ outbound.IdempotencyStore = (*IdempotencyStore)(nil)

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

func formatIdempKey(senderID uint64, clientMsgID string) string {
	return fmt.Sprintf("%s%d:%s", idempKeyPrefix, senderID, clientMsgID)
}
