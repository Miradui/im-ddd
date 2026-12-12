package redis

import (
	"context"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/hxf/im-ddd/services/identity/internal/usecase/port/outbound"
)

const revokedKeyPrefix = "im:jwt:revoked:"

// RevokedTokenStore stores revoked JWT IDs in Redis with TTL matching token expiration.
type RevokedTokenStore struct {
	client goredis.UniversalClient
}

var _ outbound.RevokedTokenStore = (*RevokedTokenStore)(nil)

// NewRevokedTokenStore constructs a Redis-backed RevokedTokenStore.
func NewRevokedTokenStore(client goredis.UniversalClient) *RevokedTokenStore {
	return &RevokedTokenStore{client: client}
}

// MarkRevoked writes im:jwt:revoked:{jti} = "1" with the given TTL.
func (s *RevokedTokenStore) MarkRevoked(ctx context.Context, jti string, ttl time.Duration) error {
	if s == nil || s.client == nil || jti == "" {
		return nil
	}
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}
	key := revokedKeyPrefix + jti
	if err := s.client.Set(ctx, key, "1", ttl).Err(); err != nil {
		return fmt.Errorf("identity/redis: set revoked jti=%s: %w", jti, err)
	}
	return nil
}
