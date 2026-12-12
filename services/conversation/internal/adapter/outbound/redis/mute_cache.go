package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
)

const (
	mutedKeyPrefix = "im:conv:muted:"
	mutedKeyTTL    = 15 * time.Minute
)

// MuteCache caches per-user muted conversation IDs in Redis Set im:conv:muted:{uid}.
type MuteCache struct {
	client goredis.UniversalClient
}

var _ outbound.MuteCache = (*MuteCache)(nil)

// NewMuteCache creates a Redis-backed MuteCache.
func NewMuteCache(client goredis.UniversalClient) *MuteCache {
	return &MuteCache{client: client}
}

func (c *MuteCache) SetUserMute(ctx context.Context, userID uint64, conversationID string, muted bool) error {
	if c == nil || c.client == nil || userID == 0 || conversationID == "" {
		return nil
	}
	key := mutedKeyPrefix + strconv.FormatUint(userID, 10)
	pipe := c.client.Pipeline()
	if muted {
		pipe.SAdd(ctx, key, conversationID)
		pipe.Expire(ctx, key, mutedKeyTTL)
	} else {
		pipe.SRem(ctx, key, conversationID)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("conversation/redis: update mute cache key=%s: %w", key, err)
	}
	return nil
}
