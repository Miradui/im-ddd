package redis

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/hxf/im-ddd/services/group/internal/domain/model"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/outbound"
)

const defaultGroupCacheTTL = 10 * time.Minute

// GroupCache implements outbound.GroupCache using Redis keys:
//   - im:group:members:{gid} (Set of active user_id strings, TTL 10m)
//   - im:group:meta:{gid}    (Hash of fanout_mode, mute_all, status, TTL 10m)
type GroupCache struct {
	client goredis.UniversalClient
	ttl    time.Duration
}

var _ outbound.GroupCache = (*GroupCache)(nil)

// NewGroupCache constructs a Redis-backed GroupCache.
func NewGroupCache(client goredis.UniversalClient) *GroupCache {
	return &GroupCache{
		client: client,
		ttl:    defaultGroupCacheTTL,
	}
}

func membersKey(groupID uint64) string {
	return fmt.Sprintf("im:group:members:%d", groupID)
}

func metaKey(groupID uint64) string {
	return fmt.Sprintf("im:group:meta:%d", groupID)
}

func (c *GroupCache) GetMembers(ctx context.Context, groupID uint64) ([]uint64, bool, error) {
	if c == nil || c.client == nil {
		return nil, false, nil
	}
	key := membersKey(groupID)
	exists, err := c.client.Exists(ctx, key).Result()
	if err != nil {
		return nil, false, fmt.Errorf("group/redis: exists %s: %w", key, err)
	}
	if exists == 0 {
		return nil, false, nil
	}
	raw, err := c.client.SMembers(ctx, key).Result()
	if err != nil {
		return nil, false, fmt.Errorf("group/redis: smembers %s: %w", key, err)
	}
	ids := make([]uint64, 0, len(raw))
	for _, s := range raw {
		uid, parseErr := strconv.ParseUint(s, 10, 64)
		if parseErr != nil {
			continue
		}
		ids = append(ids, uid)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, true, nil
}

func (c *GroupCache) SetMembers(ctx context.Context, groupID uint64, memberIDs []uint64) error {
	if c == nil || c.client == nil {
		return nil
	}
	key := membersKey(groupID)
	pipe := c.client.TxPipeline()
	pipe.Del(ctx, key)
	if len(memberIDs) > 0 {
		vals := make([]any, len(memberIDs))
		for i, id := range memberIDs {
			vals[i] = strconv.FormatUint(id, 10)
		}
		pipe.SAdd(ctx, key, vals...)
		pipe.Expire(ctx, key, c.ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("group/redis: set members %s: %w", key, err)
	}
	return nil
}

func (c *GroupCache) InvalidateMembers(ctx context.Context, groupID uint64) error {
	if c == nil || c.client == nil {
		return nil
	}
	key := membersKey(groupID)
	if err := c.client.Del(ctx, key).Err(); err != nil {
		return fmt.Errorf("group/redis: del %s: %w", key, err)
	}
	return nil
}

func (c *GroupCache) GetMeta(ctx context.Context, groupID uint64) (*outbound.GroupMetaCacheEntry, bool, error) {
	if c == nil || c.client == nil {
		return nil, false, nil
	}
	key := metaKey(groupID)
	fields, err := c.client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, false, fmt.Errorf("group/redis: hgetall %s: %w", key, err)
	}
	if len(fields) == 0 {
		return nil, false, nil
	}
	fm, err := strconv.ParseInt(fields["fanout_mode"], 10, 16)
	if err != nil {
		return nil, false, nil
	}
	st, err := strconv.ParseInt(fields["status"], 10, 16)
	if err != nil {
		return nil, false, nil
	}
	muteAll := fields["mute_all"] == "1" || fields["mute_all"] == "true"
	return &outbound.GroupMetaCacheEntry{
		FanoutMode: model.FanoutMode(fm),
		MuteAll:    muteAll,
		Status:     model.GroupStatus(st),
	}, true, nil
}

func (c *GroupCache) SetMeta(ctx context.Context, groupID uint64, meta outbound.GroupMetaCacheEntry) error {
	if c == nil || c.client == nil {
		return nil
	}
	key := metaKey(groupID)
	muteVal := "0"
	if meta.MuteAll {
		muteVal = "1"
	}
	pipe := c.client.TxPipeline()
	pipe.HSet(ctx, key, map[string]any{
		"fanout_mode": strconv.Itoa(int(meta.FanoutMode)),
		"mute_all":    muteVal,
		"status":      strconv.Itoa(int(meta.Status)),
	})
	pipe.Expire(ctx, key, c.ttl)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("group/redis: set meta %s: %w", key, err)
	}
	return nil
}

func (c *GroupCache) InvalidateMeta(ctx context.Context, groupID uint64) error {
	if c == nil || c.client == nil {
		return nil
	}
	key := metaKey(groupID)
	if err := c.client.Del(ctx, key).Err(); err != nil {
		return fmt.Errorf("group/redis: del %s: %w", key, err)
	}
	return nil
}
