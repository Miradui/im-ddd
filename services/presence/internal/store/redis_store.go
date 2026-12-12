package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
)

const (
	// DefaultSessionTTL is the Redis Hash TTL refreshed on session registration and heartbeats.
	DefaultSessionTTL = 120 * time.Second
)

// Session represents one active device connection stored in Redis Hash im:presence:user:{uid}.
type Session struct {
	UserID      uint64 `json:"user_id"`
	DeviceID    string `json:"device_id"`
	Platform    int32  `json:"platform"`
	GatewayID   string `json:"gateway_id"`
	ConnID      string `json:"conn_id"`
	ConnectedAt int64  `json:"connected_at"`
}

// Store defines the persistence contract for online presence sessions.
type Store interface {
	Register(ctx context.Context, sess Session) (kicked *Session, err error)
	UnregisterCAS(ctx context.Context, userID uint64, platform commonv1.Platform, deviceID, connID string) (bool, error)
	RefreshHeartbeatCAS(ctx context.Context, userID uint64, platform commonv1.Platform, deviceID, connID string) (bool, error)
	BatchQuery(ctx context.Context, userIDs []uint64) (map[uint64][]Session, error)
	QueryUser(ctx context.Context, userID uint64) ([]Session, error)
}

// UserPresenceKey returns the canonical Redis key for a user's presence Hash.
func UserPresenceKey(userID uint64) string {
	return "im:presence:user:" + strconv.FormatUint(userID, 10)
}

// SessionField returns the canonical Redis Hash field "{platform}:{device_id}".
func SessionField(platform commonv1.Platform, deviceID string) string {
	return platformSlug(platform) + ":" + deviceID
}

func platformSlug(p commonv1.Platform) string {
	switch p {
	case commonv1.Platform_PLATFORM_WEB:
		return "web"
	case commonv1.Platform_PLATFORM_IOS:
		return "ios"
	case commonv1.Platform_PLATFORM_ANDROID:
		return "android"
	case commonv1.Platform_PLATFORM_DESKTOP:
		return "desktop"
	default:
		if name, ok := commonv1.Platform_name[int32(p)]; ok {
			return strings.ToLower(strings.TrimPrefix(name, "PLATFORM_"))
		}
		return strconv.FormatInt(int64(p), 10)
	}
}

// Atomic Lua scripts:
// 1. Register: read previous value of field, set new value, refresh key TTL, return previous value (or "").
var registerScript = goredis.NewScript(`
local prev = redis.call("HGET", KEYS[1], ARGV[1])
redis.call("HSET", KEYS[1], ARGV[1], ARGV[2])
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[3]))
if not prev then
  return ""
end
return prev
`)

// 2. UnregisterCAS: only HDEL when stored JSON conn_id matches expected conn_id.
var unregisterCASScript = goredis.NewScript(`
local raw = redis.call("HGET", KEYS[1], ARGV[1])
if not raw then
  return 0
end
local ok, obj = pcall(cjson.decode, raw)
if not ok or type(obj) ~= "table" then
  return 0
end
if tostring(obj["conn_id"]) == ARGV[2] then
  return redis.call("HDEL", KEYS[1], ARGV[1])
end
return 0
`)

// 3. RefreshHeartbeatCAS: only refresh key TTL when stored JSON conn_id matches expected conn_id.
var refreshHeartbeatCASScript = goredis.NewScript(`
local raw = redis.call("HGET", KEYS[1], ARGV[1])
if not raw then
  return 0
end
local ok, obj = pcall(cjson.decode, raw)
if not ok or type(obj) ~= "table" then
  return 0
end
if tostring(obj["conn_id"]) == ARGV[2] then
  redis.call("EXPIRE", KEYS[1], tonumber(ARGV[3]))
  return 1
end
return 0
`)

// RedisStore implements Store backed by Redis Hashes and atomic Lua scripts.
type RedisStore struct {
	rdb        goredis.UniversalClient
	ttlSeconds int64
}

// NewRedisStore creates a Redis-backed presence session store.
func NewRedisStore(rdb goredis.UniversalClient, ttl time.Duration) *RedisStore {
	if ttl <= 0 {
		ttl = DefaultSessionTTL
	}
	secs := int64(ttl / time.Second)
	if secs <= 0 {
		secs = 120
	}
	return &RedisStore{
		rdb:        rdb,
		ttlSeconds: secs,
	}
}

// Register stores sess in im:presence:user:{uid}, refreshes TTL, and returns any previous session
// on the same (user_id, platform, device_id) whose conn_id differs.
func (s *RedisStore) Register(ctx context.Context, sess Session) (*Session, error) {
	if sess.UserID == 0 || sess.DeviceID == "" || sess.ConnID == "" {
		return nil, errors.New("presence store: user_id, device_id, and conn_id are required")
	}
	payload, err := json.Marshal(sess)
	if err != nil {
		return nil, fmt.Errorf("presence store: marshal session: %w", err)
	}

	key := UserPresenceKey(sess.UserID)
	field := SessionField(commonv1.Platform(sess.Platform), sess.DeviceID)
	prevRaw, err := registerScript.Run(ctx, s.rdb, []string{key}, field, string(payload), s.ttlSeconds).Text()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, fmt.Errorf("presence store: register script: %w", err)
	}
	if prevRaw == "" {
		return nil, nil
	}

	var prev Session
	if err := json.Unmarshal([]byte(prevRaw), &prev); err != nil {
		return nil, nil
	}
	if prev.ConnID == "" || prev.ConnID == sess.ConnID {
		return nil, nil
	}
	return &prev, nil
}

// UnregisterCAS removes the session field only if its stored conn_id equals connID.
func (s *RedisStore) UnregisterCAS(ctx context.Context, userID uint64, platform commonv1.Platform, deviceID, connID string) (bool, error) {
	if userID == 0 || deviceID == "" || connID == "" {
		return false, errors.New("presence store: user_id, device_id, and conn_id are required")
	}
	key := UserPresenceKey(userID)
	field := SessionField(platform, deviceID)
	n, err := unregisterCASScript.Run(ctx, s.rdb, []string{key}, field, connID).Int64()
	if err != nil {
		return false, fmt.Errorf("presence store: unregister cas: %w", err)
	}
	return n > 0, nil
}

// RefreshHeartbeatCAS refreshes the user Hash TTL only if the field's conn_id equals connID.
func (s *RedisStore) RefreshHeartbeatCAS(ctx context.Context, userID uint64, platform commonv1.Platform, deviceID, connID string) (bool, error) {
	if userID == 0 || deviceID == "" || connID == "" {
		return false, errors.New("presence store: user_id, device_id, and conn_id are required")
	}
	key := UserPresenceKey(userID)
	field := SessionField(platform, deviceID)
	n, err := refreshHeartbeatCASScript.Run(ctx, s.rdb, []string{key}, field, connID, s.ttlSeconds).Int64()
	if err != nil {
		return false, fmt.Errorf("presence store: refresh heartbeat cas: %w", err)
	}
	return n > 0, nil
}

// BatchQuery fetches online sessions for all userIDs in a single Redis pipeline round-trip.
func (s *RedisStore) BatchQuery(ctx context.Context, userIDs []uint64) (map[uint64][]Session, error) {
	result := make(map[uint64][]Session, len(userIDs))
	if len(userIDs) == 0 {
		return result, nil
	}

	uniqueIDs := make([]uint64, 0, len(userIDs))
	seen := make(map[uint64]struct{}, len(userIDs))
	for _, uid := range userIDs {
		if uid == 0 {
			continue
		}
		if _, ok := seen[uid]; ok {
			continue
		}
		seen[uid] = struct{}{}
		uniqueIDs = append(uniqueIDs, uid)
	}
	if len(uniqueIDs) == 0 {
		return result, nil
	}

	pipe := s.rdb.Pipeline()
	cmds := make(map[uint64]*goredis.MapStringStringCmd, len(uniqueIDs))
	for _, uid := range uniqueIDs {
		cmds[uid] = pipe.HGetAll(ctx, UserPresenceKey(uid))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, goredis.Nil) {
		return nil, fmt.Errorf("presence store: batch pipeline hgetall: %w", err)
	}

	for _, uid := range uniqueIDs {
		rawMap, err := cmds[uid].Result()
		if err != nil && !errors.Is(err, goredis.Nil) {
			return nil, fmt.Errorf("presence store: hgetall user %d: %w", uid, err)
		}
		result[uid] = decodeSessions(rawMap)
	}
	return result, nil
}

// QueryUser returns all active sessions for a single user.
func (s *RedisStore) QueryUser(ctx context.Context, userID uint64) ([]Session, error) {
	if userID == 0 {
		return nil, nil
	}
	rawMap, err := s.rdb.HGetAll(ctx, UserPresenceKey(userID)).Result()
	if err != nil && !errors.Is(err, goredis.Nil) {
		return nil, fmt.Errorf("presence store: hgetall user %d: %w", userID, err)
	}
	return decodeSessions(rawMap), nil
}

func decodeSessions(rawMap map[string]string) []Session {
	if len(rawMap) == 0 {
		return nil
	}
	sessions := make([]Session, 0, len(rawMap))
	for _, raw := range rawMap {
		var sess Session
		if err := json.Unmarshal([]byte(raw), &sess); err != nil {
			continue
		}
		if sess.ConnID == "" {
			continue
		}
		sessions = append(sessions, sess)
	}
	sort.Slice(sessions, func(i, j int) bool {
		if sessions[i].ConnectedAt != sessions[j].ConnectedAt {
			return sessions[i].ConnectedAt < sessions[j].ConnectedAt
		}
		return sessions[i].ConnID < sessions[j].ConnID
	})
	return sessions
}
