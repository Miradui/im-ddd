package redis_test

import (
	"context"
	"slices"
	"testing"

	goredis "github.com/redis/go-redis/v9"

	"github.com/hxf/im-ddd/services/group/internal/adapter/outbound/redis"
)

type memberSet struct {
	goredis.UniversalClient
	values []string
}

func (m *memberSet) SMembers(ctx context.Context, key string) *goredis.StringSliceCmd {
	return goredis.NewStringSliceResult(m.values, nil)
}

func TestGetMembersInvalidatedSet(t *testing.T) {
	client := &memberSet{values: []string{"2", "1"}}
	cache := redis.NewGroupCache(client)
	if ids, hit, err := cache.GetMembers(t.Context(), 3); err != nil || !hit || !slices.Equal(ids, []uint64{1, 2}) {
		t.Fatalf("valid members: ids=%v hit=%v err=%v", ids, hit, err)
	}
	for _, invalid := range [][]string{nil, {"1", "bad"}, {"0"}} {
		client.values = invalid
		if ids, hit, err := cache.GetMembers(t.Context(), 3); err != nil || hit || len(ids) != 0 {
			t.Fatalf("expected miss for %v: ids=%v hit=%v err=%v", invalid, ids, hit, err)
		}
	}
}
