package server

import (
	"context"
	"sync"
	"testing"
	"time"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	presencev1 "github.com/hxf/im-ddd/api/gen/go/presence/v1"
	"github.com/hxf/im-ddd/services/presence/internal/store"
)

type memoryStore struct {
	mu   sync.Mutex
	data map[uint64]map[string]store.Session
}

func newMemoryStore() *memoryStore {
	return &memoryStore{data: make(map[uint64]map[string]store.Session)}
}

func (m *memoryStore) Register(_ context.Context, sess store.Session) (*store.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data[sess.UserID] == nil {
		m.data[sess.UserID] = make(map[string]store.Session)
	}
	field := store.SessionField(commonv1.Platform(sess.Platform), sess.DeviceID)
	var kicked *store.Session
	if prev, ok := m.data[sess.UserID][field]; ok && prev.ConnID != sess.ConnID {
		cp := prev
		kicked = &cp
	}
	m.data[sess.UserID][field] = sess
	return kicked, nil
}

func (m *memoryStore) UnregisterCAS(_ context.Context, userID uint64, platform commonv1.Platform, deviceID, connID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	field := store.SessionField(platform, deviceID)
	userMap := m.data[userID]
	if userMap == nil {
		return false, nil
	}
	prev, ok := userMap[field]
	if !ok || prev.ConnID != connID {
		return false, nil
	}
	delete(userMap, field)
	return true, nil
}

func (m *memoryStore) RefreshHeartbeatCAS(_ context.Context, userID uint64, platform commonv1.Platform, deviceID, connID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	field := store.SessionField(platform, deviceID)
	prev, ok := m.data[userID][field]
	return ok && prev.ConnID == connID, nil
}

func (m *memoryStore) BatchQuery(_ context.Context, userIDs []uint64) (map[uint64][]store.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[uint64][]store.Session, len(userIDs))
	for _, uid := range userIDs {
		for _, sess := range m.data[uid] {
			out[uid] = append(out[uid], sess)
		}
	}
	return out, nil
}

func (m *memoryStore) QueryUser(_ context.Context, userID uint64) ([]store.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []store.Session
	for _, sess := range m.data[userID] {
		out = append(out, sess)
	}
	return out, nil
}

type kickRecord struct {
	gatewayID string
	connID    string
	reason    string
	byDevice  string
}

type fakeKicker struct {
	mu    sync.Mutex
	kicks []kickRecord
	ch    chan kickRecord
}

func newFakeKicker() *fakeKicker {
	return &fakeKicker{ch: make(chan kickRecord, 10)}
}

func (k *fakeKicker) KickConnection(_ context.Context, gatewayID, connID, reason, byDevice string) (bool, error) {
	rec := kickRecord{gatewayID: gatewayID, connID: connID, reason: reason, byDevice: byDevice}
	k.mu.Lock()
	k.kicks = append(k.kicks, rec)
	k.mu.Unlock()
	k.ch <- rec
	return true, nil
}

func TestPresenceServer_RegisterCASAndKick(t *testing.T) {
	st := newMemoryStore()
	kicker := newFakeKicker()
	srv := NewPresenceServer(st, kicker, nil)
	ctx := context.Background()

	// 1. Register initial session
	resp1, err := srv.RegisterSession(ctx, &presencev1.RegisterSessionRequest{
		UserId:    1001,
		DeviceId:  "dev-a",
		Platform:  commonv1.Platform_PLATFORM_WEB,
		GatewayId: "gw-1",
		ConnId:    "conn-1",
	})
	if err != nil {
		t.Fatalf("RegisterSession 1 failed: %v", err)
	}
	if !resp1.Ok || resp1.KickedSession != nil {
		t.Fatalf("unexpected resp1: %+v", resp1)
	}

	// 2. Reconnect same device with new conn_id on gw-2 -> returns kicked_session and kicks old conn
	resp2, err := srv.RegisterSession(ctx, &presencev1.RegisterSessionRequest{
		UserId:    1001,
		DeviceId:  "dev-a",
		Platform:  commonv1.Platform_PLATFORM_WEB,
		GatewayId: "gw-2",
		ConnId:    "conn-2",
	})
	if err != nil {
		t.Fatalf("RegisterSession 2 failed: %v", err)
	}
	if resp2.KickedSession == nil || resp2.KickedSession.ConnId != "conn-1" || resp2.KickedSession.GatewayId != "gw-1" {
		t.Fatalf("expected kicked conn-1 on gw-1, got %+v", resp2.KickedSession)
	}

	select {
	case kick := <-kicker.ch:
		if kick.gatewayID != "gw-1" || kick.connID != "conn-1" {
			t.Fatalf("unexpected async kick: %+v", kick)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for async kick of displaced session")
	}

	// 3. Stale conn-1 tries to unregister -> CAS rejects so conn-2 remains alive
	unregStale, err := srv.UnregisterSession(ctx, &presencev1.UnregisterSessionRequest{
		UserId:   1001,
		DeviceId: "dev-a",
		Platform: commonv1.Platform_PLATFORM_WEB,
		ConnId:   "conn-1",
	})
	if err != nil {
		t.Fatalf("UnregisterSession stale failed: %v", err)
	}
	if unregStale.Removed {
		t.Fatal("expected CAS to reject stale conn-1 unregister")
	}

	// 4. RefreshHeartbeat succeeds for conn-2 and fails for stale conn-1
	hbOk, err := srv.RefreshHeartbeat(ctx, &presencev1.RefreshHeartbeatRequest{
		UserId:   1001,
		DeviceId: "dev-a",
		Platform: commonv1.Platform_PLATFORM_WEB,
		ConnId:   "conn-2",
	})
	if err != nil || !hbOk.Ok {
		t.Fatalf("expected heartbeat ok for conn-2, got ok=%v err=%v", hbOk.GetOk(), err)
	}
	hbStale, err := srv.RefreshHeartbeat(ctx, &presencev1.RefreshHeartbeatRequest{
		UserId:   1001,
		DeviceId: "dev-a",
		Platform: commonv1.Platform_PLATFORM_WEB,
		ConnId:   "conn-1",
	})
	if err != nil || hbStale.Ok {
		t.Fatalf("expected heartbeat false for stale conn-1, got ok=%v err=%v", hbStale.GetOk(), err)
	}

	// 5. BatchQuery returns conn-2
	batchResp, err := srv.BatchQueryOnlineSessions(ctx, &presencev1.BatchQueryOnlineSessionsRequest{
		UserIds: []uint64{1001, 1002},
	})
	if err != nil {
		t.Fatalf("BatchQueryOnlineSessions failed: %v", err)
	}
	if len(batchResp.Users) != 2 || len(batchResp.Users[0].Sessions) != 1 || batchResp.Users[0].Sessions[0].ConnId != "conn-2" {
		t.Fatalf("unexpected batch response: %+v", batchResp)
	}

	// 6. KickUserPlatform kicks conn-2 and cleans up
	kickResp, err := srv.KickUserPlatform(ctx, &presencev1.KickUserPlatformRequest{
		UserId:   1001,
		Platform: commonv1.Platform_PLATFORM_WEB,
		ByDevice: "dev-new",
		Reason:   "LOGIN_ELSEWHERE",
	})
	if err != nil || !kickResp.Kicked {
		t.Fatalf("expected platform kick true, got kicked=%v err=%v", kickResp.GetKicked(), err)
	}

	afterKick, err := srv.BatchQueryOnlineSessions(ctx, &presencev1.BatchQueryOnlineSessionsRequest{UserIds: []uint64{1001}})
	if err != nil || len(afterKick.Users[0].Sessions) != 0 {
		t.Fatalf("expected 0 sessions after KickUserPlatform, got %+v err=%v", afterKick, err)
	}
}
