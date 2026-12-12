package model_test

import (
	"errors"
	"testing"
	"time"

	"github.com/hxf/im-ddd/services/conversation/internal/domain/event"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
)

func TestUserConversation_OnMessageArrived_NormalAndOutOfOrderAndDuplicate(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	uc, err := model.NewUserConversation(2001, "c2c:1001_2001", model.ConversationTypeSingle, model.FanoutModeWrite, 1001, now)
	if err != nil {
		t.Fatalf("NewUserConversation failed: %v", err)
	}

	// Reject seq == 0
	if _, err := uc.OnMessageArrived(0, 1, "bad", now, false, 100, now); !errors.Is(err, model.ErrInvalidSeq) {
		t.Fatalf("expected ErrInvalidSeq, got %v", err)
	}

	// Peer sends seq=1
	changed, err := uc.OnMessageArrived(1, 5001, "hello", now, false, 100, now)
	if err != nil || !changed {
		t.Fatalf("expected changed=true, err=nil; got changed=%v err=%v", changed, err)
	}
	if uc.MaxSeq != 1 || uc.ReadSeq != 0 || uc.UnreadCount != 1 || uc.LastMsgPreview != "hello" || uc.SyncVersion != 100 {
		t.Fatalf("unexpected state after seq=1: %+v", uc)
	}

	// Out-of-order jump: peer sends seq=5 arrives before seq=3
	t2 := now.Add(2 * time.Second)
	changed, err = uc.OnMessageArrived(5, 5005, "msg 5", t2, false, 200, t2)
	if err != nil || !changed {
		t.Fatalf("expected changed=true for seq=5, got changed=%v err=%v", changed, err)
	}
	if uc.MaxSeq != 5 || uc.UnreadCount != 5 || uc.LastMsgPreview != "msg 5" || uc.LastMsgID != 5005 {
		t.Fatalf("unexpected state after seq=5: %+v", uc)
	}

	// Late out-of-order seq=3 arrives: must NOT regress MaxSeq, LastMsgPreview, or inflate UnreadCount
	t3 := now.Add(3 * time.Second)
	changed, err = uc.OnMessageArrived(3, 5003, "msg 3", t3, false, 300, t3)
	if err != nil {
		t.Fatalf("unexpected error on out-of-order seq=3: %v", err)
	}
	if changed {
		t.Fatalf("expected changed=false on out-of-order peer message seq=3")
	}
	if uc.MaxSeq != 5 || uc.UnreadCount != 5 || uc.LastMsgPreview != "msg 5" || uc.LastMsgID != 5005 || uc.SyncVersion != 200 {
		t.Fatalf("state regressed after out-of-order seq=3: %+v", uc)
	}

	// Duplicate delivery of seq=5: idempotent no-op
	changed, err = uc.OnMessageArrived(5, 5005, "msg 5", t2, false, 400, t3)
	if err != nil || changed {
		t.Fatalf("expected duplicate seq=5 to be no-op, got changed=%v err=%v", changed, err)
	}
	if uc.UnreadCount != 5 || uc.SyncVersion != 200 {
		t.Fatalf("duplicate seq=5 mutated state: %+v", uc)
	}
}

func TestUserConversation_SelfSenderDoesNotIncrementUnread(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	uc, err := model.NewUserConversation(1001, "c2c:1001_2001", model.ConversationTypeSingle, model.FanoutModeWrite, 2001, now)
	if err != nil {
		t.Fatalf("NewUserConversation failed: %v", err)
	}

	// Peer message seq=1 -> unread=1
	if _, err := uc.OnMessageArrived(1, 10, "hi", now, false, 10, now); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if uc.UnreadCount != 1 || uc.ReadSeq != 0 {
		t.Fatalf("expected unread=1 read_seq=0, got unread=%d read_seq=%d", uc.UnreadCount, uc.ReadSeq)
	}

	// Self sends seq=2 -> max_seq=2, read_seq=2, unread=0
	changed, err := uc.OnMessageArrived(2, 11, "my reply", now.Add(time.Second), true, 20, now.Add(time.Second))
	if err != nil || !changed {
		t.Fatalf("expected self message to update state, got changed=%v err=%v", changed, err)
	}
	if uc.MaxSeq != 2 || uc.ReadSeq != 2 || uc.UnreadCount != 0 || uc.LastMsgPreview != "my reply" {
		t.Fatalf("unexpected state after self send: %+v", uc)
	}

	// Self sends seq=3 -> still unread=0
	if _, err := uc.OnMessageArrived(3, 12, "another", now.Add(2*time.Second), true, 30, now.Add(2*time.Second)); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if uc.MaxSeq != 3 || uc.ReadSeq != 3 || uc.UnreadCount != 0 {
		t.Fatalf("expected unread=0 after consecutive self messages: %+v", uc)
	}
}

func TestUserConversation_MarkReadMonotonicAndEvent(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	uc, err := model.NewUserConversation(2001, "c2c:1001_2001", model.ConversationTypeSingle, model.FanoutModeWrite, 1001, now)
	if err != nil {
		t.Fatalf("NewUserConversation failed: %v", err)
	}

	if _, err := uc.OnMessageArrived(10, 9010, "msg 10", now, false, 100, now); err != nil {
		t.Fatalf("OnMessageArrived failed: %v", err)
	}
	if uc.UnreadCount != 10 {
		t.Fatalf("expected unread=10, got %d", uc.UnreadCount)
	}

	// MarkRead to 6 -> advances read_seq=6, unread=4, emits ConversationReadDomainEvent
	advanced, err := uc.MarkRead("evt-read-1", 6, "dev-ios-1", 200, now.Add(time.Second))
	if err != nil || !advanced {
		t.Fatalf("expected MarkRead(6) to advance, got advanced=%v err=%v", advanced, err)
	}
	if uc.ReadSeq != 6 || uc.UnreadCount != 4 || uc.SyncVersion != 200 {
		t.Fatalf("unexpected state after MarkRead(6): %+v", uc)
	}
	events := uc.PullEvents()
	if len(events) != 1 {
		t.Fatalf("expected 1 domain event, got %d", len(events))
	}
	readEv, ok := events[0].(event.ConversationReadDomainEvent)
	if !ok {
		t.Fatalf("expected ConversationReadDomainEvent, got %T", events[0])
	}
	if readEv.EventType() != event.ConversationReadEventType || readEv.ReadSeq != 6 || readEv.SourceDeviceID != "dev-ios-1" || readEv.PeerID != 1001 {
		t.Fatalf("unexpected event payload: %+v", readEv)
	}

	// Regression attempt: MarkRead(4) and duplicate MarkRead(6) must be idempotent no-ops with zero events
	for _, seq := range []uint64{4, 6} {
		advanced, err = uc.MarkRead("evt-noop", seq, "dev-web-1", 300, now.Add(2*time.Second))
		if err != nil || advanced {
			t.Fatalf("expected MarkRead(%d) to be no-op, got advanced=%v err=%v", seq, advanced, err)
		}
		if uc.ReadSeq != 6 || uc.UnreadCount != 4 || uc.SyncVersion != 200 {
			t.Fatalf("MarkRead(%d) unexpectedly mutated state: %+v", seq, uc)
		}
		if uc.HasEvents() {
			t.Fatalf("MarkRead(%d) must not record events", seq)
		}
	}

	// Overshoot MarkRead(15 > max_seq=10) -> unread clamps safely to 0 (never underflows)
	advanced, err = uc.MarkRead("evt-read-2", 15, "dev-ios-1", 400, now.Add(3*time.Second))
	if err != nil || !advanced {
		t.Fatalf("expected MarkRead(15) to advance, got advanced=%v err=%v", advanced, err)
	}
	if uc.ReadSeq != 15 || uc.UnreadCount != 0 {
		t.Fatalf("expected read_seq=15 unread=0, got read_seq=%d unread=%d", uc.ReadSeq, uc.UnreadCount)
	}
}

func TestUserConversation_ClearHistoryAndUpdateSettings(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	uc, _ := model.NewUserConversation(2001, "c2c:1001_2001", model.ConversationTypeSingle, model.FanoutModeWrite, 1001, now)
	_, _ = uc.OnMessageArrived(7, 700, "msg 7", now, false, 100, now)

	// ClearHistory advances min_visible_seq to max_seq
	if !uc.ClearHistory(200, now.Add(time.Second)) {
		t.Fatalf("expected ClearHistory to change state")
	}
	if uc.MinVisibleSeq != 7 || uc.SyncVersion != 200 {
		t.Fatalf("unexpected MinVisibleSeq=%d SyncVersion=%d", uc.MinVisibleSeq, uc.SyncVersion)
	}
	// Repeating ClearHistory with no new messages is a no-op
	if uc.ClearHistory(300, now.Add(2*time.Second)) {
		t.Fatalf("expected repeated ClearHistory to be no-op")
	}

	// UpdateSettings
	pinned := true
	muted := true
	draft := "typing..."
	if !uc.UpdateSettings(&pinned, &muted, &draft, 200, now.Add(3*time.Second)) {
		t.Fatalf("expected UpdateSettings to change state")
	}
	if !uc.IsPinned || !uc.IsMuted || uc.Draft != "typing..." {
		t.Fatalf("unexpected settings: pinned=%v muted=%v draft=%q", uc.IsPinned, uc.IsMuted, uc.Draft)
	}
	// Even if candidate syncVersion <= current (200), syncVersion must still strictly advance
	if uc.SyncVersion != 201 {
		t.Fatalf("expected strictly monotonic SyncVersion=201, got %d", uc.SyncVersion)
	}
	// Idempotent UpdateSettings with identical values returns false
	if uc.UpdateSettings(&pinned, &muted, &draft, 500, now.Add(4*time.Second)) {
		t.Fatalf("expected unchanged UpdateSettings to return false")
	}
}

func TestUserConversation_ReadFanoutSelfSendAndEffectiveMarkRead(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	uc, err := model.NewUserConversation(1001, model.GroupConversationID(88888), model.ConversationTypeGroup, model.FanoutModeRead, 88888, now)
	if err != nil {
		t.Fatalf("NewUserConversation failed: %v", err)
	}

	// Self-send advances only read_seq (not max_seq) and keeps unread=0
	changed, err := uc.AdvanceReadSeqForSelfSend(15, 100, now)
	if err != nil || !changed {
		t.Fatalf("AdvanceReadSeqForSelfSend failed: changed=%v err=%v", changed, err)
	}
	if uc.ReadSeq != 15 || uc.MaxSeq != 0 || uc.UnreadCount != 0 || uc.FanoutMode != model.FanoutModeRead {
		t.Fatalf("unexpected state after self-send: %+v", uc)
	}

	// MarkRead with effectiveMaxSeq=30 (from group_timeline_meta) to seq=22 -> unread=8
	advanced, err := uc.MarkReadWithEffectiveMaxSeq("evt-1", 22, 30, "web-1", 200, now.Add(time.Second))
	if err != nil || !advanced {
		t.Fatalf("MarkReadWithEffectiveMaxSeq failed: advanced=%v err=%v", advanced, err)
	}
	if uc.ReadSeq != 22 || uc.UnreadCount != 8 || uc.SyncVersion != 200 {
		t.Fatalf("expected read_seq=22 unread=8 sync_version=200, got %+v", uc)
	}
}
