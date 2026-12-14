package command_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/event"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/service"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/command"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
)

type fakeTxManager struct{}

func (fakeTxManager) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

type groupMetaRecord struct {
	MaxSeq         uint64
	LastMsgID      uint64
	LastMsgPreview string
	LastMsgAt      time.Time
	UpdatedAt      time.Time
}

type memConvRepo struct {
	fanout             map[string]outbound.GroupFanoutState
	memberVersions     map[string]int64
	departed           map[string]bool
	pendingReads       map[string]uint64
	data               map[string]*model.UserConversation
	groupMeta          map[string]*groupMetaRecord
	recalled           map[string]bool
	recordedBatches    [][]uint64
	batchUpsertCalls   int
	refreshRecallCalls int
}

func newMemConvRepo() *memConvRepo {
	return &memConvRepo{
		fanout:         make(map[string]outbound.GroupFanoutState),
		memberVersions: make(map[string]int64),
		departed:       make(map[string]bool),
		pendingReads:   make(map[string]uint64),
		data:           make(map[string]*model.UserConversation),
		groupMeta:      make(map[string]*groupMetaRecord),
		recalled:       make(map[string]bool),
	}
}

func keyOf(uid uint64, convID string) string {
	return fmt.Sprintf("%d:%s", uid, convID)
}

func (r *memConvRepo) FindForUpdate(_ context.Context, userID uint64, convID string) (*model.UserConversation, error) {
	uc, ok := r.data[keyOf(userID, convID)]
	if !ok {
		return nil, model.ErrConversationNotFound
	}
	cp := *uc
	return &cp, nil
}

func (r *memConvRepo) InitForUpdate(ctx context.Context, initial *model.UserConversation) (*model.UserConversation, error) {
	if r.data[keyOf(initial.UserID, initial.ConversationID)] != nil {
		return r.FindForUpdate(ctx, initial.UserID, initial.ConversationID)
	}
	return initial, nil
}

func (r *memConvRepo) Save(_ context.Context, uc *model.UserConversation) error {
	cp := *uc
	r.data[keyOf(uc.UserID, uc.ConversationID)] = &cp
	return nil
}

func (r *memConvRepo) UpsertGroupTimelineMeta(_ context.Context, convID string, seq uint64, msgID uint64, preview string, msgAt time.Time, now time.Time) error {
	meta, ok := r.groupMeta[convID]
	if !ok {
		r.groupMeta[convID] = &groupMetaRecord{
			MaxSeq:         seq,
			LastMsgID:      msgID,
			LastMsgPreview: preview,
			LastMsgAt:      msgAt,
			UpdatedAt:      now,
		}
		return nil
	}
	if seq > meta.MaxSeq {
		meta.MaxSeq = seq
		meta.LastMsgID = msgID
		meta.LastMsgPreview = preview
		meta.LastMsgAt = msgAt
		meta.UpdatedAt = now
	}
	return nil
}

func (r *memConvRepo) GetGroupTimelineMaxSeq(_ context.Context, convID string) (uint64, error) {
	meta, ok := r.groupMeta[convID]
	if !ok {
		return 0, nil
	}
	return meta.MaxSeq, nil
}

func (r *memConvRepo) BatchUpsertGroupMembersOnMessage(_ context.Context, batch outbound.GroupMessageFanoutBatch) error {
	r.batchUpsertCalls++
	idsCopy := make([]uint64, len(batch.MemberIDs))
	copy(idsCopy, batch.MemberIDs)
	r.recordedBatches = append(r.recordedBatches, idsCopy)

	for _, uid := range batch.MemberIDs {
		k := keyOf(uid, batch.ConversationID)
		if r.departed[k] {
			continue
		}
		uc, exists := r.data[k]
		if !exists {
			var err error
			uc, err = model.NewUserConversation(uid, batch.ConversationID, model.ConversationTypeGroup, model.FanoutModeWrite, batch.GroupID, batch.Now)
			if err != nil {
				return err
			}
		} else {
			cp := *uc
			uc = &cp
		}
		if _, err := uc.OnMessageArrived(batch.Seq, batch.MsgID, batch.Preview, batch.MsgAt, uid == batch.SenderID, batch.SyncVersion, batch.Now); err != nil {
			return err
		}
		r.data[k] = uc
	}
	return nil
}

func (r *memConvRepo) InitGroupMemberConversations(
	_ context.Context,
	memberIDs []uint64,
	conversationID string,
	groupID uint64,
	defaultMode model.FanoutMode,
	syncVersion uint64,
	now time.Time,
) error {
	for _, uid := range memberIDs {
		k := keyOf(uid, conversationID)
		if _, exists := r.data[k]; exists {
			continue
		}
		uc, err := model.NewUserConversation(uid, conversationID, model.ConversationTypeGroup, defaultMode, groupID, now)
		if err != nil {
			return err
		}
		uc.ReadSeq = r.pendingReads[k]
		uc.SyncVersion = syncVersion
		r.data[k] = uc
	}
	return nil
}

func (r *memConvRepo) DeleteGroupMemberConversations(_ context.Context, memberIDs []uint64, conversationID string) error {
	for _, uid := range memberIDs {
		delete(r.data, keyOf(uid, conversationID))
	}
	return nil
}

func (r *memConvRepo) LockGroupTimeline(_ context.Context, id string, initial model.FanoutMode) (outbound.GroupFanoutState, error) {
	if _, ok := r.fanout[id]; !ok {
		r.fanout[id] = outbound.GroupFanoutState{Mode: initial}
		return outbound.GroupFanoutState{Mode: initial, Created: true}, nil
	}
	return r.fanout[id], nil
}

func (r *memConvRepo) AdvanceGroupMembers(_ context.Context, id string, ids []uint64, version int64, active bool) ([]uint64, error) {
	var changed []uint64
	for _, uid := range ids {
		key := keyOf(uid, id)
		if prev := r.memberVersions[key]; prev > 0 && prev >= version {
			continue
		}
		r.memberVersions[key], r.departed[key] = version, !active
		changed = append(changed, uid)
	}
	return changed, nil
}

func (r *memConvRepo) RecordGroupSelfRead(_ context.Context, id string, uid, seq uint64) error {
	k := keyOf(uid, id)
	r.pendingReads[k] = max(seq, r.pendingReads[k])
	return nil
}

func (r *memConvRepo) ProjectedGroupMembers(_ context.Context, id string) ([]uint64, error) {
	var members []uint64
	for _, uc := range r.data {
		if uc.ConversationID == id {
			members = append(members, uc.UserID)
		}
	}
	return members, nil
}

func (r *memConvRepo) UpdateGroupFanoutMode(_ context.Context, conversationID string, state outbound.GroupFanoutState, syncVersion uint64, now time.Time) error {
	previous := r.fanout[conversationID]
	r.fanout[conversationID] = state
	newMode := state.Mode
	if previous.Mode == newMode {
		return nil
	}
	if newMode == model.FanoutModeRead {
		var maxSeq uint64
		for _, uc := range r.data {
			if uc.ConversationID == conversationID && uc.MaxSeq > maxSeq {
				maxSeq = uc.MaxSeq
			}
		}
		meta, ok := r.groupMeta[conversationID]
		if !ok {
			r.groupMeta[conversationID] = &groupMetaRecord{MaxSeq: maxSeq, UpdatedAt: now}
		} else if maxSeq > meta.MaxSeq {
			meta.MaxSeq = maxSeq
			meta.UpdatedAt = now
		}
	}
	for _, uc := range r.data {
		if uc.ConversationID == conversationID {
			uc.FanoutMode = newMode
			if syncVersion <= uc.SyncVersion {
				uc.SyncVersion++
			} else {
				uc.SyncVersion = syncVersion
			}
			uc.UpdatedAt = now
		}
	}
	return nil
}

func (r *memConvRepo) IsMessageRecalledForUpdate(_ context.Context, convID string, msgID uint64) (bool, error) {
	return r.recalled[keyOf(msgID, convID)], nil
}

func (r *memConvRepo) TryMarkMessageRecalled(_ context.Context, convID string, msgID uint64) (bool, error) {
	key := keyOf(msgID, convID)
	if r.recalled[key] {
		return false, nil
	}
	r.recalled[key] = true
	return true, nil
}

func (r *memConvRepo) RefreshLastMsgPreviewOnRecall(
	_ context.Context,
	conversationID string,
	recalledMsgID uint64,
	recallPreview string,
	syncVersion uint64,
	now time.Time,
) error {
	r.refreshRecallCalls++
	nowUTC := now.UTC()
	for _, uc := range r.data {
		if uc.ConversationID == conversationID && uc.LastMsgID == recalledMsgID {
			uc.LastMsgPreview = recallPreview
			if syncVersion > uc.SyncVersion+1 {
				uc.SyncVersion = syncVersion
			} else {
				uc.SyncVersion++
			}
			uc.UpdatedAt = nowUTC
		}
	}
	if meta, ok := r.groupMeta[conversationID]; ok && meta.LastMsgID == recalledMsgID {
		meta.LastMsgPreview = recallPreview
		nextUpdated := meta.UpdatedAt.Add(time.Microsecond)
		if nowUTC.After(nextUpdated) {
			meta.UpdatedAt = nowUTC
		} else {
			meta.UpdatedAt = nextUpdated
		}
	}
	return nil
}

type fakeGroupDirectory struct {
	members []uint64
	mode    model.FanoutMode
	calls   int
	err     error
}

func (d *fakeGroupDirectory) CurrentGroupSnapshot(context.Context, uint64) ([]uint64, model.FanoutMode, error) {
	return d.members, d.mode, d.err
}

func (d *fakeGroupDirectory) ListGroupMemberIDs(_ context.Context, _ uint64) ([]uint64, model.FanoutMode, error) {
	d.calls++
	if d.err != nil {
		return nil, model.FanoutModeUnspecified, d.err
	}
	return d.members, d.mode, nil
}

type memConsumedStore struct {
	seen map[string]bool
}

func (s *memConsumedStore) TryMarkConsumed(_ context.Context, eventID, group string) (bool, error) {
	k := eventID + "|" + group
	if s.seen[k] {
		return false, nil
	}
	s.seen[k] = true
	return true, nil
}

type memOutboxWriter struct {
	events []ddd.DomainEvent
}

func (w *memOutboxWriter) SaveEvents(_ context.Context, evs []ddd.DomainEvent) error {
	w.events = append(w.events, evs...)
	return nil
}

type fakeNotifier struct {
	count int
}

func (n *fakeNotifier) Notify() { n.count++ }

func TestConversationCommandHandler_SingleMessageAndMarkRead(t *testing.T) {
	clock := ddd.NewFixedClock(time.Date(2026, 12, 11, 13, 0, 0, 0, time.UTC))
	repo := newMemConvRepo()
	consumed := &memConsumedStore{seen: make(map[string]bool)}
	outboxWriter := &memOutboxWriter{}
	notifier := &fakeNotifier{}
	h := command.NewHandler(
		repo,
		consumed,
		outboxWriter,
		notifier,
		nil,
		nil,
		fakeTxManager{},
		service.NewSyncVersionGenerator(clock),
		clock,
		nil,
	)

	cmd := inbound.HandleMessageAcceptedCommand{
		EventID:        "11111111-1111-1111-1111-111111111111",
		ConsumerGroup:  "cg-conversation-updater",
		ConversationID: "c2c:1001_2002",
		ConvType:       model.ConversationTypeSingle,
		FanoutMode:     model.FanoutModeWrite,
		SenderID:       1001,
		TargetID:       2002,
		MsgID:          90001,
		Seq:            1,
		Preview:        "hello bob",
		SentAt:         clock.Now(),
	}

	if err := h.HandleMessageAccepted(context.Background(), cmd); err != nil {
		t.Fatalf("HandleMessageAccepted failed: %v", err)
	}

	// Sender (1001): read_seq=1, max_seq=1, unread=0, peer_id=2002
	senderConv := repo.data[keyOf(1001, "c2c:1001_2002")]
	if senderConv == nil || senderConv.PeerID != 2002 || senderConv.MaxSeq != 1 || senderConv.ReadSeq != 1 || senderConv.UnreadCount != 0 {
		t.Fatalf("unexpected sender conversation: %+v", senderConv)
	}

	// Receiver (2002): read_seq=0, max_seq=1, unread=1, peer_id=1001
	recvConv := repo.data[keyOf(2002, "c2c:1001_2002")]
	if recvConv == nil || recvConv.PeerID != 1001 || recvConv.MaxSeq != 1 || recvConv.ReadSeq != 0 || recvConv.UnreadCount != 1 {
		t.Fatalf("unexpected receiver conversation: %+v", recvConv)
	}

	// Duplicate event delivery is skipped by consumed_events dedup
	prevSyncVer := recvConv.SyncVersion
	if err := h.HandleMessageAccepted(context.Background(), cmd); err != nil {
		t.Fatalf("duplicate HandleMessageAccepted failed: %v", err)
	}
	if repo.data[keyOf(2002, "c2c:1001_2002")].SyncVersion != prevSyncVer {
		t.Fatalf("duplicate event should have been skipped")
	}

	// Receiver marks seq=1 read -> emits outbox event and wakes relay
	res, err := h.MarkRead(context.Background(), inbound.MarkReadCommand{
		UserID:         2002,
		ConversationID: "c2c:1001_2002",
		ReadSeq:        1,
		SourceDeviceID: "web-1",
	})
	if err != nil {
		t.Fatalf("MarkRead failed: %v", err)
	}
	if res.ReadSeq != 1 || res.UnreadCount != 0 {
		t.Fatalf("unexpected MarkRead result: %+v", res)
	}
	if len(outboxWriter.events) != 1 || notifier.count != 1 {
		t.Fatalf("expected 1 outbox event and 1 relay notify, got events=%d notifies=%d", len(outboxWriter.events), notifier.count)
	}
	if outboxWriter.events[0].EventType() != event.ConversationReadEventType {
		t.Fatalf("unexpected event type: %s", outboxWriter.events[0].EventType())
	}

	// Repeated MarkRead(1) is idempotent -> no new outbox event, no relay notify
	res2, err := h.MarkRead(context.Background(), inbound.MarkReadCommand{
		UserID:         2002,
		ConversationID: "c2c:1001_2002",
		ReadSeq:        1,
		SourceDeviceID: "web-1",
	})
	if err != nil || res2.ReadSeq != 1 || res2.UnreadCount != 0 {
		t.Fatalf("idempotent MarkRead failed: res=%+v err=%v", res2, err)
	}
	if len(outboxWriter.events) != 1 || notifier.count != 1 {
		t.Fatalf("idempotent MarkRead should not emit events or notify")
	}
}

func TestConversationCommandHandler_GroupWriteFanoutBatchedAscending(t *testing.T) {
	clock := ddd.NewFixedClock(time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC))
	repo := newMemConvRepo()
	consumed := &memConsumedStore{seen: make(map[string]bool)}

	// Build 235 unsorted members (with duplicates) -> must batch into 100, 100, 35 ascending.
	members := make([]uint64, 0, 240)
	for i := uint64(235); i >= 1; i-- {
		members = append(members, 1000+i)
	}
	members = append(members, 1001, 1005, 0) // duplicates and zero should be stripped

	groupDir := &fakeGroupDirectory{members: members, mode: model.FanoutModeWrite}
	h := command.NewHandler(
		repo, consumed, nil, nil, nil, groupDir,
		fakeTxManager{}, service.NewSyncVersionGenerator(clock), clock, nil,
	)

	err := h.HandleMessageAccepted(context.Background(), inbound.HandleMessageAcceptedCommand{
		EventID:        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
		ConsumerGroup:  "cg-conversation-updater",
		ConversationID: "grp:90001",
		ConvType:       model.ConversationTypeGroup,
		FanoutMode:     model.FanoutModeWrite,
		SenderID:       1001,
		TargetID:       90001,
		MsgID:          80001,
		Seq:            1,
		Preview:        "hello group",
		SentAt:         clock.Now(),
	})
	if err != nil {
		t.Fatalf("HandleMessageAccepted group write fanout failed: %v", err)
	}

	if groupDir.calls != 1 {
		t.Fatalf("expected 1 ListGroupMemberIDs call, got %d", groupDir.calls)
	}
	if repo.batchUpsertCalls != 3 {
		t.Fatalf("expected 3 batches (100+100+35), got %d", repo.batchUpsertCalls)
	}
	if len(repo.recordedBatches[0]) != 100 || len(repo.recordedBatches[1]) != 100 || len(repo.recordedBatches[2]) != 35 {
		t.Fatalf("unexpected batch sizes: %d, %d, %d",
			len(repo.recordedBatches[0]), len(repo.recordedBatches[1]), len(repo.recordedBatches[2]))
	}
	// Verify strictly ascending user_id across all batches (deadlock prevention).
	var prev uint64
	for _, b := range repo.recordedBatches {
		for _, uid := range b {
			if uid <= prev {
				t.Fatalf("member IDs not strictly ascending: prev=%d curr=%d", prev, uid)
			}
			prev = uid
		}
	}

	// Verify group_timeline_meta was updated.
	meta := repo.groupMeta["grp:90001"]
	if meta == nil || meta.MaxSeq != 1 || meta.LastMsgID != 80001 || meta.LastMsgPreview != "hello group" {
		t.Fatalf("unexpected group_timeline_meta: %+v", meta)
	}

	// Sender (1001): read_seq=1, unread=0, peer_id=90001
	sender := repo.data[keyOf(1001, "grp:90001")]
	if sender == nil || sender.ConvType != model.ConversationTypeGroup || sender.FanoutMode != model.FanoutModeWrite ||
		sender.PeerID != 90001 || sender.ReadSeq != 1 || sender.MaxSeq != 1 || sender.UnreadCount != 0 {
		t.Fatalf("unexpected sender conversation: %+v", sender)
	}

	// Other member (1235): read_seq=0, unread=1, peer_id=90001
	other := repo.data[keyOf(1235, "grp:90001")]
	if other == nil || other.ReadSeq != 0 || other.MaxSeq != 1 || other.UnreadCount != 1 {
		t.Fatalf("unexpected other member conversation: %+v", other)
	}
}

func TestConversationCommandHandler_GroupWriteFanoutEmptyDirectoryFallbackToSender(t *testing.T) {
	clock := ddd.NewFixedClock(time.Date(2026, 12, 11, 14, 5, 0, 0, time.UTC))
	repo := newMemConvRepo()
	groupDir := &fakeGroupDirectory{members: nil, mode: model.FanoutModeWrite}
	h := command.NewHandler(
		repo, nil, nil, nil, nil, groupDir,
		fakeTxManager{}, service.NewSyncVersionGenerator(clock), clock, nil,
	)

	err := h.HandleMessageAccepted(context.Background(), inbound.HandleMessageAcceptedCommand{
		ConversationID: "grp:90002",
		ConvType:       model.ConversationTypeGroup,
		FanoutMode:     model.FanoutModeWrite,
		SenderID:       5001,
		TargetID:       90002,
		MsgID:          80002,
		Seq:            1,
		Preview:        "fallback test",
	})
	if err != nil {
		t.Fatalf("HandleMessageAccepted fallback failed: %v", err)
	}
	sender := repo.data[keyOf(5001, "grp:90002")]
	if sender == nil || sender.ReadSeq != 1 || sender.UnreadCount != 0 {
		t.Fatalf("expected sender conversation to be created on empty member list: %+v", sender)
	}
}

func TestConversationCommandHandler_GroupReadFanoutAndAccurateMarkRead(t *testing.T) {
	clock := ddd.NewFixedClock(time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC))
	repo := newMemConvRepo()
	consumed := &memConsumedStore{seen: make(map[string]bool)}
	outboxWriter := &memOutboxWriter{}
	notifier := &fakeNotifier{}
	groupDir := &fakeGroupDirectory{members: []uint64{1001, 2001, 2002}, mode: model.FanoutModeRead}

	h := command.NewHandler(
		repo, consumed, outboxWriter, notifier, nil, groupDir,
		fakeTxManager{}, service.NewSyncVersionGenerator(clock), clock, nil,
	)

	// Pre-populate member 2001 and sender 1001 in ReadFanout mode at seq=5.
	senderRow := model.ReconstructUserConversation(1001, "grp:99999", model.ConversationTypeGroup, model.FanoutModeRead, 99999, 5, 5, 0, 0, false, false, "", 50, "old", nil, 100, clock.Now())
	memberRow := model.ReconstructUserConversation(2001, "grp:99999", model.ConversationTypeGroup, model.FanoutModeRead, 99999, 5, 5, 0, 0, false, false, "", 50, "old", nil, 100, clock.Now())
	repo.data[keyOf(1001, "grp:99999")] = senderRow
	repo.data[keyOf(2001, "grp:99999")] = memberRow

	// Large-group message arrives at seq=20
	err := h.HandleMessageAccepted(context.Background(), inbound.HandleMessageAcceptedCommand{
		EventID:        "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
		ConsumerGroup:  "cg-conversation-updater",
		ConversationID: "grp:99999",
		ConvType:       model.ConversationTypeGroup,
		FanoutMode:     model.FanoutModeRead,
		SenderID:       1001,
		TargetID:       99999,
		MsgID:          99020,
		Seq:            20,
		Preview:        "announcement #20",
		SentAt:         clock.Now(),
	})
	if err != nil {
		t.Fatalf("HandleMessageAccepted ReadFanout failed: %v", err)
	}

	// MUST NOT call ListGroupMemberIDs or batch-write any member rows!
	if groupDir.calls != 0 {
		t.Fatalf("ReadFanout must NEVER call GroupDirectory.ListGroupMemberIDs, got %d calls", groupDir.calls)
	}
	if repo.batchUpsertCalls != 0 {
		t.Fatalf("ReadFanout must NEVER batch-write user_conversations, got %d batch calls", repo.batchUpsertCalls)
	}

	// Shared group_timeline_meta has seq=20
	meta := repo.groupMeta["grp:99999"]
	if meta == nil || meta.MaxSeq != 20 || meta.LastMsgID != 99020 || meta.LastMsgPreview != "announcement #20" {
		t.Fatalf("unexpected group_timeline_meta: %+v", meta)
	}

	// Sender's read_seq advanced to 20 (so sender sees 0 unread)
	gotSender := repo.data[keyOf(1001, "grp:99999")]
	if gotSender.ReadSeq != 20 || gotSender.UnreadCount != 0 {
		t.Fatalf("expected sender read_seq=20 unread=0, got %+v", gotSender)
	}

	// Other member (2001) row was NOT modified (zero write amplification!)
	gotMember := repo.data[keyOf(2001, "grp:99999")]
	if gotMember.ReadSeq != 5 || gotMember.MaxSeq != 5 || gotMember.SyncVersion != 100 {
		t.Fatalf("ReadFanout must not modify other members' user_conversations rows: %+v", gotMember)
	}

	// Member 2001 marks read up to seq=12 -> unread must be GREATEST(uc.max_seq=5, meta.max_seq=20) - 12 = 8!
	res, err := h.MarkRead(context.Background(), inbound.MarkReadCommand{
		UserID:         2001,
		ConversationID: "grp:99999",
		ReadSeq:        12,
		SourceDeviceID: "ios-1",
	})
	if err != nil {
		t.Fatalf("MarkRead on ReadFanout group failed: %v", err)
	}
	if res.ReadSeq != 12 || res.UnreadCount != 8 {
		t.Fatalf("expected ReadSeq=12 UnreadCount=8, got %+v", res)
	}
	if len(outboxWriter.events) != 1 || notifier.count != 1 {
		t.Fatalf("expected 1 outbox event and 1 notify, got events=%d notify=%d", len(outboxWriter.events), notifier.count)
	}

	// Idempotent MarkRead(10 <= 12) returns accurate ReadSeq=12 UnreadCount=8 without emitting new event
	res2, err := h.MarkRead(context.Background(), inbound.MarkReadCommand{
		UserID:         2001,
		ConversationID: "grp:99999",
		ReadSeq:        10,
		SourceDeviceID: "ios-1",
	})
	if err != nil {
		t.Fatalf("idempotent MarkRead failed: %v", err)
	}
	if res2.ReadSeq != 12 || res2.UnreadCount != 8 {
		t.Fatalf("expected ReadSeq=12 UnreadCount=8 on idempotent MarkRead, got %+v", res2)
	}
	if len(outboxWriter.events) != 1 || notifier.count != 1 {
		t.Fatalf("idempotent MarkRead must not emit duplicate events")
	}
}

func TestConversationCommandHandler_GroupEventsLifecycleAndScaleModeSwitch(t *testing.T) {
	clock := ddd.NewFixedClock(time.Date(2026, 12, 11, 16, 0, 0, 0, time.UTC))
	repo := newMemConvRepo()
	consumed := &memConsumedStore{seen: make(map[string]bool)}
	h := command.NewHandler(
		repo, consumed, nil, nil, nil, nil,
		fakeTxManager{}, service.NewSyncVersionGenerator(clock), clock, nil,
	)

	// 1. CREATED initializes conversations for members + owner
	err := h.HandleGroupMemberChanged(context.Background(), inbound.HandleGroupMemberChangedCommand{
		EventID:       "cccccccc-1111-1111-1111-111111111111",
		ConsumerGroup: "cg-conversation-group-sync",
		GroupID:       70001,
		Action:        "CREATED",
		OperatorID:    1001,
		MemberIDs:     []uint64{1001, 1002},
		MemberCount:   2,
	})
	if err != nil {
		t.Fatalf("HandleGroupMemberChanged CREATED failed: %v", err)
	}
	if repo.data[keyOf(1001, "grp:70001")] == nil || repo.data[keyOf(1002, "grp:70001")] == nil {
		t.Fatalf("expected user_conversations created for 1001 and 1002")
	}
	if repo.data[keyOf(1001, "grp:70001")].FanoutMode != model.FanoutModeWrite {
		t.Fatalf("expected initial FanoutModeWrite")
	}

	// Simulate messages advancing max_seq to 42 on 1001's row
	repo.data[keyOf(1001, "grp:70001")].MaxSeq = 42
	prevVer := repo.data[keyOf(1001, "grp:70001")].SyncVersion

	// 2. JOINED adds 1003 without overwriting 1001
	err = h.HandleGroupMemberChanged(context.Background(), inbound.HandleGroupMemberChangedCommand{
		EventID:       "cccccccc-2222-2222-2222-222222222222",
		ConsumerGroup: "cg-conversation-group-sync",
		GroupID:       70001,
		Action:        "JOINED",
		OperatorID:    1001,
		MemberIDs:     []uint64{1001, 1003},
		MemberCount:   3,
	})
	if err != nil {
		t.Fatalf("HandleGroupMemberChanged JOINED failed: %v", err)
	}
	if repo.data[keyOf(1003, "grp:70001")] == nil {
		t.Fatalf("expected 1003 to be initialized on JOINED")
	}
	if repo.data[keyOf(1001, "grp:70001")].MaxSeq != 42 {
		t.Fatalf("JOINED must be idempotent and not overwrite existing row state")
	}

	// 3. KICKED removes 1002's row
	err = h.HandleGroupMemberChanged(context.Background(), inbound.HandleGroupMemberChangedCommand{
		EventID:       "cccccccc-3333-3333-3333-333333333333",
		ConsumerGroup: "cg-conversation-group-sync",
		GroupID:       70001,
		Action:        "KICKED",
		OperatorID:    1001,
		MemberIDs:     []uint64{1002},
		MemberCount:   2,
	})
	if err != nil {
		t.Fatalf("HandleGroupMemberChanged KICKED failed: %v", err)
	}
	if repo.data[keyOf(1002, "grp:70001")] != nil {
		t.Fatalf("expected 1002 conversation to be deleted on KICKED")
	}

	// 4. ScaleModeChanged (WRITE -> READ) updates fanout_mode, increments sync_version, and seeds group_timeline_meta
	clock.Advance(time.Second)
	err = h.HandleGroupScaleModeChanged(context.Background(), inbound.HandleGroupScaleModeChangedCommand{
		EventID:       "cccccccc-4444-4444-4444-444444444444",
		ConsumerGroup: "cg-conversation-group-sync",
		GroupID:       70001,
		OldMode:       model.FanoutModeWrite,
		NewMode:       model.FanoutModeRead,
		MemberCount:   501,
	})
	if err != nil {
		t.Fatalf("HandleGroupScaleModeChanged failed: %v", err)
	}
	if repo.data[keyOf(1001, "grp:70001")].FanoutMode != model.FanoutModeRead ||
		repo.data[keyOf(1003, "grp:70001")].FanoutMode != model.FanoutModeRead {
		t.Fatalf("expected all remaining members to switch to FanoutModeRead")
	}
	if repo.data[keyOf(1001, "grp:70001")].SyncVersion <= prevVer {
		t.Fatalf("expected sync_version to increase on scale mode switch")
	}
	meta := repo.groupMeta["grp:70001"]
	if meta == nil || meta.MaxSeq != 42 {
		t.Fatalf("expected group_timeline_meta seeded with max_seq=42, got %+v", meta)
	}
}

func TestConversationCommandHandler_HandleMessageRecalledAndIdempotency(t *testing.T) {
	baseTime := time.Date(2026, 12, 11, 17, 0, 0, 0, time.UTC)
	clock := ddd.NewFixedClock(baseTime)
	repo := newMemConvRepo()
	consumed := &memConsumedStore{seen: make(map[string]bool)}

	h := command.NewHandler(
		repo, consumed, nil, nil, nil, nil,
		fakeTxManager{}, service.NewSyncVersionGenerator(clock), clock, nil,
	)

	// 1. Seed a single conversation with two messages (msg 90001 then msg 90002).
	if err := h.HandleMessageAccepted(context.Background(), inbound.HandleMessageAcceptedCommand{
		EventID:        "dddddddd-1111-1111-1111-111111111111",
		ConsumerGroup:  "cg-conversation-updater",
		ConversationID: "c2c:1001_2002",
		ConvType:       model.ConversationTypeSingle,
		FanoutMode:     model.FanoutModeWrite,
		SenderID:       1001,
		TargetID:       2002,
		MsgID:          90001,
		Seq:            1,
		Preview:        "first message",
		SentAt:         baseTime,
	}); err != nil {
		t.Fatalf("accept msg 1 failed: %v", err)
	}
	clock.Advance(time.Second)
	if err := h.HandleMessageAccepted(context.Background(), inbound.HandleMessageAcceptedCommand{
		EventID:        "dddddddd-2222-2222-2222-222222222222",
		ConsumerGroup:  "cg-conversation-updater",
		ConversationID: "c2c:1001_2002",
		ConvType:       model.ConversationTypeSingle,
		FanoutMode:     model.FanoutModeWrite,
		SenderID:       1001,
		TargetID:       2002,
		MsgID:          90002,
		Seq:            2,
		Preview:        "latest secret",
		SentAt:         clock.Now(),
	}); err != nil {
		t.Fatalf("accept msg 2 failed: %v", err)
	}

	// Also seed a group_timeline_meta row whose latest message is msg 80010.
	repo.groupMeta["grp:88888"] = &groupMetaRecord{
		MaxSeq:         10,
		LastMsgID:      80010,
		LastMsgPreview: "group secret",
		LastMsgAt:      clock.Now(),
		UpdatedAt:      clock.Now(),
	}
	repo.data[keyOf(1001, "grp:88888")] = model.ReconstructUserConversation(
		1001, "grp:88888", model.ConversationTypeGroup, model.FanoutModeWrite, 88888,
		10, 10, 0, 0, false, false, "", 80010, "group secret", nil, 500, clock.Now(),
	)

	// 2. Recalling an older message (90001 != last_msg_id 90002) must NOT overwrite latest preview.
	if err := h.HandleMessageRecalled(context.Background(), inbound.HandleMessageRecalledCommand{
		EventID:        "eeeeeeee-1111-1111-1111-111111111111",
		ConsumerGroup:  "cg-conversation-updater",
		ConversationID: "c2c:1001_2002",
		ConvType:       model.ConversationTypeSingle,
		TargetID:       2002,
		MsgID:          90001,
		Seq:            1,
		SenderID:       1001,
		OperatorID:     1001,
	}); err != nil {
		t.Fatalf("recall older msg failed: %v", err)
	}
	if repo.data[keyOf(1001, "c2c:1001_2002")].LastMsgPreview != "latest secret" ||
		repo.data[keyOf(2002, "c2c:1001_2002")].LastMsgPreview != "latest secret" {
		t.Fatalf("recalling older message must not overwrite latest preview")
	}

	// 3. Recalling the latest message (90002) refreshes preview to "[消息已撤回]" & bumps sync_version.
	prevVer1001 := repo.data[keyOf(1001, "c2c:1001_2002")].SyncVersion
	prevVer2002 := repo.data[keyOf(2002, "c2c:1001_2002")].SyncVersion
	recallCmd := inbound.HandleMessageRecalledCommand{
		EventID:        "eeeeeeee-2222-2222-2222-222222222222",
		ConsumerGroup:  "cg-conversation-updater",
		ConversationID: "c2c:1001_2002",
		ConvType:       model.ConversationTypeSingle,
		TargetID:       2002,
		MsgID:          90002,
		Seq:            2,
		SenderID:       1001,
		OperatorID:     1001,
	}
	if err := h.HandleMessageRecalled(context.Background(), recallCmd); err != nil {
		t.Fatalf("recall latest msg failed: %v", err)
	}
	if got := repo.data[keyOf(1001, "c2c:1001_2002")]; got.LastMsgPreview != command.RecalledMessagePreview || got.SyncVersion <= prevVer1001 {
		t.Fatalf("expected sender preview refreshed and sync_version bumped, got %+v", got)
	}
	if got := repo.data[keyOf(2002, "c2c:1001_2002")]; got.LastMsgPreview != command.RecalledMessagePreview || got.SyncVersion <= prevVer2002 {
		t.Fatalf("expected receiver preview refreshed and sync_version bumped, got %+v", got)
	}
	callsAfterFirstRecall := repo.refreshRecallCalls
	verAfterFirstRecall := repo.data[keyOf(2002, "c2c:1001_2002")].SyncVersion

	// 4. Duplicate recall event with same (event_id, 'cg-conversation-updater') is idempotently skipped!
	if err := h.HandleMessageRecalled(context.Background(), recallCmd); err != nil {
		t.Fatalf("duplicate recall event failed: %v", err)
	}
	if repo.refreshRecallCalls != callsAfterFirstRecall {
		t.Fatalf("duplicate recall event must be deduplicated, got calls=%d want=%d", repo.refreshRecallCalls, callsAfterFirstRecall)
	}
	if repo.data[keyOf(2002, "c2c:1001_2002")].SyncVersion != verAfterFirstRecall {
		t.Fatalf("duplicate recall event must not bump sync_version again")
	}
	recallCmd.EventID = "eeeeeeee-4444-4444-4444-444444444444"
	if err := h.HandleMessageRecalled(t.Context(), recallCmd); err != nil {
		t.Fatal(err)
	}
	if repo.data[keyOf(2002, recallCmd.ConversationID)].SyncVersion != verAfterFirstRecall {
		t.Error("replaying a recall with a new event ID advanced sync_version")
	}

	// 5. Group recall refreshes both user_conversations and group_timeline_meta (advancing updated_at even on same timestamp).
	metaUpdatedBefore := repo.groupMeta["grp:88888"].UpdatedAt
	if err := h.HandleMessageRecalled(context.Background(), inbound.HandleMessageRecalledCommand{
		EventID:        "eeeeeeee-3333-3333-3333-333333333333",
		ConsumerGroup:  "cg-conversation-updater",
		ConversationID: "grp:88888",
		ConvType:       model.ConversationTypeGroup,
		TargetID:       88888,
		MsgID:          80010,
		Seq:            10,
		SenderID:       1001,
		OperatorID:     1001,
	}); err != nil {
		t.Fatalf("group recall failed: %v", err)
	}
	if repo.data[keyOf(1001, "grp:88888")].LastMsgPreview != command.RecalledMessagePreview {
		t.Fatalf("expected group user_conversation preview refreshed")
	}
	if gm := repo.groupMeta["grp:88888"]; gm.LastMsgPreview != command.RecalledMessagePreview || !gm.UpdatedAt.After(metaUpdatedBefore) {
		t.Fatalf("expected group_timeline_meta preview refreshed and updated_at advanced, got %+v (before=%v)", gm, metaUpdatedBefore)
	}
}

func TestRecallBeforeMessageAccepted(t *testing.T) {
	for _, tc := range []struct {
		name, convID string
		convType     model.ConversationType
		mode         model.FanoutMode
	}{
		{"single", "c2c:1_2", model.ConversationTypeSingle, model.FanoutModeWrite},
		{"write", "grp:2", model.ConversationTypeGroup, model.FanoutModeWrite},
		{"read", "grp:2", model.ConversationTypeGroup, model.FanoutModeRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			repo := newMemConvRepo()
			dir := &fakeGroupDirectory{members: []uint64{1, 2}}
			consumed := &memConsumedStore{seen: make(map[string]bool)}
			h := command.NewHandler(repo, consumed, nil, nil, nil, dir, fakeTxManager{}, nil, nil, nil)
			recall := inbound.HandleMessageRecalledCommand{
				ConversationID: " " + tc.convID + " ", MsgID: math.MaxUint64, EventID: "recall",
			}
			if err := h.HandleMessageRecalled(ctx, recall); err != nil {
				t.Fatal(err)
			}
			if len(repo.data) != 0 || len(repo.groupMeta) != 0 {
				t.Fatal("recall alone created conversation state")
			}
			msg := inbound.HandleMessageAcceptedCommand{
				ConversationID: tc.convID, ConvType: tc.convType, FanoutMode: tc.mode,
				SenderID: 1, TargetID: 2, MsgID: recall.MsgID, Seq: 1, Preview: "original",
				EventID: "accepted", ConsumerGroup: "cg-conversation-updater",
			}
			if err := h.HandleMessageAccepted(ctx, msg); err != nil {
				t.Fatal(err)
			}
			sender := repo.data[keyOf(1, tc.convID)]
			if sender == nil || sender.ReadSeq != 1 || sender.UnreadCount != 0 {
				t.Fatalf("sender state: %+v", sender)
			}
			if tc.mode == model.FanoutModeWrite {
				peer := repo.data[keyOf(2, tc.convID)]
				if peer == nil || peer.ReadSeq != 0 || peer.UnreadCount != 1 || peer.MaxSeq != 1 ||
					peer.LastMsgID != msg.MsgID || peer.LastMsgPreview != command.RecalledMessagePreview ||
					sender.LastMsgPreview != command.RecalledMessagePreview {
					t.Fatalf("late accepted event: sender=%+v peer=%+v", sender, peer)
				}
			} else if len(repo.data) != 1 || dir.calls != 0 || repo.batchUpsertCalls != 0 {
				t.Fatal("read fanout modified other members")
			}
			if tc.convType == model.ConversationTypeGroup {
				meta := repo.groupMeta[tc.convID]
				if meta == nil || meta.MaxSeq != 1 || meta.LastMsgID != msg.MsgID || meta.LastMsgPreview != command.RecalledMessagePreview {
					t.Fatalf("late accepted event: meta=%+v", meta)
				}
			}
			if floor, err := h.ClearHistory(ctx, inbound.ClearHistoryCommand{UserID: 1, ConversationID: tc.convID}); err != nil || floor != 1 {
				t.Fatalf("clear: floor=%d err=%v", floor, err)
			}
			version := repo.data[keyOf(1, tc.convID)].SyncVersion
			for _, id := range []string{"accepted", "replay"} {
				msg.EventID = id
				if err := h.HandleMessageAccepted(ctx, msg); err != nil {
					t.Fatal(err)
				}
			}
			if got := repo.data[keyOf(1, tc.convID)]; got.MinVisibleSeq != 1 || got.SyncVersion != version {
				t.Fatalf("replay changed cleared conversation: %+v", got)
			}
		})
	}
}

func TestRecallIdentityAndValidation(t *testing.T) {
	repo := newMemConvRepo()
	h := command.NewHandler(repo, nil, nil, nil, nil, nil, fakeTxManager{}, nil, nil, nil)
	ctx := t.Context()
	if err := h.HandleMessageRecalled(ctx, inbound.HandleMessageRecalledCommand{ConversationID: " ", MsgID: 1}); !errors.Is(err, model.ErrInvalidConversationID) {
		t.Fatalf("blank conversation ID: %v", err)
	}
	if err := h.HandleMessageRecalled(ctx, inbound.HandleMessageRecalledCommand{ConversationID: "c2c:1_2"}); !errors.Is(err, model.ErrInvalidMsgID) {
		t.Fatalf("zero message ID: %v", err)
	}
	if err := h.HandleMessageRecalled(ctx, inbound.HandleMessageRecalledCommand{ConversationID: "c2c:1_2", MsgID: 7, Seq: 1}); err != nil {
		t.Fatal(err)
	}
	for _, msg := range []inbound.HandleMessageAcceptedCommand{
		{ConversationID: "c2c:1_3", TargetID: 3, MsgID: 7},
		{ConversationID: "c2c:1_2", TargetID: 2, MsgID: 8},
	} {
		msg.SenderID, msg.ConvType, msg.Seq, msg.Preview = 1, model.ConversationTypeSingle, 1, "unrelated"
		if err := h.HandleMessageAccepted(ctx, msg); err != nil {
			t.Fatal(err)
		}
		if got := repo.data[keyOf(1, msg.ConversationID)]; got == nil || got.LastMsgPreview != msg.Preview {
			t.Fatalf("recall leaked across message identities: %+v", got)
		}
	}
}
