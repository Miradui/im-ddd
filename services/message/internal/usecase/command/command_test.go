package command_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/idgen"
	"github.com/hxf/im-ddd/services/message/internal/domain/event"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/command"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

type fakeIDGen struct {
	next atomic.Uint64
}

func (g *fakeIDGen) NextID() (uint64, error) {
	return g.next.Add(1) + 70000, nil
}

type fakeSeqAllocator struct {
	seqs  map[string]uint64
	calls int
	err   error
}

func (s *fakeSeqAllocator) NextSeq(_ context.Context, convID model.ConversationID) (uint64, error) {
	s.calls++
	if s.err != nil {
		return 0, s.err
	}
	if s.seqs == nil {
		s.seqs = make(map[string]uint64)
	}
	s.seqs[convID.String()]++
	return s.seqs[convID.String()], nil
}

type fakeIdempStore struct {
	data         map[string]outbound.IdempotencyRecord
	getManyCalls int
	setManyCalls int
	getManyErr   error
}

func (s *fakeIdempStore) key(uid uint64, cid string) string {
	return cid + ":" + string(rune(uid))
}

func (s *fakeIdempStore) Get(_ context.Context, senderID uint64, clientMsgID string) (*outbound.IdempotencyRecord, bool, error) {
	if s.data == nil {
		return nil, false, nil
	}
	rec, ok := s.data[s.key(senderID, clientMsgID)]
	if !ok {
		return nil, false, nil
	}
	cp := rec
	return &cp, true, nil
}

func (s *fakeIdempStore) Set(_ context.Context, senderID uint64, clientMsgID string, rec outbound.IdempotencyRecord) error {
	if s.data == nil {
		s.data = make(map[string]outbound.IdempotencyRecord)
	}
	s.data[s.key(senderID, clientMsgID)] = rec
	return nil
}

func (s *fakeIdempStore) GetMany(_ context.Context, keys []outbound.IdempotencyKey) ([]*outbound.IdempotencyRecord, error) {
	s.getManyCalls++
	if s.getManyErr != nil {
		return nil, s.getManyErr
	}
	out := make([]*outbound.IdempotencyRecord, len(keys))
	for i, k := range keys {
		if s.data == nil {
			continue
		}
		if rec, ok := s.data[s.key(k.SenderID, k.ClientMsgID)]; ok {
			cp := rec
			out[i] = &cp
		}
	}
	return out, nil
}

func (s *fakeIdempStore) SetMany(_ context.Context, entries []outbound.IdempotencyEntry) error {
	s.setManyCalls++
	if s.data == nil {
		s.data = make(map[string]outbound.IdempotencyRecord)
	}
	for _, e := range entries {
		s.data[s.key(e.SenderID, e.ClientMsgID)] = e.Record
	}
	return nil
}

type fakePolicy struct {
	mode         model.FanoutMode
	err          error
	canSendFn    func(senderID uint64, convID model.ConversationID, convType model.ConversationType, targetID uint64) (model.FanoutMode, error)
	canSendCtxFn func(ctx context.Context, senderID uint64, convID model.ConversationID, convType model.ConversationType, targetID uint64) (model.FanoutMode, error)
	calls        int
}

func (p *fakePolicy) CanSend(ctx context.Context, senderID uint64, convID model.ConversationID, convType model.ConversationType, targetID uint64) (model.FanoutMode, error) {
	p.calls++
	if p.canSendCtxFn != nil {
		return p.canSendCtxFn(ctx, senderID, convID, convType, targetID)
	}
	if p.canSendFn != nil {
		return p.canSendFn(senderID, convID, convType, targetID)
	}
	if p.err != nil {
		return model.FanoutModeUnspecified, p.err
	}
	if p.mode == model.FanoutModeUnspecified {
		return model.FanoutModeWrite, nil
	}
	return p.mode, nil
}

type fakeNotifier struct {
	count atomic.Int32
}

func (n *fakeNotifier) Notify() {
	n.count.Add(1)
}

type fakeRepo struct {
	byID            map[uint64]*model.Message
	byClientKey     map[string]*model.Message
	savedEvents     []ddd.DomainEvent
	committedSeq    uint64
	seqByConv       map[string]uint64
	findClientCalls int
	batchCalls      int
	batchRuns       []string
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		byID:        make(map[uint64]*model.Message),
		byClientKey: make(map[string]*model.Message),
		seqByConv:   make(map[string]uint64),
	}
}

func (r *fakeRepo) clientKey(uid uint64, cid string) string {
	return cid + "|" + string(rune(uid))
}

func (r *fakeRepo) nextConvSeq(convID string) uint64 {
	cur := r.seqByConv[convID]
	if cur == 0 && len(r.seqByConv) == 0 && r.committedSeq > 0 {
		cur = r.committedSeq
	}
	cur++
	r.seqByConv[convID] = cur
	return cur
}

func (r *fakeRepo) FindByClientMsgID(_ context.Context, senderID uint64, clientMsgID string) (*model.Message, error) {
	r.findClientCalls++
	m, ok := r.byClientKey[r.clientKey(senderID, clientMsgID)]
	if !ok {
		return nil, model.ErrMessageNotFound
	}
	return m, nil
}

func (r *fakeRepo) FindByID(_ context.Context, msgID uint64) (*model.Message, error) {
	m, ok := r.byID[msgID]
	if !ok {
		return nil, model.ErrMessageNotFound
	}
	return m, nil
}

func (r *fakeRepo) AppendWithOutbox(_ context.Context, params model.NewMessageParams) (*model.Message, error) {
	ck := r.clientKey(params.SenderID, params.ClientMsgID)
	if _, exists := r.byClientKey[ck]; exists {
		return nil, model.ErrDuplicateMessage
	}
	params.Seq = r.nextConvSeq(params.ConversationID.String())
	msg, err := model.NewMessage(params)
	if err != nil {
		return nil, err
	}
	r.byID[msg.MsgID()] = msg
	r.byClientKey[ck] = msg
	r.savedEvents = append(r.savedEvents, msg.PullEvents()...)
	return msg, nil
}

func (r *fakeRepo) AppendBatchWithOutbox(_ context.Context, convID model.ConversationID, items []outbound.BatchAppendItem) ([]*model.Message, error) {
	r.batchCalls++
	r.batchRuns = append(r.batchRuns, convID.String())
	// Atomic duplicate check before mutating state (mirrors MongoDB tx rollback).
	seen := make(map[string]bool, len(items))
	for _, it := range items {
		ck := r.clientKey(it.Params.SenderID, it.Params.ClientMsgID)
		if _, exists := r.byClientKey[ck]; exists || seen[ck] {
			return nil, model.ErrDuplicateMessage
		}
		seen[ck] = true
	}
	out := make([]*model.Message, len(items))
	for i, it := range items {
		p := it.Params
		p.Seq = r.nextConvSeq(convID.String())
		msg, err := model.NewMessage(p)
		if err != nil {
			return nil, err
		}
		out[i] = msg
		r.byID[msg.MsgID()] = msg
		r.byClientKey[r.clientKey(p.SenderID, p.ClientMsgID)] = msg
		r.savedEvents = append(r.savedEvents, msg.PullEvents()...)
	}
	return out, nil
}

func (r *fakeRepo) UpdateWithOutbox(_ context.Context, msg *model.Message, events []ddd.DomainEvent) error {
	r.byID[msg.MsgID()] = msg
	r.savedEvents = append(r.savedEvents, events...)
	return nil
}

func TestSendMessageHandler_FullFlowAndDeduplication(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	seqAlloc := &fakeSeqAllocator{}
	idemp := &fakeIdempStore{}
	notifier := &fakeNotifier{}
	clock := ddd.NewFixedClock(time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC))

	policy := &fakePolicy{}
	uc := command.NewSendMessageHandler(repo, seqAlloc, idemp, policy, notifier, &fakeIDGen{}, clock, nil)

	cmd := inbound.SendMessageCommand{
		SenderID:    1002,
		ClientMsgID: "cli-001",
		ConvType:    model.ConvTypeSingle,
		TargetID:    1001,
		MsgType:     model.MsgTypeText,
		Payload:     model.MessagePayload{Text: &model.TextBody{Content: "hello"}},
	}

	// 1. Initial send succeeds and computes deterministic c2c:1001_1002.
	res1, err := uc.Execute(ctx, cmd)
	if err != nil {
		t.Fatalf("first send failed: %v", err)
	}
	if res1.ConversationID != "c2c:1001_1002" || res1.Seq != 1 || res1.Deduplicated {
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if notifier.count.Load() != 1 || len(repo.savedEvents) != 1 {
		t.Fatalf("expected 1 notify and 1 outbox event, got notify=%d events=%d", notifier.count.Load(), len(repo.savedEvents))
	}

	// 2. Retry hits Redis idempotency cache -> Deduplicated=true, no new seq allocated.
	res2, err := uc.Execute(ctx, cmd)
	if err != nil {
		t.Fatalf("second send failed: %v", err)
	}
	if !res2.Deduplicated || res2.MsgID != res1.MsgID || res2.Seq != res1.Seq {
		t.Fatalf("expected deduplicated match, got %+v", res2)
	}
	if seqAlloc.calls != 1 {
		t.Fatalf("expected no extra seq allocation on cache hit, got %d calls", seqAlloc.calls)
	}

	// An ACK lost before a policy change must still be recoverable on a cache miss.
	policy.err = model.ErrSendForbidden
	clock.Advance(time.Minute)
	idemp.data = nil
	res3, err := uc.Execute(ctx, cmd)
	if err != nil {
		t.Fatalf("third send (DB duplicate fallback) failed: %v", err)
	}
	if !res3.Deduplicated || res3.MsgID != res1.MsgID || res3.Seq != res1.Seq || res3.ServerTsMs != res1.ServerTsMs {
		t.Fatalf("expected DB fallback deduplicated match, got %+v", res3)
	}
	cmd.ClientMsgID = "new-message"
	if ack, err := uc.Execute(ctx, cmd); !errors.Is(err, model.ErrSendForbidden) || ack != nil {
		t.Fatalf("new sends must still follow the current policy: ack=%+v err=%v", ack, err)
	}
	if notifier.count.Load() != 1 || seqAlloc.calls != 1 || len(repo.savedEvents) != 1 {
		t.Fatalf("duplicate or rejected sends must not reserve or notify again")
	}
}

func TestSendMessageHandler_CommittedSeqAndEarlyRejections(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	repo.committedSeq = 1
	seqAlloc := &fakeSeqAllocator{}
	notifier := &fakeNotifier{}
	clock := ddd.NewFixedClock(time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC))

	cache := &fakeIdempStore{}
	uc := command.NewSendMessageHandler(repo, seqAlloc, cache, &fakePolicy{}, notifier, &fakeIDGen{}, clock, nil)

	// Invalid payload rejected BEFORE allocating seq.
	_, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID:    1001,
		ClientMsgID: "bad-1",
		ConvType:    model.ConvTypeSingle,
		TargetID:    1002,
		MsgType:     model.MsgTypeText,
		Payload:     model.MessagePayload{Text: &model.TextBody{Content: ""}},
	})
	if !errors.Is(err, model.ErrTextEmpty) {
		t.Fatalf("expected ErrTextEmpty, got %v", err)
	}
	if seqAlloc.calls != 0 {
		t.Fatalf("invalid payload must not consume a seq, got %d calls", seqAlloc.calls)
	}

	// Candidate 1 is stale. The committed seq must drive both the ACK and cache.
	res, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID:    1001,
		ClientMsgID: "retry-seq-1",
		ConvType:    model.ConvTypeSingle,
		TargetID:    1002,
		MsgType:     model.MsgTypeText,
		Payload:     model.MessagePayload{Text: &model.TextBody{Content: "recovered"}},
	})
	if err != nil {
		t.Fatalf("expected append to succeed, got %v", err)
	}
	if res.Seq != 2 {
		t.Fatalf("expected committed seq=2, got %d", res.Seq)
	}

	if rec, hit, err := cache.Get(ctx, 1001, "retry-seq-1"); err != nil || !hit || rec.Seq != 2 || seqAlloc.calls != 1 {
		t.Fatalf("cached ACK must reflect committed seq, got %+v and %d allocations", rec, seqAlloc.calls)
	}

	// Policy rejection blocks before seq allocation.
	deniedUC := command.NewSendMessageHandler(repo, seqAlloc, nil, &fakePolicy{err: model.ErrSendNotAllowed}, notifier, &fakeIDGen{}, clock, nil)
	callsBefore := seqAlloc.calls
	_, err = deniedUC.Execute(ctx, inbound.SendMessageCommand{
		SenderID:    1001,
		ClientMsgID: "blocked-1",
		ConvType:    model.ConvTypeSingle,
		TargetID:    1002,
		MsgType:     model.MsgTypeText,
		Payload:     model.MessagePayload{Text: &model.TextBody{Content: "hi"}},
	})
	if !errors.Is(err, model.ErrSendNotAllowed) {
		t.Fatalf("expected ErrSendNotAllowed, got %v", err)
	}
	if seqAlloc.calls != callsBefore {
		t.Fatalf("policy rejection must not allocate seq")
	}
}

func TestRecallMessageHandler_IdempotentAndNotify(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	notifier := &fakeNotifier{}
	baseTime := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	clock := ddd.NewFixedClock(baseTime)

	convID, _ := model.NewSingleConversationID(1001, 1002)
	msg, err := model.NewMessage(model.NewMessageParams{
		MsgID:          555,
		ConversationID: convID,
		ConvType:       model.ConvTypeSingle,
		TargetID:       1002,
		Seq:            1,
		SenderID:       1001,
		ClientMsgID:    "c-555",
		MsgType:        model.MsgTypeText,
		Payload:        model.MessagePayload{Text: &model.TextBody{Content: "oops"}},
		CreatedAt:      baseTime,
	})
	if err != nil {
		t.Fatalf("setup message: %v", err)
	}
	_ = msg.PullEvents()
	repo.byID[555] = msg

	uc := command.NewRecallMessageHandler(repo, nil, notifier, 2*time.Minute, clock)

	clock.Advance(30 * time.Second)
	res1, err := uc.Execute(ctx, inbound.RecallMessageCommand{OperatorID: 1001, MsgID: 555})
	if err != nil {
		t.Fatalf("first recall failed: %v", err)
	}
	if !res1.OK || res1.RecalledAtMs != baseTime.Add(30*time.Second).UnixMilli() {
		t.Fatalf("unexpected recall result: %+v", res1)
	}
	if notifier.count.Load() != 1 || len(repo.savedEvents) != 1 {
		t.Fatalf("expected 1 notify and 1 recall event")
	}

	// Second recall is idempotent and does NOT write another outbox event.
	clock.Advance(5 * time.Second)
	res2, err := uc.Execute(ctx, inbound.RecallMessageCommand{OperatorID: 1001, MsgID: 555})
	if err != nil {
		t.Fatalf("second idempotent recall failed: %v", err)
	}
	if !res2.OK || res2.RecalledAtMs != res1.RecalledAtMs {
		t.Fatalf("expected identical idempotent recall result, got %+v", res2)
	}
	if notifier.count.Load() != 1 || len(repo.savedEvents) != 1 {
		t.Fatalf("idempotent recall must not emit duplicate events")
	}
}

type fakeRoleResolver struct {
	opRole     model.GroupRole
	senderRole model.GroupRole
}

func (r *fakeRoleResolver) ResolveGroupRoles(_ context.Context, _, _, _ uint64) (model.GroupRole, model.GroupRole, error) {
	return r.opRole, r.senderRole, nil
}

func TestSendMessageHandler_LargeGroupPropagatesReadFanout(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	seqAlloc := &fakeSeqAllocator{}
	notifier := &fakeNotifier{}
	clock := ddd.NewFixedClock(time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC))

	uc := command.NewSendMessageHandler(
		repo, seqAlloc, nil,
		&fakePolicy{mode: model.FanoutModeRead},
		notifier, &fakeIDGen{}, clock, nil,
	)

	res, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID:    1001,
		ClientMsgID: "grp-read-1",
		ConvType:    model.ConvTypeGroup,
		TargetID:    90001,
		MsgType:     model.MsgTypeText,
		Payload:     model.MessagePayload{Text: &model.TextBody{Content: "hello big group"}},
	})
	if err != nil {
		t.Fatalf("send large group message failed: %v", err)
	}
	if res.ConversationID != "grp:90001" || res.Seq != 1 {
		t.Fatalf("unexpected res: %+v", res)
	}
	if len(repo.savedEvents) != 1 {
		t.Fatalf("expected 1 outbox event, got %d", len(repo.savedEvents))
	}
	accepted, ok := repo.savedEvents[0].(event.MessageAccepted)
	if !ok {
		t.Fatalf("expected event.MessageAccepted, got %T", repo.savedEvents[0])
	}
	if model.FanoutMode(accepted.FanoutMode) != model.FanoutModeRead {
		t.Fatalf("expected MessageAccepted.FanoutMode == FanoutModeRead, got %v", accepted.FanoutMode)
	}
}

func TestRecallMessageHandler_GroupOwnerAndAdminInvariants(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	notifier := &fakeNotifier{}
	baseTime := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	clock := ddd.NewFixedClock(baseTime)

	convID, _ := model.NewGroupConversationID(90001)
	msg, err := model.NewMessage(model.NewMessageParams{
		MsgID:          777,
		ConversationID: convID,
		ConvType:       model.ConvTypeGroup,
		TargetID:       90001,
		Seq:            1,
		SenderID:       2001,
		ClientMsgID:    "grp-m-777",
		MsgType:        model.MsgTypeText,
		Payload:        model.MessagePayload{Text: &model.TextBody{Content: "old msg"}},
		CreatedAt:      baseTime,
	})
	if err != nil {
		t.Fatalf("setup message: %v", err)
	}
	_ = msg.PullEvents()
	repo.byID[777] = msg

	// Past the 2-minute recall window
	clock.Advance(10 * time.Minute)

	// Admin trying to recall Owner's message -> forbidden
	adminVsOwner := command.NewRecallMessageHandler(repo, &fakeRoleResolver{
		opRole:     model.GroupRoleAdmin,
		senderRole: model.GroupRoleOwner,
	}, notifier, 2*time.Minute, clock)
	if _, err := adminVsOwner.Execute(ctx, inbound.RecallMessageCommand{OperatorID: 3001, MsgID: 777}); !errors.Is(err, model.ErrRecallForbidden) {
		t.Fatalf("expected ErrRecallForbidden for admin recalling owner, got %v", err)
	}

	// Owner recalling Member's message past 2-minute window -> allowed!
	ownerVsMember := command.NewRecallMessageHandler(repo, &fakeRoleResolver{
		opRole:     model.GroupRoleOwner,
		senderRole: model.GroupRoleMember,
	}, notifier, 2*time.Minute, clock)
	res, err := ownerVsMember.Execute(ctx, inbound.RecallMessageCommand{OperatorID: 1001, MsgID: 777})
	if err != nil || !res.OK {
		t.Fatalf("expected group owner recall to succeed past window, got res=%+v err=%v", res, err)
	}
}

type fakeMediaVerifier struct {
	readyIDs map[string]bool
	calls    []string
}

func (v *fakeMediaVerifier) VerifyMediaReady(_ context.Context, mediaID string) error {
	v.calls = append(v.calls, mediaID)
	if !v.readyIDs[mediaID] {
		return model.ErrInvalidPayload.WithMessage("media asset not ready")
	}
	return nil
}

func TestSendMessageHandler_RichMediaVerification(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	seqAlloc := &fakeSeqAllocator{}
	notifier := &fakeNotifier{}
	clock := ddd.NewFixedClock(time.Date(2026, 12, 11, 11, 0, 0, 0, time.UTC))

	verifier := &fakeMediaVerifier{
		readyIDs: map[string]bool{
			"med-img-ready":   true,
			"med-voice-ready": true,
			"med-file-ready":  true,
		},
	}

	uc := command.NewSendMessageHandler(
		repo, seqAlloc, nil, &fakePolicy{}, notifier, &fakeIDGen{}, clock, nil,
		command.WithMediaVerifier(verifier),
	)

	// 1. Unready image media is rejected BEFORE allocating seq (zero sequence holes!).
	_, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID:    1001,
		ClientMsgID: "img-unready-1",
		ConvType:    model.ConvTypeSingle,
		TargetID:    1002,
		MsgType:     model.MsgTypeImage,
		Payload: model.MessagePayload{
			Image: &model.ImageBody{
				MediaID:   "med-img-pending",
				Width:     800,
				Height:    600,
				MimeType:  "image/png",
				SizeBytes: 2048,
			},
		},
	})
	if !errors.Is(err, model.ErrInvalidPayload) {
		t.Fatalf("expected ErrInvalidPayload for unready image, got %v", err)
	}
	if !strings.Contains(err.Error(), "media asset not ready") {
		t.Fatalf("expected 'media asset not ready' error message, got %q", err.Error())
	}
	if seqAlloc.calls != 0 {
		t.Fatalf("unready media must NOT allocate seq, got %d seq calls", seqAlloc.calls)
	}
	if len(repo.savedEvents) != 0 || notifier.count.Load() != 0 {
		t.Fatalf("unready media must not persist or notify")
	}

	// 2. Ready image, voice, and file messages pass verification and allocate contiguous seqs 1, 2, 3.
	readyCases := []struct {
		name        string
		clientMsgID string
		msgType     model.MessageType
		payload     model.MessagePayload
		wantSeq     uint64
	}{
		{
			name:        "image",
			clientMsgID: "img-ok-1",
			msgType:     model.MsgTypeImage,
			payload: model.MessagePayload{
				Image: &model.ImageBody{
					MediaID:   "med-img-ready",
					Width:     1920,
					Height:    1080,
					MimeType:  "image/jpeg",
					SizeBytes: 4096,
				},
			},
			wantSeq: 1,
		},
		{
			name:        "voice",
			clientMsgID: "voice-ok-1",
			msgType:     model.MsgTypeVoice,
			payload: model.MessagePayload{
				Voice: &model.VoiceBody{
					MediaID:     "med-voice-ready",
					DurationSec: 12,
					SizeBytes:   8192,
				},
			},
			wantSeq: 2,
		},
		{
			name:        "file",
			clientMsgID: "file-ok-1",
			msgType:     model.MsgTypeFile,
			payload: model.MessagePayload{
				File: &model.FileBody{
					MediaID:   "med-file-ready",
					FileName:  "design.pdf",
					MimeType:  "application/pdf",
					SizeBytes: 65536,
				},
			},
			wantSeq: 3,
		},
	}

	for _, tc := range readyCases {
		res, sendErr := uc.Execute(ctx, inbound.SendMessageCommand{
			SenderID:    1001,
			ClientMsgID: tc.clientMsgID,
			ConvType:    model.ConvTypeSingle,
			TargetID:    1002,
			MsgType:     tc.msgType,
			Payload:     tc.payload,
		})
		if sendErr != nil {
			t.Fatalf("%s send failed: %v", tc.name, sendErr)
		}
		if res.Seq != tc.wantSeq {
			t.Fatalf("%s expected seq=%d, got %d", tc.name, tc.wantSeq, res.Seq)
		}
	}

	// 3. Text message bypasses media verifier completely.
	callsBeforeText := len(verifier.calls)
	resText, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID:    1001,
		ClientMsgID: "text-ok-1",
		ConvType:    model.ConvTypeSingle,
		TargetID:    1002,
		MsgType:     model.MsgTypeText,
		Payload:     model.MessagePayload{Text: &model.TextBody{Content: "plain text"}},
	})
	if err != nil || resText.Seq != 4 {
		t.Fatalf("text send failed: res=%+v err=%v", resText, err)
	}
	if len(verifier.calls) != callsBeforeText {
		t.Fatalf("text message should not invoke MediaVerifier, calls grew from %d to %d", callsBeforeText, len(verifier.calls))
	}
}

func TestSendMessageHandler_SkipsUpfrontFindOnNewMessageAndTxMode(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	idemp := &fakeIdempStore{}
	policy := &fakePolicy{}
	notifier := &fakeNotifier{}
	clock := ddd.NewFixedClock(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC))

	// nil seqAllocator exercises SEQ_ALLOCATOR_MODE=tx.
	uc := command.NewSendMessageHandler(repo, nil, idemp, policy, notifier, &fakeIDGen{}, clock, nil)

	res, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID:    1001,
		ClientMsgID: "new-tx-1",
		ConvType:    model.ConvTypeSingle,
		TargetID:    1002,
		MsgType:     model.MsgTypeText,
		Payload:     model.MessagePayload{Text: &model.TextBody{Content: "hello tx"}},
	})
	if err != nil || res.Seq != 1 || res.Deduplicated {
		t.Fatalf("new tx send failed: res=%+v err=%v", res, err)
	}
	if repo.findClientCalls != 0 {
		t.Fatalf("new allowed send should skip upfront FindByClientMsgID, got %d calls", repo.findClientCalls)
	}

	// Evict cache and retry while allowed -> unique index triggers fallback lookup.
	idemp.data = nil
	dup, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID:    1001,
		ClientMsgID: "new-tx-1",
		ConvType:    model.ConvTypeSingle,
		TargetID:    1002,
		MsgType:     model.MsgTypeText,
		Payload:     model.MessagePayload{Text: &model.TextBody{Content: "hello tx"}},
	})
	if err != nil || !dup.Deduplicated || dup.MsgID != res.MsgID || dup.Seq != 1 {
		t.Fatalf("duplicate retry after cache eviction failed: dup=%+v err=%v", dup, err)
	}
	if repo.findClientCalls != 1 {
		t.Fatalf("expected 1 fallback FindByClientMsgID on duplicate, got %d", repo.findClientCalls)
	}

	// Evict cache and block sender -> retry of committed message still recovers original ACK.
	idemp.data = nil
	policy.err = model.ErrSendForbidden
	dupBlocked, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID:    1001,
		ClientMsgID: "new-tx-1",
		ConvType:    model.ConvTypeSingle,
		TargetID:    1002,
		MsgType:     model.MsgTypeText,
		Payload:     model.MessagePayload{Text: &model.TextBody{Content: "hello tx"}},
	})
	if err != nil || !dupBlocked.Deduplicated || dupBlocked.MsgID != res.MsgID || dupBlocked.Seq != 1 {
		t.Fatalf("committed retry after policy block failed: res=%+v err=%v", dupBlocked, err)
	}
}

func TestSendMessageHandler_ExecuteBatchSemantics(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	idemp := &fakeIdempStore{}
	notifier := &fakeNotifier{}
	clock := ddd.NewFixedClock(time.Date(2026, 12, 15, 11, 0, 0, 0, time.UTC))

	// Pre-commit two messages: one cached in Redis, one evicted from Redis (DB-only).
	policy := &fakePolicy{}
	uc := command.NewSendMessageHandler(repo, nil, idemp, policy, notifier, &fakeIDGen{}, clock, nil)
	cachedFirst, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID: 1001, ClientMsgID: "pre-cached", ConvType: model.ConvTypeSingle, TargetID: 1002,
		MsgType: model.MsgTypeText, Payload: model.MessagePayload{Text: &model.TextBody{Content: "c1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	evictedFirst, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID: 1001, ClientMsgID: "pre-evicted", ConvType: model.ConvTypeSingle, TargetID: 1002,
		MsgType: model.MsgTypeText, Payload: model.MessagePayload{Text: &model.TextBody{Content: "c2"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	delete(idemp.data, idemp.key(1001, "pre-evicted"))

	// Policy rejects target 1003 but allows 1002 and 1004; pre-evicted is still allowed
	// so it tests the AppendBatchWithOutbox -> ErrDuplicateMessage per-item fallback too.
	policy.canSendFn = func(_ uint64, _ model.ConversationID, _ model.ConversationType, targetID uint64) (model.FanoutMode, error) {
		if targetID == 1003 {
			return model.FanoutModeUnspecified, model.ErrSendForbidden
		}
		return model.FanoutModeWrite, nil
	}

	makeItem := func(cid string, target uint64, text string) inbound.BatchSendItem {
		return inbound.BatchSendItem{
			Cmd: inbound.SendMessageCommand{
				SenderID: 1001, ClientMsgID: cid, ConvType: model.ConvTypeSingle, TargetID: target,
				MsgType: model.MsgTypeText, Payload: model.MessagePayload{Text: &model.TextBody{Content: text}},
			},
			RequestID: cid,
		}
	}

	// 1. Clean single-conversation batch: 3 new messages commit in ONE AppendBatchWithOutbox call.
	notifierBefore := notifier.count.Load()
	policyCallsBefore := policy.calls
	out1 := uc.ExecuteBatch(ctx, []inbound.BatchSendItem{
		makeItem("b1", 1002, "m1"),
		makeItem("b2", 1002, "m2"),
		makeItem("b3", 1002, "m3"),
	})
	if len(out1) != 3 || repo.batchCalls != 1 || notifier.count.Load() != notifierBefore+1 {
		t.Fatalf("expected 1 batch commit & 1 notify: batchCalls=%d notifyDelta=%d", repo.batchCalls, notifier.count.Load()-notifierBefore)
	}
	if policy.calls-policyCallsBefore != 3 {
		t.Fatalf("expected per-message policy check (3 calls), got %d", policy.calls-policyCallsBefore)
	}
	if idemp.getManyCalls != 1 || idemp.setManyCalls != 1 {
		t.Fatalf("expected 1 GetMany and 1 SetMany, got get=%d set=%d", idemp.getManyCalls, idemp.setManyCalls)
	}
	for i, wantSeq := range []uint64{3, 4, 5} {
		if out1[i].Err != nil || out1[i].Result == nil || out1[i].Result.Seq != wantSeq || out1[i].Result.Deduplicated {
			t.Fatalf("batch1 item %d: got %+v, want seq=%d", i, out1[i], wantSeq)
		}
	}

	// 2. Mixed batch: invalid payload, cached hit, forbidden new, DB duplicate triggering batch fallback,
	// intra-batch duplicate, and cross-conversation causal runs [1002, 1004, 1002].
	out2 := uc.ExecuteBatch(ctx, []inbound.BatchSendItem{
		makeItem("bad-empty", 1002, ""),          // 0: invalid payload
		makeItem("pre-cached", 1002, "c1"),       // 1: Redis cache hit
		makeItem("blocked-new", 1003, "nope"),    // 2: policy forbidden
		makeItem("b4", 1002, "m4"),               // 3: new (run 1 -> 1002, triggers fallback due to item 4)
		makeItem("pre-evicted", 1002, "c2"),      // 4: uncached DB dup in same run
		makeItem("b4", 1002, "m4-intra-dup"),     // 5: intra-batch dup of item 3
		makeItem("other-conv", 1004, "m-other"),  // 6: different conv (run 2 -> 1004)
		makeItem("b5", 1002, "m5"),               // 7: back to 1002 (run 3 -> 1002, seq after b4)
	})
	if !errors.Is(out2[0].Err, model.ErrTextEmpty) {
		t.Fatalf("item 0: expected ErrTextEmpty, got %v", out2[0].Err)
	}
	if out2[1].Err != nil || !out2[1].Result.Deduplicated || out2[1].Result.MsgID != cachedFirst.MsgID {
		t.Fatalf("item 1: expected cached hit, got %+v", out2[1])
	}
	if !errors.Is(out2[2].Err, model.ErrSendForbidden) {
		t.Fatalf("item 2: expected ErrSendForbidden, got %v", out2[2].Err)
	}
	if out2[3].Err != nil || out2[3].Result.Seq != 6 || out2[3].Result.Deduplicated {
		t.Fatalf("item 3: expected new seq=6, got %+v", out2[3])
	}
	if out2[4].Err != nil || !out2[4].Result.Deduplicated || out2[4].Result.MsgID != evictedFirst.MsgID || out2[4].Result.Seq != evictedFirst.Seq {
		t.Fatalf("item 4: expected evicted DB dup fallback, got %+v", out2[4])
	}
	if out2[5].Err != nil || !out2[5].Result.Deduplicated || out2[5].Result.MsgID != out2[3].Result.MsgID || out2[5].Result.Seq != 6 {
		t.Fatalf("item 5: expected intra-batch dup of item 3, got %+v", out2[5])
	}
	if out2[6].Err != nil || out2[6].Result.ConversationID != "c2c:1001_1004" || out2[6].Result.Seq != 1 {
		t.Fatalf("item 6: expected conv 1001_1004 seq=1, got %+v", out2[6])
	}
	if out2[7].Err != nil || out2[7].Result.ConversationID != "c2c:1001_1002" || out2[7].Result.Seq != 7 {
		t.Fatalf("item 7: expected conv 1001_1002 seq=7, got %+v", out2[7])
	}
}

func TestSendMessageHandler_FailedFirstIntraBatchDuplicatePreservesOrder(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	clock := ddd.NewFixedClock(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC))

	// First attempt on "m1" fails transiently, retry "m1" succeeds, followed by "m2".
	// Causal order MUST commit m1 at seq=1 and m2 at seq=2.
	attempts := 0
	policy := &fakePolicy{
		canSendFn: func(_ uint64, _ model.ConversationID, _ model.ConversationType, _ uint64) (model.FanoutMode, error) {
			attempts++
			if attempts == 1 {
				return model.FanoutModeUnspecified, errors.New("transient relation timeout")
			}
			return model.FanoutModeWrite, nil
		},
	}
	uc := command.NewSendMessageHandler(repo, nil, &fakeIdempStore{}, policy, &fakeNotifier{}, &fakeIDGen{}, clock, nil)

	mk := func(cid, text string) inbound.BatchSendItem {
		return inbound.BatchSendItem{
			Cmd: inbound.SendMessageCommand{
				SenderID: 1001, ClientMsgID: cid, ConvType: model.ConvTypeSingle, TargetID: 1002,
				MsgType: model.MsgTypeText, Payload: model.MessagePayload{Text: &model.TextBody{Content: text}},
			},
			RequestID: cid,
		}
	}

	out := uc.ExecuteBatch(ctx, []inbound.BatchSendItem{
		mk("m1", "first-attempt"),
		mk("m1", "retry-attempt"),
		mk("m2", "follow-up"),
	})
	if out[0].Err == nil || out[0].Result != nil {
		t.Fatalf("item 0: expected transient error, got %+v", out[0])
	}
	if out[1].Err != nil || out[1].Result == nil || out[1].Result.Seq != 1 || out[1].Result.Deduplicated {
		t.Fatalf("item 1 (retry m1): expected seq=1 before m2, got %+v", out[1])
	}
	if out[2].Err != nil || out[2].Result == nil || out[2].Result.Seq != 2 || out[2].Result.Deduplicated {
		t.Fatalf("item 2 (m2): expected seq=2 after m1, got %+v", out[2])
	}
}

func TestSendMessageHandler_BatchEdgeCasesAndSeqAllocatorFallback(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	idemp := &fakeIdempStore{}
	seqAlloc := &fakeSeqAllocator{}
	policy := &fakePolicy{}
	notifier := &fakeNotifier{}
	clock := ddd.NewFixedClock(time.Date(2026, 12, 15, 13, 0, 0, 0, time.UTC))
	verifier := &fakeMediaVerifier{readyIDs: map[string]bool{"med-ok": true}}

	uc := command.NewSendMessageHandler(
		repo, seqAlloc, idemp, policy, notifier, &fakeIDGen{}, clock, nil,
		command.WithMediaVerifier(verifier),
	)

	// Commit one baseline message, then evict Redis cache.
	committed, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID: 1001, ClientMsgID: "already-sent", ConvType: model.ConvTypeSingle, TargetID: 1002,
		MsgType: model.MsgTypeText, Payload: model.MessagePayload{Text: &model.TextBody{Content: "committed"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	idemp.data = nil

	// 1. Unary Redis outage on seqAllocator still recovers committed retry from MongoDB.
	seqAlloc.err = errors.New("redis connection refused")
	recov, err := uc.Execute(ctx, inbound.SendMessageCommand{
		SenderID: 1001, ClientMsgID: "already-sent", ConvType: model.ConvTypeSingle, TargetID: 1002,
		MsgType: model.MsgTypeText, Payload: model.MessagePayload{Text: &model.TextBody{Content: "committed"}},
	})
	if err != nil || !recov.Deduplicated || recov.MsgID != committed.MsgID || recov.Seq != committed.Seq {
		t.Fatalf("expected DB recovery when seqAllocator fails on committed retry: res=%+v err=%v", recov, err)
	}
	seqAlloc.err = nil

	// 2. Batch with GetMany error + policy-revoked committed retry + ready/unready media.
	idemp.data = nil
	idemp.getManyErr = errors.New("redis mget timeout")
	policy.canSendFn = func(_ uint64, _ model.ConversationID, _ model.ConversationType, targetID uint64) (model.FanoutMode, error) {
		if targetID == 1002 {
			return model.FanoutModeUnspecified, model.ErrSendForbidden
		}
		return model.FanoutModeWrite, nil
	}
	out := uc.ExecuteBatch(ctx, []inbound.BatchSendItem{
		{
			Cmd: inbound.SendMessageCommand{
				SenderID: 1001, ClientMsgID: "already-sent", ConvType: model.ConvTypeSingle, TargetID: 1002,
				MsgType: model.MsgTypeText, Payload: model.MessagePayload{Text: &model.TextBody{Content: "committed"}},
			},
		},
		{
			Cmd: inbound.SendMessageCommand{
				SenderID: 1001, ClientMsgID: "img-unready", ConvType: model.ConvTypeSingle, TargetID: 1005,
				MsgType: model.MsgTypeImage,
				Payload: model.MessagePayload{Image: &model.ImageBody{MediaID: "med-pending", Width: 100, Height: 100, MimeType: "image/png", SizeBytes: 10}},
			},
		},
		{
			Cmd: inbound.SendMessageCommand{
				SenderID: 1001, ClientMsgID: "img-ready", ConvType: model.ConvTypeSingle, TargetID: 1005,
				MsgType: model.MsgTypeImage,
				Payload: model.MessagePayload{Image: &model.ImageBody{MediaID: "med-ok", Width: 100, Height: 100, MimeType: "image/png", SizeBytes: 10}},
			},
		},
	})
	if out[0].Err != nil || !out[0].Result.Deduplicated || out[0].Result.MsgID != committed.MsgID {
		t.Fatalf("batch policy-revoked retry failed: %+v", out[0])
	}
	if !errors.Is(out[1].Err, model.ErrInvalidPayload) {
		t.Fatalf("batch unready media: expected ErrInvalidPayload, got %+v", out[1])
	}
	if out[2].Err != nil || out[2].Result == nil || out[2].Result.Seq != 1 {
		t.Fatalf("batch ready media failed: %+v", out[2])
	}

	// 3. Canceled context aborts remaining batch items immediately.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	canceledOut := uc.ExecuteBatch(canceledCtx, []inbound.BatchSendItem{
		{Cmd: inbound.SendMessageCommand{SenderID: 1001, ClientMsgID: "c1", ConvType: model.ConvTypeSingle, TargetID: 1005, MsgType: model.MsgTypeText, Payload: model.MessagePayload{Text: &model.TextBody{Content: "x"}}}},
		{Cmd: inbound.SendMessageCommand{SenderID: 1001, ClientMsgID: "c2", ConvType: model.ConvTypeSingle, TargetID: 1005, MsgType: model.MsgTypeText, Payload: model.MessagePayload{Text: &model.TextBody{Content: "y"}}}},
	})
	for i, o := range canceledOut {
		if !errors.Is(o.Err, context.Canceled) {
			t.Fatalf("canceled item %d: got %+v, want context.Canceled", i, o)
		}
	}
}

func TestSendMessageHandler_SnowflakeClockRollbackRecoversCommittedAck(t *testing.T) {
	ctx := context.Background()
	repo := newFakeRepo()
	idemp := &fakeIdempStore{}
	policy := &fakePolicy{}
	notifier := &fakeNotifier{}

	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	sf, err := idgen.NewSnowflake(
		1,
		idgen.WithMaxClockBackward(50*time.Millisecond),
		idgen.WithNowFunc(func() time.Time { return now }),
	)
	if err != nil {
		t.Fatalf("NewSnowflake: %v", err)
	}

	uc := command.NewSendMessageHandler(repo, nil, idemp, policy, notifier, sf, ddd.NewFixedClock(now), nil)

	mkCmd := func(cid string) inbound.SendMessageCommand {
		return inbound.SendMessageCommand{
			SenderID:    1001,
			ClientMsgID: cid,
			ConvType:    model.ConvTypeSingle,
			TargetID:    1002,
			MsgType:     model.MsgTypeText,
			Payload:     model.MessagePayload{Text: &model.TextBody{Content: cid}},
		}
	}

	committedSingle, err := uc.Execute(ctx, mkCmd("committed-single"))
	if err != nil || committedSingle.Seq != 1 {
		t.Fatalf("commit single failed: res=%+v err=%v", committedSingle, err)
	}
	committedBatch, err := uc.Execute(ctx, mkCmd("committed-batch"))
	if err != nil || committedBatch.Seq != 2 {
		t.Fatalf("commit batch baseline failed: res=%+v err=%v", committedBatch, err)
	}

	// Evict Redis idempotency cache and roll wall clock back by 100ms (> 50ms tolerance).
	idemp.data = nil
	now = now.Add(-100 * time.Millisecond)

	// 1. Unary retry recovers original ACK; genuinely new message fails with clock rollback error.
	recovered, err := uc.Execute(ctx, mkCmd("committed-single"))
	if err != nil || recovered == nil || !recovered.Deduplicated ||
		recovered.MsgID != committedSingle.MsgID || recovered.Seq != committedSingle.Seq {
		t.Fatalf("unary retry under clock rollback failed: res=%+v err=%v", recovered, err)
	}
	if _, err := uc.Execute(ctx, mkCmd("new-during-rollback")); !errors.Is(err, idgen.ErrClockMovedBackwards) {
		t.Fatalf("expected ErrClockMovedBackwards for new unary send, got %v", err)
	}

	// 2. Batch path recovers committed items while failing only genuinely new items.
	idemp.data = nil
	out := uc.ExecuteBatch(ctx, []inbound.BatchSendItem{
		{Cmd: mkCmd("committed-batch"), RequestID: "r1"},
		{Cmd: mkCmd("new-batch-during-rollback"), RequestID: "r2"},
		{Cmd: mkCmd("committed-single"), RequestID: "r3"},
	})
	if out[0].Err != nil || out[0].Result == nil || !out[0].Result.Deduplicated ||
		out[0].Result.MsgID != committedBatch.MsgID || out[0].Result.Seq != committedBatch.Seq {
		t.Fatalf("batch item 0 committed recovery failed: %+v", out[0])
	}
	if !errors.Is(out[1].Err, idgen.ErrClockMovedBackwards) || out[1].Result != nil {
		t.Fatalf("batch item 1 new message expected ErrClockMovedBackwards, got %+v", out[1])
	}
	if out[2].Err != nil || out[2].Result == nil || !out[2].Result.Deduplicated ||
		out[2].Result.MsgID != committedSingle.MsgID || out[2].Result.Seq != committedSingle.Seq {
		t.Fatalf("batch item 2 committed recovery failed: %+v", out[2])
	}
}

func TestSendMessageHandler_SlowLaterChecksDoNotStarveEarlierValidatedMessages(t *testing.T) {
	mkItem := func(cid string, target uint64) inbound.BatchSendItem {
		return inbound.BatchSendItem{
			Cmd: inbound.SendMessageCommand{
				SenderID:    1001,
				ClientMsgID: cid,
				ConvType:    model.ConvTypeSingle,
				TargetID:    target,
				MsgType:     model.MsgTypeText,
				Payload:     model.MessagePayload{Text: &model.TextBody{Content: cid}},
			},
			RequestID: cid,
		}
	}

	t.Run("cross_conversation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			repo := newFakeRepo()
			policy := &fakePolicy{
				canSendCtxFn: func(ctx context.Context, _ uint64, _ model.ConversationID, _ model.ConversationType, targetID uint64) (model.FanoutMode, error) {
					if targetID != 1002 {
						timer := time.NewTimer(1900 * time.Millisecond)
						defer timer.Stop()
						select {
						case <-timer.C:
						case <-ctx.Done():
							return model.FanoutModeUnspecified, ctx.Err()
						}
					}
					return model.FanoutModeWrite, nil
				},
			}
			uc := command.NewSendMessageHandler(repo, nil, &fakeIdempStore{}, policy, &fakeNotifier{}, &fakeIDGen{}, ddd.SystemClock{}, nil)

			ctx, cancel := context.WithTimeout(context.Background(), 5400*time.Millisecond)
			defer cancel()

			out := uc.ExecuteBatch(ctx, []inbound.BatchSendItem{
				mkItem("c-fast", 1002),
				mkItem("c-slow-1", 1003),
				mkItem("c-slow-2", 1004),
				mkItem("c-slow-3", 1005),
			})
			for i := range 3 {
				if out[i].Err != nil || out[i].Result == nil || out[i].Result.Seq != 1 {
					t.Fatalf("item %d should persist before later timeout: %+v", i, out[i])
				}
			}
			if !errors.Is(out[3].Err, context.DeadlineExceeded) || out[3].Result != nil {
				t.Fatalf("item 3 should time out cleanly: %+v", out[3])
			}
			if len(repo.byID) != 3 {
				t.Fatalf("expected 3 persisted messages, got %d", len(repo.byID))
			}
		})
	})

	t.Run("same_conversation_commit_reserve", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			repo := newFakeRepo()
			var calls int
			policy := &fakePolicy{
				canSendCtxFn: func(ctx context.Context, _ uint64, _ model.ConversationID, _ model.ConversationType, _ uint64) (model.FanoutMode, error) {
					calls++
					if calls > 1 {
						timer := time.NewTimer(1900 * time.Millisecond)
						defer timer.Stop()
						select {
						case <-timer.C:
						case <-ctx.Done():
							return model.FanoutModeUnspecified, ctx.Err()
						}
					}
					return model.FanoutModeWrite, nil
				},
			}
			uc := command.NewSendMessageHandler(repo, nil, &fakeIdempStore{}, policy, &fakeNotifier{}, &fakeIDGen{}, ddd.SystemClock{}, nil)

			ctx, cancel := context.WithTimeout(context.Background(), 5400*time.Millisecond)
			defer cancel()

			out := uc.ExecuteBatch(ctx, []inbound.BatchSendItem{
				mkItem("s-0", 2002),
				mkItem("s-1", 2002),
				mkItem("s-2", 2002),
				mkItem("s-3", 2002),
			})
			for i := range 3 {
				if out[i].Err != nil || out[i].Result == nil || out[i].Result.Seq != uint64(i+1) {
					t.Fatalf("same-conv item %d should commit at seq=%d before reserve expires: %+v", i, i+1, out[i])
				}
			}
			if !errors.Is(out[3].Err, context.DeadlineExceeded) || out[3].Result != nil {
				t.Fatalf("same-conv item 3 should time out cleanly: %+v", out[3])
			}
			if repo.batchCalls != 1 {
				t.Fatalf("expected 1 atomic batch commit for items 0..2, got %d", repo.batchCalls)
			}
		})
	})
}
