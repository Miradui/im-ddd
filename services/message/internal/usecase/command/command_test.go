package command_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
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
}

func (s *fakeSeqAllocator) NextSeq(_ context.Context, convID model.ConversationID) (uint64, error) {
	s.calls++
	if s.seqs == nil {
		s.seqs = make(map[string]uint64)
	}
	s.seqs[convID.String()]++
	return s.seqs[convID.String()], nil
}

type fakeIdempStore struct {
	data map[string]outbound.IdempotencyRecord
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

type fakePolicy struct {
	mode model.FanoutMode
	err  error
}

func (p *fakePolicy) CanSend(_ context.Context, _ uint64, _ model.ConversationID, _ model.ConversationType, _ uint64) (model.FanoutMode, error) {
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
	byID         map[uint64]*model.Message
	byClientKey  map[string]*model.Message
	savedEvents  []ddd.DomainEvent
	committedSeq uint64
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{
		byID:        make(map[uint64]*model.Message),
		byClientKey: make(map[string]*model.Message),
	}
}

func (r *fakeRepo) clientKey(uid uint64, cid string) string {
	return cid + "|" + string(rune(uid))
}

func (r *fakeRepo) FindByClientMsgID(_ context.Context, senderID uint64, clientMsgID string) (*model.Message, error) {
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
	params.Seq = r.committedSeq + 1
	msg, err := model.NewMessage(params)
	if err != nil {
		return nil, err
	}
	r.committedSeq = params.Seq
	r.byID[msg.MsgID()] = msg
	r.byClientKey[ck] = msg
	r.savedEvents = append(r.savedEvents, msg.PullEvents()...)
	return msg, nil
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
