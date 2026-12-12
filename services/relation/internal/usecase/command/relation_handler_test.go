package command_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/relation/internal/domain/event"
	"github.com/hxf/im-ddd/services/relation/internal/domain/model"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/command"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/port/outbound"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/query"
)

type memReqRepo struct {
	byID map[uint64]*model.FriendRequest
}

func (m *memReqRepo) Create(_ context.Context, req *model.FriendRequest) error {
	m.byID[req.ID] = model.ReconstructFriendRequest(
		req.ID, req.FromUID, req.ToUID, req.Status, req.Message, req.CreatedAt, req.UpdatedAt,
	)
	return nil
}

func (m *memReqRepo) FindByIDForUpdate(_ context.Context, id uint64) (*model.FriendRequest, error) {
	req, ok := m.byID[id]
	if !ok {
		return nil, model.ErrRequestNotFound
	}
	return model.ReconstructFriendRequest(
		req.ID, req.FromUID, req.ToUID, req.Status, req.Message, req.CreatedAt, req.UpdatedAt,
	), nil
}

func (m *memReqRepo) HasPendingRequest(_ context.Context, fromUID, toUID uint64) (bool, error) {
	for _, r := range m.byID {
		if r.FromUID == fromUID && r.ToUID == toUID && r.Status == model.FriendRequestStatusPending {
			return true, nil
		}
	}
	return false, nil
}

func (m *memReqRepo) UpdateStatus(_ context.Context, req *model.FriendRequest) error {
	m.byID[req.ID] = model.ReconstructFriendRequest(
		req.ID, req.FromUID, req.ToUID, req.Status, req.Message, req.CreatedAt, req.UpdatedAt,
	)
	return nil
}

type pair struct{ a, b uint64 }

type memContactRepo struct {
	rels map[pair]*model.ContactRelation
}

func (m *memContactRepo) Find(_ context.Context, ownerID, peerID uint64) (*model.ContactRelation, error) {
	r, ok := m.rels[pair{ownerID, peerID}]
	if !ok {
		return nil, model.ErrRelationNotFound
	}
	return model.ReconstructContactRelation(
		r.OwnerID, r.PeerID, r.IsFriend, r.IsBlocked, r.Remark, r.CreatedAt, r.UpdatedAt,
	), nil
}

func (m *memContactRepo) Upsert(_ context.Context, rel *model.ContactRelation) error {
	m.rels[pair{rel.OwnerID, rel.PeerID}] = model.ReconstructContactRelation(
		rel.OwnerID, rel.PeerID, rel.IsFriend, rel.IsBlocked, rel.Remark, rel.CreatedAt, rel.UpdatedAt,
	)
	return nil
}

func (m *memContactRepo) ListIncomingFriendRequests(_ context.Context, _ uint64) ([]*outbound.FriendRequestRecord, error) {
	return nil, nil
}

func (m *memContactRepo) ListContacts(_ context.Context, ownerID uint64) ([]*outbound.FriendRecord, error) {
	var out []*outbound.FriendRecord
	for k, v := range m.rels {
		if k.a == ownerID && (v.IsFriend || v.IsBlocked) {
			out = append(out, &outbound.FriendRecord{
				PeerID:    v.PeerID,
				Remark:    v.Remark,
				IsBlocked: v.IsBlocked,
				UpdatedAt: v.UpdatedAt,
			})
		}
	}
	return out, nil
}

type fakeOutbox struct {
	events []ddd.DomainEvent
}

func (f *fakeOutbox) SaveEvents(_ context.Context, evs []ddd.DomainEvent) error {
	f.events = append(f.events, evs...)
	return nil
}

type fakeNotifier struct{ count int }

func (f *fakeNotifier) Notify() { f.count++ }

type seqIDGen struct{ n atomic.Uint64 }

func (g *seqIDGen) NextID() (uint64, error) { return g.n.Add(1), nil }

func TestRelationCommandAndQueryFlow(t *testing.T) {
	ctx := context.Background()
	clk := ddd.NewFixedClock(time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC))
	reqRepo := &memReqRepo{byID: make(map[uint64]*model.FriendRequest)}
	contactRepo := &memContactRepo{rels: make(map[pair]*model.ContactRelation)}
	ob := &fakeOutbox{}
	notifier := &fakeNotifier{}
	idGen := &seqIDGen{}

	cmd := command.NewHandler(reqRepo, contactRepo, ob, notifier, idGen, nil, clk)
	qryStrict := query.NewHandler(contactRepo, contactRepo, true)
	qryDefault := query.NewHandler(contactRepo, contactRepo, false)

	// Send friend request 10 -> 20.
	dto, err := cmd.SendFriendRequest(ctx, inbound.SendFriendRequestCommand{
		FromUserID: 10,
		ToUserID:   20,
		Message:    "let's chat",
	})
	if err != nil {
		t.Fatalf("SendFriendRequest: %v", err)
	}
	if dto.Status != "PENDING" {
		t.Fatalf("expected PENDING, got %s", dto.Status)
	}

	// Duplicate PENDING rejected.
	if _, err := cmd.SendFriendRequest(ctx, inbound.SendFriendRequestCommand{
		FromUserID: 10,
		ToUserID:   20,
		Message:    "again",
	}); !errors.Is(err, model.ErrDuplicateFriendRequest) {
		t.Fatalf("expected ErrDuplicateFriendRequest, got %v", err)
	}

	// Before accept: strict policy denies, default allows.
	if res, err := qryStrict.CheckCanSendSingle(ctx, 10, 20); err != nil || res.Allowed || res.Reason != "not friends" {
		t.Fatalf("expected strict not friends, got %+v, %v", res, err)
	}
	if res, err := qryDefault.CheckCanSendSingle(ctx, 10, 20); err != nil || !res.Allowed {
		t.Fatalf("expected default allowed, got %+v, %v", res, err)
	}

	// Accept creates bidirectional friendship.
	decided, err := cmd.DecideFriendRequest(ctx, inbound.DecideFriendRequestCommand{
		OperatorID: 20,
		RequestID:  dto.RequestID,
		Accept:     true,
	})
	if err != nil {
		t.Fatalf("DecideFriendRequest: %v", err)
	}
	if decided.Status != "ACCEPTED" {
		t.Fatalf("expected ACCEPTED, got %s", decided.Status)
	}
	if res, err := qryStrict.CheckCanSendSingle(ctx, 10, 20); err != nil || !res.Allowed {
		t.Fatalf("expected strict allowed after accept, got %+v, %v", res, err)
	}
	if res, err := qryStrict.CheckCanSendSingle(ctx, 20, 10); err != nil || !res.Allowed {
		t.Fatalf("expected reverse strict allowed after accept, got %+v, %v", res, err)
	}

	// Block 10 by 20 denies sending 10 -> 20 even in default mode.
	if err := cmd.BlockUser(ctx, inbound.BlockUserCommand{UserID: 20, PeerID: 10}); err != nil {
		t.Fatalf("BlockUser: %v", err)
	}
	if res, err := qryDefault.CheckCanSendSingle(ctx, 10, 20); err != nil || res.Allowed || res.Reason != "blocked by recipient" {
		t.Fatalf("expected blocked by recipient, got %+v, %v", res, err)
	}

	// Unblock restores permission.
	if err := cmd.UnblockUser(ctx, inbound.UnblockUserCommand{UserID: 20, PeerID: 10}); err != nil {
		t.Fatalf("UnblockUser: %v", err)
	}
	if res, err := qryDefault.CheckCanSendSingle(ctx, 10, 20); err != nil || !res.Allowed {
		t.Fatalf("expected allowed after unblock, got %+v, %v", res, err)
	}

	// Remove friend clears both directions.
	if err := cmd.RemoveFriend(ctx, inbound.RemoveFriendCommand{UserID: 10, PeerID: 20}); err != nil {
		t.Fatalf("RemoveFriend: %v", err)
	}
	if res, err := qryStrict.CheckCanSendSingle(ctx, 10, 20); err != nil || res.Allowed {
		t.Fatalf("expected denied after remove, got %+v, %v", res, err)
	}
	if res, err := qryStrict.CheckCanSendSingle(ctx, 20, 10); err != nil || res.Allowed {
		t.Fatalf("expected reverse denied after remove, got %+v, %v", res, err)
	}

	// Verify all 5 outbox events emitted and relay notified 5 times.
	if len(ob.events) != 5 || notifier.count != 5 {
		t.Fatalf("expected 5 outbox events & 5 notifications, got events=%d notify=%d", len(ob.events), notifier.count)
	}
	wantActions := []string{
		event.ActionFriendRequest,
		event.ActionFriendAccepted,
		event.ActionBlocked,
		event.ActionUnblocked,
		event.ActionFriendRemoved,
	}
	for i, w := range wantActions {
		got := ob.events[i].(event.RelationChangedDomainEvent).Action
		if got != w {
			t.Fatalf("event[%d]: want %s, got %s", i, w, got)
		}
	}
}
