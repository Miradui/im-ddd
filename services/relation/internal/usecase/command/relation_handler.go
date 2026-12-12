package command

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/relation/internal/domain/model"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/port/outbound"
)

// Handler implements inbound.RelationCommandUseCase.
type Handler struct {
	requests outbound.FriendRequestRepository
	contacts outbound.ContactRelationRepository
	outbox   outbound.OutboxWriter
	notifier outbound.OutboxNotifier
	idGen    outbound.IDGenerator
	tx       outbound.TxManager
	clock    ddd.Clock
}

var _ inbound.RelationCommandUseCase = (*Handler)(nil)

// NewHandler constructs a Relation command handler.
func NewHandler(
	requests outbound.FriendRequestRepository,
	contacts outbound.ContactRelationRepository,
	outbox outbound.OutboxWriter,
	notifier outbound.OutboxNotifier,
	idGen outbound.IDGenerator,
	tx outbound.TxManager,
	clock ddd.Clock,
) *Handler {
	if clock == nil {
		clock = ddd.SystemClock{}
	}
	return &Handler{
		requests: requests,
		contacts: contacts,
		outbox:   outbox,
		notifier: notifier,
		idGen:    idGen,
		tx:       tx,
		clock:    clock,
	}
}

func (h *Handler) SendFriendRequest(ctx context.Context, cmd inbound.SendFriendRequestCommand) (*inbound.FriendRequestDTO, error) {
	if cmd.FromUserID == 0 || cmd.ToUserID == 0 {
		return nil, model.ErrInvalidUserID
	}
	if cmd.FromUserID == cmd.ToUserID {
		return nil, model.ErrCannotAddSelf
	}

	reqID, err := h.idGen.NextID()
	if err != nil {
		return nil, fmt.Errorf("relation/send_friend_request: next id: %w", err)
	}

	now := h.clock.Now()
	req, err := model.NewFriendRequest(uuid.NewString(), reqID, cmd.FromUserID, cmd.ToUserID, cmd.Message, now)
	if err != nil {
		return nil, err
	}

	var wroteEvents bool
	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		// Reject if already friends.
		existingRel, err := h.contacts.Find(txCtx, cmd.FromUserID, cmd.ToUserID)
		if err != nil && !errors.Is(err, model.ErrRelationNotFound) {
			return fmt.Errorf("relation/send_friend_request: check friend: %w", err)
		}
		if existingRel != nil && existingRel.IsFriend {
			return model.ErrAlreadyFriends
		}

		// Reject if recipient blocked sender.
		recipientRel, err := h.contacts.Find(txCtx, cmd.ToUserID, cmd.FromUserID)
		if err != nil && !errors.Is(err, model.ErrRelationNotFound) {
			return fmt.Errorf("relation/send_friend_request: check block: %w", err)
		}
		if recipientRel != nil && recipientRel.IsBlocked {
			return model.ErrBlockedByRecipient
		}

		// Prevent duplicate PENDING request.
		hasPending, err := h.requests.HasPendingRequest(txCtx, cmd.FromUserID, cmd.ToUserID)
		if err != nil {
			return fmt.Errorf("relation/send_friend_request: check duplicate: %w", err)
		}
		if hasPending {
			return model.ErrDuplicateFriendRequest
		}

		if err := h.requests.Create(txCtx, req); err != nil {
			return fmt.Errorf("relation/send_friend_request: create: %w", err)
		}

		events := req.PullEvents()
		if len(events) > 0 && h.outbox != nil {
			if err := h.outbox.SaveEvents(txCtx, events); err != nil {
				return fmt.Errorf("relation/send_friend_request: save outbox: %w", err)
			}
			wroteEvents = true
		}
		return nil
	}); err != nil {
		return nil, err
	}

	if wroteEvents && h.notifier != nil {
		h.notifier.Notify()
	}
	return toFriendRequestDTO(req), nil
}

func (h *Handler) DecideFriendRequest(ctx context.Context, cmd inbound.DecideFriendRequestCommand) (*inbound.FriendRequestDTO, error) {
	if cmd.OperatorID == 0 {
		return nil, model.ErrInvalidUserID
	}
	if cmd.RequestID == 0 {
		return nil, model.ErrInvalidRequestID
	}

	now := h.clock.Now()
	var (
		decided     *model.FriendRequest
		wroteEvents bool
	)

	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		req, err := h.requests.FindByIDForUpdate(txCtx, cmd.RequestID)
		if err != nil {
			return err
		}

		if err := req.Decide(uuid.NewString(), cmd.OperatorID, cmd.Accept, now); err != nil {
			return err
		}

		if err := h.requests.UpdateStatus(txCtx, req); err != nil {
			return fmt.Errorf("relation/decide_friend_request: update status: %w", err)
		}

		if cmd.Accept {
			relA, err := h.loadOrNewContact(txCtx, req.FromUID, req.ToUID, now)
			if err != nil {
				return err
			}
			relA.EstablishFriend(now)
			if err := h.contacts.Upsert(txCtx, relA); err != nil {
				return fmt.Errorf("relation/decide_friend_request: upsert from->to: %w", err)
			}

			relB, err := h.loadOrNewContact(txCtx, req.ToUID, req.FromUID, now)
			if err != nil {
				return err
			}
			relB.EstablishFriend(now)
			if err := h.contacts.Upsert(txCtx, relB); err != nil {
				return fmt.Errorf("relation/decide_friend_request: upsert to->from: %w", err)
			}
		}

		events := req.PullEvents()
		if len(events) > 0 && h.outbox != nil {
			if err := h.outbox.SaveEvents(txCtx, events); err != nil {
				return fmt.Errorf("relation/decide_friend_request: save outbox: %w", err)
			}
			wroteEvents = true
		}

		decided = req
		return nil
	}); err != nil {
		return nil, err
	}

	if wroteEvents && h.notifier != nil {
		h.notifier.Notify()
	}
	return toFriendRequestDTO(decided), nil
}

func (h *Handler) RemoveFriend(ctx context.Context, cmd inbound.RemoveFriendCommand) error {
	if cmd.UserID == 0 || cmd.PeerID == 0 {
		return model.ErrInvalidUserID
	}
	if cmd.UserID == cmd.PeerID {
		return model.ErrCannotAddSelf
	}

	now := h.clock.Now()
	var wroteEvents bool

	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		relA, err := h.loadOrNewContact(txCtx, cmd.UserID, cmd.PeerID, now)
		if err != nil {
			return err
		}
		relA.RemoveFriend(uuid.NewString(), now)
		if err := h.contacts.Upsert(txCtx, relA); err != nil {
			return fmt.Errorf("relation/remove_friend: upsert owner->peer: %w", err)
		}

		relB, err := h.loadOrNewContact(txCtx, cmd.PeerID, cmd.UserID, now)
		if err != nil {
			return err
		}
		relB.RemoveFriend("", now)
		if err := h.contacts.Upsert(txCtx, relB); err != nil {
			return fmt.Errorf("relation/remove_friend: upsert peer->owner: %w", err)
		}

		events := relA.PullEvents()
		if len(events) > 0 && h.outbox != nil {
			if err := h.outbox.SaveEvents(txCtx, events); err != nil {
				return fmt.Errorf("relation/remove_friend: save outbox: %w", err)
			}
			wroteEvents = true
		}
		return nil
	}); err != nil {
		return err
	}

	if wroteEvents && h.notifier != nil {
		h.notifier.Notify()
	}
	return nil
}

func (h *Handler) BlockUser(ctx context.Context, cmd inbound.BlockUserCommand) error {
	if cmd.UserID == 0 || cmd.PeerID == 0 {
		return model.ErrInvalidUserID
	}
	if cmd.UserID == cmd.PeerID {
		return model.ErrCannotAddSelf
	}

	now := h.clock.Now()
	var wroteEvents bool

	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		rel, err := h.loadOrNewContact(txCtx, cmd.UserID, cmd.PeerID, now)
		if err != nil {
			return err
		}
		rel.Block(uuid.NewString(), now)
		if err := h.contacts.Upsert(txCtx, rel); err != nil {
			return fmt.Errorf("relation/block_user: upsert: %w", err)
		}

		events := rel.PullEvents()
		if len(events) > 0 && h.outbox != nil {
			if err := h.outbox.SaveEvents(txCtx, events); err != nil {
				return fmt.Errorf("relation/block_user: save outbox: %w", err)
			}
			wroteEvents = true
		}
		return nil
	}); err != nil {
		return err
	}

	if wroteEvents && h.notifier != nil {
		h.notifier.Notify()
	}
	return nil
}

func (h *Handler) UnblockUser(ctx context.Context, cmd inbound.UnblockUserCommand) error {
	if cmd.UserID == 0 || cmd.PeerID == 0 {
		return model.ErrInvalidUserID
	}
	if cmd.UserID == cmd.PeerID {
		return model.ErrCannotAddSelf
	}

	now := h.clock.Now()
	var wroteEvents bool

	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		rel, err := h.loadOrNewContact(txCtx, cmd.UserID, cmd.PeerID, now)
		if err != nil {
			return err
		}
		rel.Unblock(uuid.NewString(), now)
		if err := h.contacts.Upsert(txCtx, rel); err != nil {
			return fmt.Errorf("relation/unblock_user: upsert: %w", err)
		}

		events := rel.PullEvents()
		if len(events) > 0 && h.outbox != nil {
			if err := h.outbox.SaveEvents(txCtx, events); err != nil {
				return fmt.Errorf("relation/unblock_user: save outbox: %w", err)
			}
			wroteEvents = true
		}
		return nil
	}); err != nil {
		return err
	}

	if wroteEvents && h.notifier != nil {
		h.notifier.Notify()
	}
	return nil
}

func (h *Handler) loadOrNewContact(ctx context.Context, ownerID, peerID uint64, now time.Time) (*model.ContactRelation, error) {
	rel, err := h.contacts.Find(ctx, ownerID, peerID)
	if err == nil && rel != nil {
		return rel, nil
	}
	if err != nil && !errors.Is(err, model.ErrRelationNotFound) {
		return nil, fmt.Errorf("relation: find contact (%d,%d): %w", ownerID, peerID, err)
	}
	return model.NewContactRelation(ownerID, peerID, now)
}

func (h *Handler) withinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if h.tx != nil {
		return h.tx.WithinTx(ctx, fn)
	}
	return fn(ctx)
}

func toFriendRequestDTO(req *model.FriendRequest) *inbound.FriendRequestDTO {
	if req == nil {
		return nil
	}
	return &inbound.FriendRequestDTO{
		RequestID:  req.ID,
		FromUserID: req.FromUID,
		ToUserID:   req.ToUID,
		Message:    req.Message,
		Status:     req.Status.String(),
		CreatedAt:  req.CreatedAt,
	}
}
