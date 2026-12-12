package query

import (
	"context"
	"errors"
	"fmt"

	"github.com/hxf/im-ddd/services/relation/internal/domain/model"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/port/outbound"
)

// Handler implements inbound.RelationQueryUseCase.
type Handler struct {
	queries       outbound.RelationQueryStore
	contacts      outbound.ContactRelationRepository
	requireFriend bool
}

var _ inbound.RelationQueryUseCase = (*Handler)(nil)

// NewHandler constructs a Relation query handler.
func NewHandler(
	queries outbound.RelationQueryStore,
	contacts outbound.ContactRelationRepository,
	requireFriend bool,
) *Handler {
	return &Handler{
		queries:       queries,
		contacts:      contacts,
		requireFriend: requireFriend,
	}
}

func (h *Handler) ListFriendRequests(ctx context.Context, userID uint64) ([]*inbound.FriendRequestDTO, error) {
	if userID == 0 {
		return nil, model.ErrInvalidUserID
	}
	records, err := h.queries.ListIncomingFriendRequests(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("relation/list_friend_requests: %w", err)
	}
	out := make([]*inbound.FriendRequestDTO, 0, len(records))
	for _, rec := range records {
		out = append(out, &inbound.FriendRequestDTO{
			RequestID:  rec.RequestID,
			FromUserID: rec.FromUserID,
			ToUserID:   rec.ToUserID,
			Message:    rec.Message,
			Status:     rec.Status.String(),
			CreatedAt:  rec.CreatedAt,
		})
	}
	return out, nil
}

func (h *Handler) ListFriends(ctx context.Context, userID uint64) ([]*inbound.FriendItemDTO, error) {
	if userID == 0 {
		return nil, model.ErrInvalidUserID
	}
	records, err := h.queries.ListContacts(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("relation/list_friends: %w", err)
	}
	out := make([]*inbound.FriendItemDTO, 0, len(records))
	for _, rec := range records {
		out = append(out, &inbound.FriendItemDTO{
			UserID:    rec.PeerID,
			Remark:    rec.Remark,
			IsBlocked: rec.IsBlocked,
			UpdatedAt: rec.UpdatedAt,
		})
	}
	return out, nil
}

func (h *Handler) CheckCanSendSingle(ctx context.Context, senderID, recipientID uint64) (*inbound.CheckCanSendResult, error) {
	if senderID == 0 || recipientID == 0 {
		return nil, model.ErrInvalidUserID
	}
	rel, err := h.contacts.Find(ctx, recipientID, senderID)
	if err != nil {
		if errors.Is(err, model.ErrRelationNotFound) {
			rel = nil
		} else {
			return nil, fmt.Errorf("relation/check_can_send_single: %w", err)
		}
	}
	allowed, reason := model.CheckCanSendSinglePolicy(rel, h.requireFriend)
	return &inbound.CheckCanSendResult{
		Allowed: allowed,
		Reason:  reason,
	}, nil
}
