package query

import (
	"context"
	"strings"

	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/command"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
)

const (
	defaultSyncLimit = 100
	maxSyncLimit     = 500
)

// Handler implements CQRS read queries for the Conversation bounded context.
type Handler struct {
	store outbound.ConversationQueryStore
}

var _ inbound.ConversationQueryUseCase = (*Handler)(nil)

// NewHandler constructs a Conversation query usecase handler.
func NewHandler(store outbound.ConversationQueryStore) *Handler {
	return &Handler{store: store}
}

// SyncConversations returns conversations for userID ordered by sync_version > since_version.
func (h *Handler) SyncConversations(ctx context.Context, q inbound.SyncConversationsQuery) (*inbound.SyncConversationsResult, error) {
	if q.UserID == 0 {
		return nil, model.ErrInvalidUserID
	}
	limit := int(q.Limit)
	if limit <= 0 {
		limit = defaultSyncLimit
	}
	if limit > maxSyncLimit {
		limit = maxSyncLimit
	}

	items, latestVersion, hasMore, err := h.store.SyncByUser(ctx, q.UserID, q.SinceVersion, limit)
	if err != nil {
		return nil, err
	}

	dtos := make([]*inbound.ConversationDTO, 0, len(items))
	for _, item := range items {
		dtos = append(dtos, command.ToConversationDTO(item))
	}
	if latestVersion < q.SinceVersion {
		latestVersion = q.SinceVersion
	}

	return &inbound.SyncConversationsResult{
		Conversations: dtos,
		LatestVersion: latestVersion,
		HasMore:       hasMore,
	}, nil
}

// GetUserMuteStatus returns mute flags for the specified user IDs in a conversation.
func (h *Handler) GetUserMuteStatus(ctx context.Context, conversationID string, userIDs []uint64) (map[uint64]bool, error) {
	convID := strings.TrimSpace(conversationID)
	if convID == "" {
		return nil, model.ErrInvalidConversationID
	}
	if len(userIDs) == 0 {
		return map[uint64]bool{}, nil
	}

	dedup := make([]uint64, 0, len(userIDs))
	seen := make(map[uint64]struct{}, len(userIDs))
	for _, uid := range userIDs {
		if uid == 0 {
			continue
		}
		if _, ok := seen[uid]; ok {
			continue
		}
		seen[uid] = struct{}{}
		dedup = append(dedup, uid)
	}
	if len(dedup) == 0 {
		return map[uint64]bool{}, nil
	}

	return h.store.GetMuteStatus(ctx, convID, dedup)
}

// ListUserAccessibleConversations returns all conversations a user may search along with their min_visible_seq watermark.
func (h *Handler) ListUserAccessibleConversations(ctx context.Context, userID uint64) ([]*inbound.AccessibleConversationDTO, error) {
	if userID == 0 {
		return nil, model.ErrInvalidUserID
	}
	records, err := h.store.ListAccessible(ctx, userID)
	if err != nil {
		return nil, err
	}
	out := make([]*inbound.AccessibleConversationDTO, 0, len(records))
	for _, rec := range records {
		out = append(out, &inbound.AccessibleConversationDTO{
			ConversationID: rec.ConversationID,
			MinVisibleSeq:  rec.MinVisibleSeq,
		})
	}
	return out, nil
}
