package query

import (
	"context"
	"fmt"
	"strings"

	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

// Handler implements SearchQueryUseCase with strict conversation access and min_visible_seq enforcement.
type Handler struct {
	store outbound.MessageIndexStore
	acl   outbound.ConversationAccessACL
}

var _ inbound.SearchQueryUseCase = (*Handler)(nil)

// NewHandler constructs a search query handler.
func NewHandler(store outbound.MessageIndexStore, acl outbound.ConversationAccessACL) *Handler {
	return &Handler{
		store: store,
		acl:   acl,
	}
}

// SearchMessages enforces the zero-unauthorized-access invariant:
// 1) Resolve user's accessible conversations and min_visible_seq via ConversationAccessACL.
// 2) If a specific conversation_id is requested and not accessible, return an empty list immediately.
// 3) Query index store with explicit per-conversation seq > min_visible_seq filters.
// 4) Apply defense-in-depth post-filtering before returning hits.
func (h *Handler) SearchMessages(ctx context.Context, req model.SearchQuery) (*model.SearchResult, error) {
	if req.UserID == 0 {
		return nil, model.ErrInvalidUserID
	}

	q := strings.TrimSpace(req.Query)
	if q == "" {
		return &model.SearchResult{Hits: []model.SearchHit{}}, nil
	}

	accessible, err := h.acl.ListAccessibleConversations(ctx, req.UserID)
	if err != nil {
		return nil, fmt.Errorf("search/query: list accessible conversations for user %d: %w", req.UserID, err)
	}
	if len(accessible) == 0 {
		return &model.SearchResult{Hits: []model.SearchHit{}}, nil
	}

	convID := strings.TrimSpace(req.ConversationID)
	var allowed map[string]uint64
	if convID != "" {
		minVisibleSeq, ok := accessible[convID]
		if !ok {
			// Requested conversation is not accessible by this user -> zero-leakage empty response.
			return &model.SearchResult{Hits: []model.SearchHit{}}, nil
		}
		allowed = map[string]uint64{convID: minVisibleSeq}
	} else {
		allowed = accessible
	}

	hits, nextCursor, err := h.store.Search(ctx, outbound.SearchStoreRequest{
		AllowedConversations: allowed,
		Query:                q,
		Limit:                model.NormalizeLimit(req.Limit),
		Cursor:               strings.TrimSpace(req.Cursor),
	})
	if err != nil {
		return nil, err
	}

	// Defense-in-depth invariant check.
	filtered := make([]model.SearchHit, 0, len(hits))
	for _, hit := range hits {
		if model.CanSee(allowed, hit.Message.ConversationID, hit.Message.Seq) {
			filtered = append(filtered, hit)
		}
	}

	return &model.SearchResult{
		Hits:       filtered,
		NextCursor: nextCursor,
	}, nil
}
