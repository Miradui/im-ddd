package outbound

import (
	"context"

	"github.com/hxf/im-ddd/services/search/internal/domain/model"
)

// SearchStoreRequest carries the already permission-scoped search parameters to the index backend.
type SearchStoreRequest struct {
	AllowedConversations map[string]uint64 // conversation_id -> min_visible_seq
	Query                string
	Limit                uint32
	Cursor               string
}

// MessageIndexStore abstracts full-text message indexing and querying (OpenSearch or Memory fallback).
// Delete records a terminal recall, even before the first Index. Later Index calls for that ID are no-ops.
type MessageIndexStore interface {
	Index(ctx context.Context, doc model.IndexedMessage) error
	Delete(ctx context.Context, msgID uint64) error
	Search(ctx context.Context, req SearchStoreRequest) ([]model.SearchHit, string, error)
}

// ConversationAccessACL queries conversation-svc for all conversations a user may access
// together with each conversation's min_visible_seq watermark.
type ConversationAccessACL interface {
	ListAccessibleConversations(ctx context.Context, userID uint64) (map[string]uint64, error)
}
