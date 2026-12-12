package inbound

import (
	"context"

	"github.com/hxf/im-ddd/services/search/internal/domain/model"
)

// SearchCommandUseCase handles write-side projection mutations triggered by Kafka domain events.
type SearchCommandUseCase interface {
	IndexMessage(ctx context.Context, doc model.IndexedMessage) error
	DeleteMessage(ctx context.Context, msgID uint64) error
}

// SearchQueryUseCase handles read-side permission-filtered full-text message search.
type SearchQueryUseCase interface {
	SearchMessages(ctx context.Context, req model.SearchQuery) (*model.SearchResult, error)
}
