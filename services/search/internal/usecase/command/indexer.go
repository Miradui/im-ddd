package command

import (
	"context"
	"fmt"

	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

// Indexer implements SearchCommandUseCase for updating the CQRS search read model.
type Indexer struct {
	store outbound.MessageIndexStore
}

var _ inbound.SearchCommandUseCase = (*Indexer)(nil)

// NewIndexer constructs a search command indexer.
func NewIndexer(store outbound.MessageIndexStore) *Indexer {
	return &Indexer{store: store}
}

// IndexMessage indexes a message document if it contains searchable text or filename.
func (i *Indexer) IndexMessage(ctx context.Context, doc model.IndexedMessage) error {
	if !doc.IsIndexable() {
		return nil
	}
	if err := i.store.Index(ctx, doc); err != nil {
		return fmt.Errorf("search/command: index msg %d: %w", doc.MsgID, err)
	}
	return nil
}

// DeleteMessage records a recall even if the accepted event has not arrived yet.
func (i *Indexer) DeleteMessage(ctx context.Context, msgID uint64) error {
	if msgID == 0 {
		return nil
	}
	if err := i.store.Delete(ctx, msgID); err != nil {
		return fmt.Errorf("search/command: delete msg %d: %w", msgID, err)
	}
	return nil
}
