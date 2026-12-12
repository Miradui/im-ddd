package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
)

// ConsumedEventRepository implements transactional consumer deduplication against consumed_events.
type ConsumedEventRepository struct {
	pool *pgxpool.Pool
}

var _ outbound.ConsumedEventStore = (*ConsumedEventRepository)(nil)

// NewConsumedEventRepository constructs a ConsumedEventRepository.
func NewConsumedEventRepository(pool *pgxpool.Pool) *ConsumedEventRepository {
	return &ConsumedEventRepository{pool: pool}
}

// TryMarkConsumed inserts (event_id, consumer_group) using ON CONFLICT DO NOTHING.
// Returns true if this is the first time the event is observed by consumerGroup.
func (r *ConsumedEventRepository) TryMarkConsumed(ctx context.Context, eventID string, consumerGroup string) (bool, error) {
	const query = `
		INSERT INTO consumed_events (event_id, consumer_group)
		VALUES ($1, $2)
		ON CONFLICT (event_id, consumer_group) DO NOTHING
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	tag, err := exec.Exec(ctx, query, eventID, consumerGroup)
	if err != nil {
		return false, fmt.Errorf("conversation/postgres: mark consumed event_id=%s group=%s: %w", eventID, consumerGroup, err)
	}
	return tag.RowsAffected() > 0, nil
}
