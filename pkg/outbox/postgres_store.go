package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hxf/im-ddd/pkg/storage/postgres"
)

const (
	// Aligns with PostgreSQL outbox_events schema: 0=PENDING, 1=SENT, 2=FAILED.
	pgStatusPending int16 = 0
	pgStatusSent    int16 = 1
	pgStatusFailed  int16 = 2
)

// PostgresStore implements Store and TransactionalStore against PostgreSQL outbox_events.
type PostgresStore struct {
	pool      *pgxpool.Pool
	txManager *postgres.TxManager
	tableName string
}

// NewPostgresStore constructs a PostgresStore targeting tableName (defaults to "outbox_events").
func NewPostgresStore(pool *pgxpool.Pool, tableName ...string) *PostgresStore {
	tbl := "outbox_events"
	if len(tableName) > 0 && tableName[0] != "" {
		tbl = tableName[0]
	}
	return &PostgresStore{
		pool:      pool,
		txManager: postgres.NewTxManager(pool),
		tableName: tbl,
	}
}

// Insert writes an outbox record using the active pgx.Tx in ctx (when called inside TxManager.WithinTx)
// or falls back to the pool.
func (s *PostgresStore) Insert(ctx context.Context, rec Record) error {
	if s == nil || s.pool == nil {
		return errors.New("outbox/postgres: nil pool")
	}
	createdAt := rec.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}

	query := fmt.Sprintf(`
		INSERT INTO %s (event_id, topic, partition_key, event_type, payload, status, retry_count, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, s.tableName)

	exec := postgres.ExecutorFromContext(ctx, s.pool)
	_, err := exec.Exec(ctx, query,
		rec.EventID,
		rec.Topic,
		rec.PartitionKey,
		rec.EventType,
		rec.Payload,
		pgStatusPending,
		rec.RetryCount,
		createdAt,
	)
	if err != nil {
		return fmt.Errorf("outbox/postgres: insert event_id=%s: %w", rec.EventID, err)
	}
	return nil
}

// WithinBatch executes fn inside a PostgreSQL transaction so ClaimPending's FOR UPDATE SKIP LOCKED
// holds row locks across concurrent RelayWorker instances until MarkSent/MarkFailed commits.
func (s *PostgresStore) WithinBatch(ctx context.Context, fn func(ctx context.Context) error) error {
	if s == nil || s.txManager == nil {
		return errors.New("outbox/postgres: nil tx manager")
	}
	return s.txManager.WithinTx(ctx, fn)
}

// ClaimPending selects up to limit pending records ordered by id using FOR UPDATE SKIP LOCKED.
func (s *PostgresStore) ClaimPending(ctx context.Context, limit int) ([]Record, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("outbox/postgres: nil pool")
	}
	if limit <= 0 {
		limit = 100
	}

	query := fmt.Sprintf(`
		SELECT event_id::text, topic, partition_key, event_type, payload, retry_count, created_at
		FROM %s
		WHERE status = $1
		ORDER BY id ASC
		LIMIT $2
		FOR UPDATE SKIP LOCKED
	`, s.tableName)

	exec := postgres.ExecutorFromContext(ctx, s.pool)
	rows, err := exec.Query(ctx, query, pgStatusPending, limit)
	if err != nil {
		return nil, fmt.Errorf("outbox/postgres: claim pending: %w", err)
	}
	defer rows.Close()

	records := make([]Record, 0, limit)
	for rows.Next() {
		var rec Record
		if err := rows.Scan(
			&rec.EventID,
			&rec.Topic,
			&rec.PartitionKey,
			&rec.EventType,
			&rec.Payload,
			&rec.RetryCount,
			&rec.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("outbox/postgres: scan claimed row: %w", err)
		}
		rec.Status = StatusPending
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox/postgres: iterate claimed rows: %w", err)
	}
	return records, nil
}

// MarkSent transitions the record to SENT and records sent_at.
func (s *PostgresStore) MarkSent(ctx context.Context, eventID string, sentAt time.Time) error {
	if s == nil || s.pool == nil {
		return errors.New("outbox/postgres: nil pool")
	}
	if sentAt.IsZero() {
		sentAt = time.Now().UTC()
	}

	query := fmt.Sprintf(`
		UPDATE %s
		SET status = $1, sent_at = $2
		WHERE event_id = $3
	`, s.tableName)

	exec := postgres.ExecutorFromContext(ctx, s.pool)
	if _, err := exec.Exec(ctx, query, pgStatusSent, sentAt, eventID); err != nil {
		return fmt.Errorf("outbox/postgres: mark sent event_id=%s: %w", eventID, err)
	}
	return nil
}

// MarkFailed increments retry_count and either keeps status PENDING (when retryable) or transitions to FAILED.
func (s *PostgresStore) MarkFailed(ctx context.Context, eventID string, retryable bool) error {
	if s == nil || s.pool == nil {
		return errors.New("outbox/postgres: nil pool")
	}

	nextStatus := pgStatusFailed
	if retryable {
		nextStatus = pgStatusPending
	}

	query := fmt.Sprintf(`
		UPDATE %s
		SET status = $1, retry_count = retry_count + 1
		WHERE event_id = $2
	`, s.tableName)

	exec := postgres.ExecutorFromContext(ctx, s.pool)
	if _, err := exec.Exec(ctx, query, nextStatus, eventID); err != nil {
		return fmt.Errorf("outbox/postgres: mark failed event_id=%s: %w", eventID, err)
	}
	return nil
}
