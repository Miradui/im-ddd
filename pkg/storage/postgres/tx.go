package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type txCtxKey struct{}

// Executor abstracts the common query execution methods shared by *pgxpool.Pool and pgx.Tx.
type Executor interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

// WithTx attaches a pgx.Tx to ctx for downstream repository adapters.
func WithTx(ctx context.Context, tx pgx.Tx) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if tx == nil {
		return ctx
	}
	return context.WithValue(ctx, txCtxKey{}, tx)
}

// TxFromContext retrieves a pgx.Tx stored in ctx, if present.
func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	if ctx == nil {
		return nil, false
	}
	tx, ok := ctx.Value(txCtxKey{}).(pgx.Tx)
	return tx, ok && tx != nil
}

// ExecutorFromContext returns the active pgx.Tx from ctx when inside a transaction,
// or falls back to the provided *pgxpool.Pool otherwise.
func ExecutorFromContext(ctx context.Context, pool *pgxpool.Pool) Executor {
	if tx, ok := TxFromContext(ctx); ok {
		return tx
	}
	return pool
}

// TxManager coordinates PostgreSQL transactions via context propagation so use cases
// can define transaction boundaries without coupling domain or port interfaces to pgx.
type TxManager struct {
	pool *pgxpool.Pool
}

// NewTxManager creates a TxManager backed by pool.
func NewTxManager(pool *pgxpool.Pool) *TxManager {
	return &TxManager{pool: pool}
}

// WithinTx executes fn within a PostgreSQL transaction using default transaction options.
// Nested calls automatically create a pgx savepoint on the parent transaction.
func (m *TxManager) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	return m.WithinTxOptions(ctx, pgx.TxOptions{}, fn)
}

// WithinTxOptions executes fn within a PostgreSQL transaction configured by opts.
// Nested calls automatically create a pgx savepoint on the parent transaction.
func (m *TxManager) WithinTxOptions(ctx context.Context, opts pgx.TxOptions, fn func(ctx context.Context) error) (err error) {
	if m == nil || m.pool == nil {
		return errors.New("postgres: tx manager has nil pool")
	}
	if fn == nil {
		return nil
	}

	var tx pgx.Tx
	if parentTx, ok := TxFromContext(ctx); ok {
		tx, err = parentTx.Begin(ctx)
		if err != nil {
			return fmt.Errorf("postgres: begin nested savepoint: %w", err)
		}
	} else {
		tx, err = m.pool.BeginTx(ctx, opts)
		if err != nil {
			return fmt.Errorf("postgres: begin tx: %w", err)
		}
	}

	defer func() {
		if r := recover(); r != nil {
			_ = tx.Rollback(context.Background())
			panic(r)
		}
	}()

	txCtx := WithTx(ctx, tx)
	if err = fn(txCtx); err != nil {
		rbErr := tx.Rollback(context.Background())
		if rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			return fmt.Errorf("%w (rollback failed: %v)", err, rbErr)
		}
		return err
	}

	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("postgres: commit tx: %w", err)
	}
	return nil
}
