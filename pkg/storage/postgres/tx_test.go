package postgres_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hxf/im-ddd/pkg/storage/postgres"
)

type stubTx struct {
	pgx.Tx
}

func (stubTx) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func TestTxContextPropagation(t *testing.T) {
	ctx := context.Background()
	if tx, ok := postgres.TxFromContext(ctx); ok || tx != nil {
		t.Fatalf("expected no tx in empty context, got %v %v", tx, ok)
	}

	var fallbackPool *pgxpool.Pool
	if exec := postgres.ExecutorFromContext(ctx, fallbackPool); exec != fallbackPool {
		t.Fatalf("expected fallback pool when no tx in context")
	}

	fakeTx := &stubTx{}
	txCtx := postgres.WithTx(ctx, fakeTx)

	gotTx, ok := postgres.TxFromContext(txCtx)
	if !ok || gotTx != fakeTx {
		t.Fatalf("expected fakeTx from context, got %v (%v)", gotTx, ok)
	}

	exec := postgres.ExecutorFromContext(txCtx, fallbackPool)
	if exec != fakeTx {
		t.Fatalf("expected ExecutorFromContext to return active tx")
	}
}
