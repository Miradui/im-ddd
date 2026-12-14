package postgres

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
)

type failedRecallLock struct {
	pgx.Tx
	calls int
	query string
	args  []any
}

func (tx *failedRecallLock) Exec(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	tx.calls++
	tx.query, tx.args = query, args
	return pgconn.CommandTag{}, context.Canceled
}

func TestRecallLockFailureStopsBothEvents(t *testing.T) {
	repo := NewConversationRepository(nil)
	var lockSQL string
	for _, operation := range []func(context.Context, string, uint64) (bool, error){
		repo.IsMessageRecalledForUpdate, repo.TryMarkMessageRecalled,
	} {
		if _, err := operation(t.Context(), "grp:2", math.MaxUint64); err == nil {
			t.Fatal("missing transaction must fail before accessing the pool")
		}
		tx := &failedRecallLock{}
		ok, err := operation(pgstorage.WithTx(t.Context(), tx), "grp:2", math.MaxUint64)
		if ok || !errors.Is(err, context.Canceled) || tx.calls != 1 {
			t.Fatalf("lock failure: ok=%v err=%v calls=%d", ok, err, tx.calls)
		}
		if !strings.Contains(tx.query, "pg_advisory_xact_lock") || strings.Contains(tx.query, "message_recalls") ||
			(lockSQL != "" && tx.query != lockSQL) || len(tx.args) != 2 || tx.args[0] != "grp:2" {
			t.Fatalf("expected a separate, shared transaction lock: %q args=%v", tx.query, tx.args)
		}
		lockSQL = tx.query
		codec := pgtype.NewMap()
		encoded, err := codec.Encode(pgtype.Int8OID, pgtype.BinaryFormatCode, tx.args[1], nil)
		if err != nil {
			t.Fatal(err)
		}
		var id int64
		if err := codec.Scan(pgtype.Int8OID, pgtype.BinaryFormatCode, encoded, &id); err != nil || uint64(id) != math.MaxUint64 {
			t.Fatalf("BIGINT message ID round trip: id=%d err=%v", id, err)
		}
	}
}
