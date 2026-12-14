//go:build integration

package postgres_test

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hxf/im-ddd/pkg/ddd"
	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	"github.com/hxf/im-ddd/services/conversation/internal/adapter/outbound/postgres"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/service"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/command"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
)

type recallMembers struct{}

func (recallMembers) CurrentGroupSnapshot(context.Context, uint64) ([]uint64, model.FanoutMode, error) {
	return []uint64{1, 2}, model.FanoutModeWrite, nil
}

func (recallMembers) ListGroupMemberIDs(context.Context, uint64) ([]uint64, model.FanoutMode, error) {
	return []uint64{1, 2}, model.FanoutModeWrite, nil
}

func recallDSN(t *testing.T) string {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("M5_POSTGRES_DSN"))
	if dsn == "" {
		t.Skip("set M5_POSTGRES_DSN to run conversation recall integration tests")
	}
	return dsn
}

func recallPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{"m55_recall_" + rand.Text()}.Sanitize()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 4
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop test schema %s: %v", schema, err)
		}
	})
	const migrations = "../../../../../../deployments/migrations/postgres/im_conversation"
	for _, file := range []string{"001_init.sql", "002_message_recalls.sql", "002_message_recalls.sql", "003_group_fanout.sql", "003_group_fanout.sql"} {
		sql, err := os.ReadFile(filepath.Join(migrations, file))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("apply %s: %v", file, err)
		}
	}
	return pool
}

// Keep the first handler's savepoint uncommitted until PostgreSQL confirms that
// the second handler is blocked by this transaction on the expected lock.
func overlapRecallEvents(t *testing.T, ctx context.Context, pool *pgxpool.Pool, lockType string, first, second func(context.Context) error) {
	t.Helper()
	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback(context.Background())
	if err := first(pgstorage.WithTx(ctx, holder)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- second(ctx) }()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			t.Fatalf("second handler returned before first commit: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
			var waiting bool
			err := holder.QueryRow(ctx, `SELECT EXISTS (
				SELECT 1 FROM pg_locks WHERE locktype = $1 AND NOT granted
				AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
			)`, lockType).Scan(&waiting)
			if err != nil {
				t.Fatal(err)
			}
			if !waiting {
				continue
			}
			if err := holder.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			return
		}
	}
}

func TestRecallConcurrentProjection(t *testing.T) {
	dsn := recallDSN(t)
	for _, tc := range []struct {
		name, convID string
		convType     model.ConversationType
		mode         model.FanoutMode
	}{
		{"single", "c2c:1_2", model.ConversationTypeSingle, model.FanoutModeWrite},
		{"write", "grp:2", model.ConversationTypeGroup, model.FanoutModeWrite},
		{"read", "grp:2", model.ConversationTypeGroup, model.FanoutModeRead},
	} {
		for _, order := range []string{"recall_first", "accepted_first"} {
			t.Run(tc.name+"/"+order, func(t *testing.T) {
				pool := recallPool(t, dsn)
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				repo := postgres.NewConversationRepository(pool)
				h := command.NewHandler(repo, postgres.NewConsumedEventRepository(pool), nil, nil, nil, recallMembers{}, pgstorage.NewTxManager(pool), nil, nil, nil)
				if tc.mode == model.FanoutModeRead {
					if err := repo.InitGroupMemberConversations(ctx, []uint64{1, 2}, tc.convID, 2, tc.mode, 1, time.Now()); err != nil {
						t.Fatal(err)
					}
				}
				msg := inbound.HandleMessageAcceptedCommand{
					ConversationID: tc.convID, ConvType: tc.convType, FanoutMode: tc.mode,
					SenderID: 1, TargetID: 2, MsgID: math.MaxUint64, Seq: 1, Preview: "original",
					EventID: uuid.NewString(), ConsumerGroup: "cg-conversation-updater",
				}
				recall := inbound.HandleMessageRecalledCommand{ConversationID: tc.convID, MsgID: msg.MsgID, EventID: uuid.NewString()}
				accept := func(ctx context.Context) error { return h.HandleMessageAccepted(ctx, msg) }
				revoke := func(ctx context.Context) error { return h.HandleMessageRecalled(ctx, recall) }
				if order == "recall_first" {
					overlapRecallEvents(t, ctx, pool, "advisory", revoke, accept)
				} else {
					overlapRecallEvents(t, ctx, pool, "advisory", accept, revoke)
				}

				syncOne := func(uid uint64, since uint64) *model.UserConversation {
					t.Helper()
					rows, _, _, err := repo.SyncByUser(ctx, uid, since, 10)
					if err != nil || len(rows) != 1 {
						t.Fatalf("sync user %d since %d: rows=%d err=%v", uid, since, len(rows), err)
					}
					return rows[0]
				}
				for _, want := range []struct {
					uid, read uint64
					unread    uint32
				}{{1, 1, 0}, {2, 0, 1}} {
					row := syncOne(want.uid, 0)
					if row.LastMsgID != msg.MsgID || row.LastMsgPreview != command.RecalledMessagePreview || row.MaxSeq != 1 ||
						row.ReadSeq != want.read || row.UnreadCount != want.unread || row.FanoutMode != tc.mode {
						t.Fatalf("concurrent projection: %+v", row)
					}
				}
				if tc.convType == model.ConversationTypeGroup {
					var preview string
					if err := pool.QueryRow(ctx, `SELECT last_msg_preview FROM group_timeline_meta WHERE conversation_id=$1`, tc.convID).Scan(&preview); err != nil || preview != command.RecalledMessagePreview {
						t.Fatalf("shared preview=%q err=%v", preview, err)
					}
				}
				if floor, err := h.ClearHistory(ctx, inbound.ClearHistoryCommand{UserID: 2, ConversationID: tc.convID}); err != nil || floor != 1 {
					t.Fatalf("clear: floor=%d err=%v", floor, err)
				}
				cleared := syncOne(2, 0)
				for range 2 {
					if err := accept(ctx); err != nil {
						t.Fatal(err)
					}
					if err := revoke(ctx); err != nil {
						t.Fatal(err)
					}
					msg.EventID, recall.EventID = uuid.NewString(), uuid.NewString()
				}
				if got := syncOne(2, 0); got.MinVisibleSeq != 1 || got.SyncVersion != cleared.SyncVersion || got.LastMsgPreview != cleared.LastMsgPreview {
					t.Fatalf("replay changed cleared conversation: %+v", got)
				}
				newer := msg
				newer.EventID, newer.MsgID, newer.Seq, newer.Preview = uuid.NewString(), 2, 2, "newer"
				if err := h.HandleMessageAccepted(ctx, newer); err != nil {
					t.Fatal(err)
				}
				if err := revoke(ctx); err != nil {
					t.Fatal(err)
				}
				if err := accept(ctx); err != nil {
					t.Fatal(err)
				}
				if got := syncOne(2, cleared.SyncVersion); got.LastMsgID != 2 || got.LastMsgPreview != "newer" || got.MaxSeq != 2 || got.MinVisibleSeq != 1 {
					t.Fatalf("older recall overwrote newer message: %+v", got)
				}
			})
		}
	}
}

func TestRecallLateFirstInsertPreservesNewerMessage(t *testing.T) {
	pool := recallPool(t, recallDSN(t))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	repo := postgres.NewConversationRepository(pool)
	h := command.NewHandler(repo, nil, nil, nil, nil, nil, pgstorage.NewTxManager(pool), nil, nil, nil)
	older := inbound.HandleMessageAcceptedCommand{
		ConversationID: "c2c:1_2", ConvType: model.ConversationTypeSingle,
		SenderID: 1, TargetID: 2, MsgID: 7, Seq: 1, Preview: "original",
	}
	if err := h.HandleMessageRecalled(ctx, inbound.HandleMessageRecalledCommand{ConversationID: older.ConversationID, MsgID: older.MsgID}); err != nil {
		t.Fatal(err)
	}
	newer := older
	newer.SenderID, newer.TargetID, newer.MsgID, newer.Seq, newer.Preview = 2, 1, 8, 2, "newer"
	overlapRecallEvents(t, ctx, pool, "transactionid", func(ctx context.Context) error {
		if err := h.HandleMessageAccepted(ctx, newer); err != nil {
			return err
		}
		_, err := h.ClearHistory(ctx, inbound.ClearHistoryCommand{ConversationID: newer.ConversationID, UserID: 2})
		return err
	}, func(ctx context.Context) error { return h.HandleMessageAccepted(ctx, older) })
	for _, uid := range []uint64{1, 2} {
		got, err := repo.FindForUpdate(ctx, uid, newer.ConversationID)
		if err != nil || got.MaxSeq != newer.Seq || got.LastMsgID != newer.MsgID || got.LastMsgPreview != newer.Preview {
			t.Fatalf("lost newer message: row=%+v err=%v", got, err)
		}
		if uid == 1 && (got.ReadSeq != 1 || got.UnreadCount != 1) {
			t.Fatalf("late self-send did not advance read state: %+v", got)
		}
		if uid == 2 && (got.ReadSeq != 2 || got.UnreadCount != 0 || got.MinVisibleSeq != 2) {
			t.Fatalf("late arrival changed peer state: %+v", got)
		}
	}
}

func TestRecallLegacyEventReplay(t *testing.T) {
	pool := recallPool(t, recallDSN(t))
	ctx := t.Context()
	repo := postgres.NewConversationRepository(pool)
	consumed := postgres.NewConsumedEventRepository(pool)
	h := command.NewHandler(repo, consumed, nil, nil, nil, nil, pgstorage.NewTxManager(pool), nil, nil, nil)
	// A pre-migration consumer recorded the event before any message row existed.
	recall := inbound.HandleMessageRecalledCommand{ConversationID: "c2c:1_2", MsgID: 7, EventID: uuid.NewString()}
	if added, err := consumed.TryMarkConsumed(ctx, recall.EventID, "cg-conversation-updater"); err != nil || !added {
		t.Fatalf("seed legacy event: added=%v err=%v", added, err)
	}
	if err := h.HandleMessageRecalled(ctx, recall); err != nil {
		t.Fatal(err)
	}
	if err := h.HandleMessageAccepted(ctx, inbound.HandleMessageAcceptedCommand{
		ConversationID: recall.ConversationID, MsgID: recall.MsgID, Seq: 1, SenderID: 1, TargetID: 2,
		ConvType: model.ConversationTypeSingle, Preview: "original",
	}); err != nil {
		t.Fatal(err)
	}
	row, err := repo.FindForUpdate(ctx, 2, recall.ConversationID)
	if err != nil || row.LastMsgPreview != command.RecalledMessagePreview {
		t.Fatalf("legacy replay failed to restore recall: row=%+v err=%v", row, err)
	}
}

func TestRecallReadFanoutDelta(t *testing.T) {
	t.Run("concurrent_settings", func(t *testing.T) {
		pool := recallPool(t, recallDSN(t))
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		repo := postgres.NewConversationRepository(pool)
		h := command.NewHandler(repo, nil, nil, nil, nil, nil, pgstorage.NewTxManager(pool), nil, nil, nil)
		msg := inbound.HandleMessageAcceptedCommand{ConversationID: "grp:2", MsgID: 7, Seq: 1, SenderID: 1, TargetID: 2,
			ConvType: model.ConversationTypeGroup, FanoutMode: model.FanoutModeRead, Preview: "original"}
		if err := h.HandleMessageAccepted(ctx, msg); err != nil {
			t.Fatal(err)
		}
		_, cursor, _, err := repo.SyncByUser(ctx, 1, 0, 10)
		if err != nil {
			t.Fatal(err)
		}
		overlapRecallEvents(t, ctx, pool, "transactionid", func(ctx context.Context) error {
			return h.HandleMessageRecalled(ctx, inbound.HandleMessageRecalledCommand{ConversationID: msg.ConversationID, MsgID: msg.MsgID})
		}, func(ctx context.Context) error {
			pinned := true
			_, err := h.UpdateSettings(ctx, inbound.UpdateSettingsCommand{UserID: 1, ConversationID: msg.ConversationID, IsPinned: &pinned})
			return err
		})
		rows, _, _, err := repo.SyncByUser(ctx, 1, cursor, 10)
		if err != nil || len(rows) != 1 || !rows[0].IsPinned || rows[0].LastMsgPreview != command.RecalledMessagePreview {
			t.Fatalf("lost recall or pin: %+v err=%v", rows, err)
		}
	})
	for _, tc := range []struct {
		name, id, preview string
		kind              model.ConversationType
	}{
		{"read", "grp:2", "original", model.ConversationTypeGroup},
		{"read_literal", "grp:2", command.RecalledMessagePreview, model.ConversationTypeGroup},
		{"single_literal", "c2c:1_2", command.RecalledMessagePreview, model.ConversationTypeSingle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkRecallDelta(t, tc.id, tc.preview, tc.kind)
		})
	}
}

func checkRecallDelta(t *testing.T, id, preview string, kind model.ConversationType) {
	t.Helper()
	pool := recallPool(t, recallDSN(t))
	ctx := t.Context()
	repo := postgres.NewConversationRepository(pool)
	// The sender's version can advance beyond the time captured before the recall lock.
	clock := ddd.NewFixedClock(time.Now())
	versions := service.NewSyncVersionGenerator(ddd.NewFixedClock(clock.Now().Add(time.Millisecond)))
	h := command.NewHandler(repo, nil, nil, nil, nil, nil, pgstorage.NewTxManager(pool), versions, clock, nil)
	msg := inbound.HandleMessageAcceptedCommand{
		ConversationID: id, MsgID: 7, Seq: 1, SenderID: 1, TargetID: 2,
		ConvType: kind, FanoutMode: model.FanoutModeRead, Preview: preview,
	}
	if err := h.HandleMessageAccepted(ctx, msg); err != nil {
		t.Fatal(err)
	}
	before, cursor, _, err := repo.SyncByUser(ctx, msg.SenderID, 0, 10)
	if err != nil || len(before) != 1 || before[0].LastMsgPreview != msg.Preview {
		t.Fatalf("before recall: rows=%+v err=%v", before, err)
	}
	recall := inbound.HandleMessageRecalledCommand{ConversationID: msg.ConversationID, MsgID: msg.MsgID}
	if err := h.HandleMessageRecalled(ctx, recall); err != nil {
		t.Fatal(err)
	}
	after, next, _, err := repo.SyncByUser(ctx, msg.SenderID, cursor, 10)
	if err != nil || len(after) != 1 || after[0].LastMsgPreview != command.RecalledMessagePreview {
		t.Fatalf("missing incremental recall after %d: rows=%+v err=%v", cursor, after, err)
	}
	if err := h.HandleMessageRecalled(ctx, recall); err != nil {
		t.Fatal(err)
	}
	if rows, _, _, err := repo.SyncByUser(ctx, msg.SenderID, next, 10); err != nil || len(rows) != 0 {
		t.Fatalf("duplicate recall advanced version: rows=%+v err=%v", rows, err)
	}
}

func TestRecallRollbackAndRetry(t *testing.T) {
	pool := recallPool(t, recallDSN(t))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	tx := pgstorage.NewTxManager(pool)
	repo := postgres.NewConversationRepository(pool)
	h := command.NewHandler(repo, postgres.NewConsumedEventRepository(pool), nil, nil, nil, nil, tx, nil, nil, nil)
	recall := inbound.HandleMessageRecalledCommand{ConversationID: "c2c:1_2", MsgID: 7, EventID: uuid.NewString()}
	abort := errors.New("rollback after recall")
	err := tx.WithinTx(ctx, func(txCtx context.Context) error {
		if err := h.HandleMessageRecalled(txCtx, recall); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatal(err)
	}
	msg := inbound.HandleMessageAcceptedCommand{
		ConversationID: recall.ConversationID, MsgID: recall.MsgID, Seq: 1, SenderID: 1, TargetID: 2,
		ConvType: model.ConversationTypeSingle, Preview: "original",
	}
	if err := h.HandleMessageAccepted(ctx, msg); err != nil {
		t.Fatal(err)
	}
	before, err := repo.FindForUpdate(ctx, 2, msg.ConversationID)
	if err != nil || before.LastMsgPreview != msg.Preview {
		t.Fatalf("rollback left a recall: row=%+v err=%v", before, err)
	}
	if err := h.HandleMessageRecalled(ctx, recall); err != nil {
		t.Fatal(err)
	}
	rows, _, _, err := repo.SyncByUser(ctx, 2, before.SyncVersion, 10)
	if err != nil || len(rows) != 1 || rows[0].LastMsgPreview != command.RecalledMessagePreview {
		t.Fatalf("retry failed: rows=%+v err=%v", rows, err)
	}
}
