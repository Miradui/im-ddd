//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hxf/im-ddd/pkg/ddd"
	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	"github.com/hxf/im-ddd/services/conversation/internal/adapter/outbound/postgres"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/command"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
)

const fanoutConv = "grp:2"

type fanoutFixture struct {
	*command.Handler
	pool *pgxpool.Pool
	repo *postgres.ConversationRepository
}

func newFanoutFixture(t *testing.T) *fanoutFixture {
	t.Helper()
	pool := recallPool(t, recallDSN(t))
	repo := postgres.NewConversationRepository(pool)
	h := command.NewHandler(repo, postgres.NewConsumedEventRepository(pool), nil, nil, nil, recallMembers{}, pgstorage.NewTxManager(pool), nil, nil, nil)
	return &fanoutFixture{h, pool, repo}
}

func (f *fanoutFixture) members(t *testing.T, action string, ids ...uint64) {
	t.Helper()
	if err := f.HandleGroupMemberChanged(t.Context(), inbound.HandleGroupMemberChangedCommand{
		GroupID: 2, Action: action, MemberIDs: ids, EventID: uuid.NewString(), ConsumerGroup: "groups",
	}); err != nil {
		t.Fatal(err)
	}
}

func (f *fanoutFixture) send(ctx context.Context, seq, sender uint64, mode model.FanoutMode) error {
	return f.HandleMessageAccepted(ctx, inbound.HandleMessageAcceptedCommand{
		ConversationID: fanoutConv, ConvType: model.ConversationTypeGroup, FanoutMode: mode,
		SenderID: sender, TargetID: 2, MsgID: 100 + seq, Seq: seq, Preview: fmt.Sprintf("message-%d", seq),
		EventID: uuid.NewString(), ConsumerGroup: "messages",
	})
}

func (f *fanoutFixture) change(ctx context.Context, mode model.FanoutMode) error {
	return f.HandleGroupScaleModeChanged(ctx, inbound.HandleGroupScaleModeChangedCommand{
		GroupID: 2, NewMode: mode, EventID: uuid.NewString(), ConsumerGroup: "groups",
	})
}

func (f *fanoutFixture) check(t *testing.T, uid, since uint64, mode model.FanoutMode, max, read uint64, preview string) *model.UserConversation {
	t.Helper()
	rows, _, _, err := f.repo.SyncByUser(t.Context(), uid, since, 10)
	if err != nil || len(rows) != 1 {
		t.Fatalf("user %d since %d: rows=%v err=%v", uid, since, rows, err)
	}
	row := rows[0]
	if row.FanoutMode != mode || row.MaxSeq != max || row.ReadSeq != read || row.UnreadCount != uint32(max-read) ||
		row.LastMsgPreview != preview || row.LastMsgID != 100+max || row.LastMsgAt == nil {
		t.Fatalf("user %d expected mode=%d max=%d read=%d preview=%q, got %+v", uid, mode, max, read, preview, row)
	}
	return row
}

func TestFanoutDelayedMessages(t *testing.T) {
	for _, mode := range []model.FanoutMode{model.FanoutModeRead, model.FanoutModeWrite} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			ctx := t.Context()
			f := newFanoutFixture(t)
			f.members(t, "CREATED", 1, 2)
			if err := f.send(ctx, 1, 1, model.FanoutModeWrite); err != nil {
				t.Fatal(err)
			}
			if err := f.change(ctx, model.FanoutModeRead); err != nil {
				t.Fatal(err)
			}
			old := model.FanoutModeWrite
			if mode == model.FanoutModeWrite {
				old = model.FanoutModeRead
				if err := f.change(ctx, mode); err != nil {
					t.Fatal(err)
				}
			}
			before := f.check(t, 2, 0, mode, 1, 0, "message-1")
			if err := f.send(ctx, 2, 1, old); err != nil {
				t.Fatal(err)
			}
			f.check(t, 2, before.SyncVersion, mode, 2, 0, "message-2")
			f.check(t, 1, 0, mode, 2, 2, "message-2")
		})
	}
}

func TestFanoutLateJoin(t *testing.T) {
	f := newFanoutFixture(t)
	f.members(t, "CREATED", 1, 2)
	if err := f.send(t.Context(), 1, 1, model.FanoutModeWrite); err != nil {
		t.Fatal(err)
	}
	f.members(t, "JOINED", 3)
	f.check(t, 3, 0, model.FanoutModeWrite, 1, 0, "message-1")
}

func TestFanoutConcurrentDowngrade(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := newFanoutFixture(t)
	f.members(t, "CREATED", 1, 2)
	if err := f.change(ctx, model.FanoutModeRead); err != nil {
		t.Fatal(err)
	}
	overlapRecallEvents(t, ctx, f.pool, "transactionid", func(ctx context.Context) error {
		return f.send(ctx, 1, 1, model.FanoutModeRead)
	}, func(ctx context.Context) error { return f.change(ctx, model.FanoutModeWrite) })
	f.check(t, 2, 0, model.FanoutModeWrite, 1, 0, "message-1")
}

func (f *fanoutFixture) membership(t *testing.T, version int64, action string, mode model.FanoutMode, ids ...uint64) {
	t.Helper()
	if err := f.HandleGroupMemberChanged(t.Context(), inbound.HandleGroupMemberChangedCommand{
		GroupID: 2, Action: action, MemberIDs: ids, GroupVersion: version, FanoutMode: mode,
		EventID: uuid.NewString(), ConsumerGroup: "groups",
	}); err != nil {
		t.Fatal(err)
	}
}

func TestFanoutVersionedReplay(t *testing.T) {
	ctx := t.Context()
	f := newFanoutFixture(t)
	const read, write = model.FanoutModeRead, model.FanoutModeWrite
	scale := func(version int64, mode model.FanoutMode) {
		t.Helper()
		if err := f.HandleGroupScaleModeChanged(ctx, inbound.HandleGroupScaleModeChangedCommand{
			GroupID: 2, GroupVersion: version, NewMode: mode, EventID: uuid.NewString(), ConsumerGroup: "groups",
		}); err != nil {
			t.Fatal(err)
		}
	}
	scale(4, read)
	f.membership(t, 4, "JOINED", read, 3)
	f.membership(t, 1, "CREATED", write, 1, 2)
	if err := f.send(ctx, 1, 1, write); err != nil {
		t.Fatal(err)
	}
	for _, uid := range []uint64{2, 3} {
		f.check(t, uid, 0, read, 1, 0, "message-1")
	}
	f.membership(t, 5, "KICKED", read, 3)
	f.membership(t, 4, "JOINED", read, 3)
	if err := f.send(ctx, 2, 1, read); err != nil {
		t.Fatal(err)
	}
	if err := f.HandleMessageRecalled(ctx, inbound.HandleMessageRecalledCommand{ConversationID: fanoutConv, MsgID: 102}); err != nil {
		t.Fatal(err)
	}
	before := f.check(t, 2, 0, read, 2, 0, command.RecalledMessagePreview)
	f.membership(t, 7, "LEFT", write, 4)
	after := f.check(t, 2, before.SyncVersion, write, 2, 0, command.RecalledMessagePreview)
	scale(7, write)
	scale(4, read)
	scale(0, read)
	if err := f.send(ctx, 2, 1, read); err != nil {
		t.Fatal(err)
	}
	if rows, _, _, err := f.repo.SyncByUser(ctx, 2, after.SyncVersion, 10); err != nil || len(rows) != 0 {
		t.Fatalf("replay changed cursor: rows=%+v err=%v", rows, err)
	}
	if rows, _, _, err := f.repo.SyncByUser(ctx, 3, 0, 10); err != nil || len(rows) != 0 {
		t.Fatalf("late events recreated a departed member: rows=%+v err=%v", rows, err)
	}
	f.membership(t, 9, "JOINED", write, 3)
	f.membership(t, 5, "KICKED", read, 3)
	f.check(t, 3, 0, write, 2, 0, command.RecalledMessagePreview)
}

func TestFanoutMissingSender(t *testing.T) {
	for _, mode := range []model.FanoutMode{model.FanoutModeWrite, model.FanoutModeRead} {
		for _, rejoin := range []bool{false, true} {
			t.Run(fmt.Sprintf("mode_%d/rejoin_%t", mode, rejoin), func(t *testing.T) {
				ctx := t.Context()
				f := newFanoutFixture(t)
				f.membership(t, 1, "CREATED", mode, 1, 2)
				if rejoin {
					f.membership(t, 2, "LEFT", mode, 3)
				}
				// The sender's JOINED may trail both this message and a later peer message.
				if err := f.send(ctx, 2, 1, mode); err != nil {
					t.Fatal(err)
				}
				if err := f.send(ctx, 1, 3, mode); err != nil {
					t.Fatal(err)
				}
				if rows, _, _, err := f.repo.SyncByUser(ctx, 3, 0, 10); err != nil || len(rows) != 0 {
					t.Errorf("missing member got a conversation before rejoin: rows=%v err=%v", rows, err)
				}
				f.membership(t, 3, "JOINED", mode, 3)
				f.check(t, 3, 0, mode, 2, 1, "message-2")
			})
		}
	}
}

func TestFanoutClockSkew(t *testing.T) {
	t.Run("private_change_does_not_hide_another_chat", func(t *testing.T) {
		ctx := t.Context()
		f := newFanoutFixture(t)
		now := time.Now().Truncate(time.Microsecond)
		at := func(offset time.Duration) *command.Handler {
			return command.NewHandler(f.repo, nil, nil, nil, nil, recallMembers{}, pgstorage.NewTxManager(f.pool), nil, ddd.NewFixedClock(now.Add(offset)), nil)
		}
		f.Handler = at(0)
		peer := inbound.HandleMessageAcceptedCommand{ConversationID: "c2c:2_4", ConvType: model.ConversationTypeSingle,
			SenderID: 4, TargetID: 2, MsgID: 201, Seq: 1, Preview: "peer"}
		if err := f.HandleMessageAccepted(ctx, peer); err != nil {
			t.Fatal(err)
		}
		f.membership(t, 1, "CREATED", model.FanoutModeRead, 1, 2)
		pinned := true
		if _, err := at(2*time.Millisecond).UpdateSettings(ctx, inbound.UpdateSettingsCommand{UserID: 1, ConversationID: fanoutConv, IsPinned: &pinned}); err != nil {
			t.Fatal(err)
		}
		if err := f.send(ctx, 1, 1, model.FanoutModeRead); err != nil {
			t.Fatal(err)
		}
		rows, cursor, _, err := f.repo.SyncByUser(ctx, 2, 0, 10)
		if err != nil || len(rows) != 2 || rows[1].ConversationID != fanoutConv {
			t.Fatalf("expected group after peer chat: rows=%+v err=%v", rows, err)
		}
		peer.Seq, peer.MsgID = 2, 202
		if err := at(time.Millisecond).HandleMessageAccepted(ctx, peer); err != nil {
			t.Fatal(err)
		}
		rows, _, _, err = f.repo.SyncByUser(ctx, 2, cursor, 10)
		if err != nil || len(rows) != 1 || rows[0].ConversationID != peer.ConversationID || rows[0].MaxSeq != 2 {
			t.Fatalf("missing peer update after group cursor %d: rows=%+v err=%v", cursor, rows, err)
		}
	})
	ctx := t.Context()
	f := newFanoutFixture(t)
	now := time.Now().Truncate(time.Microsecond)
	withClock := func(at time.Time) {
		f.Handler = command.NewHandler(f.repo, nil, nil, nil, nil, recallMembers{}, pgstorage.NewTxManager(f.pool), nil, ddd.NewFixedClock(at), nil)
	}
	withClock(now)
	f.membership(t, 1, "CREATED", model.FanoutModeWrite, 1, 2)
	if err := f.send(ctx, 1, 1, model.FanoutModeWrite); err != nil {
		t.Fatal(err)
	}
	f.membership(t, 2, "JOINED", model.FanoutModeRead, 3)
	before := f.check(t, 2, 0, model.FanoutModeRead, 1, 0, "message-1")
	joined := f.check(t, 3, 0, model.FanoutModeRead, 1, 0, "message-1")
	withClock(now.Add(-time.Millisecond))
	if err := f.send(ctx, 2, 1, model.FanoutModeRead); err != nil {
		t.Fatal(err)
	}
	f.check(t, 2, before.SyncVersion, model.FanoutModeRead, 2, 0, "message-2")
	f.check(t, 3, joined.SyncVersion, model.FanoutModeRead, 2, 0, "message-2")
	t.Run("personal_after_shared", func(t *testing.T) {
		reader := f.check(t, 2, 0, model.FanoutModeRead, 2, 0, "message-2")
		if _, err := f.MarkRead(ctx, inbound.MarkReadCommand{UserID: 2, ConversationID: fanoutConv, ReadSeq: 2}); err != nil {
			t.Fatal(err)
		}
		f.check(t, 2, reader.SyncVersion, model.FanoutModeRead, 2, 2, "message-2")
	})
	withClock(now.Add(time.Millisecond))
	if err := f.send(ctx, 3, 1, model.FanoutModeRead); err != nil {
		t.Fatal(err)
	}
	sender := f.check(t, 1, 0, model.FanoutModeRead, 3, 3, "message-3")
	withClock(now)
	if err := f.send(ctx, 4, 2, model.FanoutModeRead); err != nil {
		t.Fatal(err)
	}
	f.check(t, 1, sender.SyncVersion, model.FanoutModeRead, 4, 3, "message-4")
	withClock(now.Add(2 * time.Millisecond))
	pinned := true
	if _, err := f.UpdateSettings(ctx, inbound.UpdateSettingsCommand{UserID: 1, ConversationID: fanoutConv, IsPinned: &pinned}); err != nil {
		t.Fatal(err)
	}
	beforeRecall := f.check(t, 1, 0, model.FanoutModeRead, 4, 3, "message-4")
	withClock(now)
	if err := f.HandleMessageRecalled(ctx, inbound.HandleMessageRecalledCommand{ConversationID: fanoutConv, MsgID: 104}); err != nil {
		t.Fatal(err)
	}
	f.check(t, 1, beforeRecall.SyncVersion, model.FanoutModeRead, 4, 3, command.RecalledMessagePreview)
}

func TestFanoutMembershipLag(t *testing.T) {
	ctx := t.Context()
	t.Run("departed_before_leave_projection", func(t *testing.T) {
		f := newFanoutFixture(t)
		// group-svc already lists only 1 and 2, while LEFT for 3 is in transit.
		f.membership(t, 1, "CREATED", model.FanoutModeWrite, 1, 2, 3)
		if err := f.send(ctx, 1, 1, model.FanoutModeWrite); err != nil {
			t.Fatal(err)
		}
		rows, _, _, err := f.repo.SyncByUser(ctx, 3, 0, 10)
		if err != nil || len(rows) > 0 && (rows[0].MaxSeq != 0 || rows[0].LastMsgPreview != "") {
			t.Fatalf("departed member received a new preview: %v err=%v", rows, err)
		}
		// JOINED overtakes LEFT while an old row is still present.
		f.membership(t, 3, "JOINED", model.FanoutModeWrite, 3)
		f.membership(t, 2, "LEFT", model.FanoutModeWrite, 3)
		f.check(t, 3, 0, model.FanoutModeWrite, 1, 0, "message-1")
	})
	for _, mode := range []model.FanoutMode{model.FanoutModeWrite, model.FanoutModeRead} {
		t.Run(fmt.Sprintf("late_leave_and_rejoin_%d", mode), func(t *testing.T) {
			f := newFanoutFixture(t)
			f.membership(t, 1, "CREATED", mode, 1, 2)
			if err := f.send(ctx, 1, 2, mode); err != nil {
				t.Fatal(err)
			}
			f.membership(t, 2, "LEFT", mode, 2)
			f.membership(t, 3, "JOINED", mode, 2)
			f.check(t, 2, 0, mode, 1, 1, "message-1")
		})
	}
}

func TestFanoutMigration(t *testing.T) {
	ctx := t.Context()
	f := newFanoutFixture(t)
	_, err := f.pool.Exec(ctx, `INSERT INTO user_conversations
		(user_id, conversation_id, conv_type, fanout_mode, peer_id, max_seq, read_seq, sync_version)
		VALUES (1, 'grp:2', 2, 2, 2, 0, 1, 20), (2, 'grp:2', 2, 1, 2, 0, 0, 10),
		       (3, 'grp:2', 2, 1, 2, 0, 0, 5);
		INSERT INTO group_timeline_meta (conversation_id, max_seq, last_msg_id, last_msg_preview, last_msg_at)
		VALUES ('grp:2', 1, 101, 'message-1', now())`)
	if err != nil {
		t.Fatal(err)
	}
	sql, err := os.ReadFile("../../../../../../deployments/migrations/postgres/im_conversation/003_group_fanout.sql")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := f.pool.Exec(ctx, string(sql)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.send(ctx, 2, 1, model.FanoutModeWrite); err != nil {
		t.Fatal(err)
	}
	f.check(t, 2, 0, model.FanoutModeWrite, 2, 0, "message-2")
	if err := f.send(ctx, 1, 3, model.FanoutModeWrite); err != nil {
		t.Fatal(err)
	}
	if rows, _, _, err := f.repo.SyncByUser(ctx, 3, 0, 10); err != nil || len(rows) != 0 {
		t.Fatalf("legacy departure resurrected: rows=%v err=%v", rows, err)
	}
}

func TestFanoutLegacyMode(t *testing.T) {
	ctx := t.Context()
	f := newFanoutFixture(t)
	now := time.Now().Truncate(time.Microsecond)
	fast := now.Add(2 * time.Millisecond)
	f.Handler = command.NewHandler(f.repo, nil, nil, nil, nil, recallMembers{}, pgstorage.NewTxManager(f.pool), nil, ddd.NewFixedClock(now), nil)
	if _, err := f.pool.Exec(ctx, `INSERT INTO user_conversations
		(user_id, conversation_id, conv_type, fanout_mode, peer_id, sync_version, updated_at, is_pinned)
		VALUES (1, 'grp:2', 2, 2, 2, $1, $2, TRUE)`, fast.UnixMicro(), fast); err != nil {
		t.Fatal(err)
	}
	sql, err := os.ReadFile("../../../../../../deployments/migrations/postgres/im_conversation/003_group_fanout.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.pool.Exec(ctx, string(sql)); err != nil {
		t.Fatal(err)
	}
	if err := f.send(ctx, 1, 1, model.FanoutModeRead); err != nil {
		t.Fatal(err)
	}
	if row := f.check(t, 1, uint64(fast.UnixMicro()), model.FanoutModeWrite, 1, 1, "message-1"); !row.IsPinned {
		t.Fatal("migration lost the original member's pin")
	}
	// Member 2 has no legacy row or pending JOINED event to repair it.
	row := f.check(t, 2, 0, model.FanoutModeWrite, 1, 0, "message-1")
	if row.SyncVersion >= uint64(now.Add(time.Millisecond).UnixMicro()) {
		t.Fatalf("legacy pin advanced another member's cursor to %d", row.SyncVersion)
	}
}

func TestFanoutRollbackAndRetry(t *testing.T) {
	ctx := t.Context()
	f := newFanoutFixture(t)
	f.members(t, "CREATED", 1, 2)
	if err := f.send(ctx, 1, 1, model.FanoutModeWrite); err != nil {
		t.Fatal(err)
	}
	change := inbound.HandleGroupMemberChangedCommand{GroupID: 2, MemberIDs: []uint64{3}, Action: "JOINED",
		GroupVersion: 4, FanoutMode: model.FanoutModeRead, EventID: uuid.NewString(), ConsumerGroup: "groups"}
	abort := errors.New("abort after membership and scale projection")
	err := pgstorage.NewTxManager(f.pool).WithinTx(ctx, func(txCtx context.Context) error {
		if err := f.HandleGroupMemberChanged(txCtx, change); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) {
		t.Fatal(err)
	}
	f.check(t, 2, 0, model.FanoutModeWrite, 1, 0, "message-1")
	if rows, _, _, err := f.repo.SyncByUser(ctx, 3, 0, 10); err != nil || len(rows) != 0 {
		t.Fatalf("rolled-back join persisted: rows=%+v err=%v", rows, err)
	}
	if err := f.HandleGroupMemberChanged(ctx, change); err != nil {
		t.Fatal(err)
	}
	f.check(t, 3, 0, model.FanoutModeRead, 1, 0, "message-1")
}
