//go:build integration

package mongo_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/outbox"
	pkgmongo "github.com/hxf/im-ddd/pkg/storage/mongo"
	"github.com/hxf/im-ddd/services/message/internal/adapter/outbound/mongo"
	outboundredis "github.com/hxf/im-ddd/services/message/internal/adapter/outbound/redis"
	"github.com/hxf/im-ddd/services/message/internal/domain/event"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/command"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/inbound"
)

type sequenceIDs struct{ next atomic.Uint64 }

func (g *sequenceIDs) NextID() (uint64, error) { return g.next.Add(1), nil }

type sequenceFixture struct {
	ctx   context.Context
	db    *mongodrv.Database
	repo  *mongo.MessageRepository
	ids   sequenceIDs
	clock *ddd.FixedClock
}

func newSequenceFixture(t *testing.T) *sequenceFixture {
	t.Helper()
	uri := strings.TrimSpace(os.Getenv("M5_MONGO_URI"))
	if uri == "" {
		t.Skip("set M5_MONGO_URI to a MongoDB replica set to run sequence integration tests")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	client, err := pkgmongo.NewClient(ctx, config.MongoConfig{URI: uri})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Disconnect(ctx); err != nil {
			t.Errorf("disconnect MongoDB: %v", err)
		}
	})

	// Never derive the database name from the URI. Arm cleanup only after creating it.
	db := client.Database("m5_sequence_test_" + rand.Text())
	names, err := db.ListCollectionNames(ctx, bson.D{})
	if err != nil || len(names) != 0 {
		t.Fatalf("expected unused test database %s, collections=%d, err=%v", db.Name(), len(names), err)
	}
	if err := db.CreateCollection(ctx, "messages"); err != nil {
		t.Fatalf("create test database %s: %v", db.Name(), err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := db.Drop(ctx); err != nil {
			t.Errorf("drop test database %s: %v", db.Name(), err)
		}
	})

	repo := mongo.NewMessageRepository(db, pkgmongo.NewTxManager(client), outbox.NewMongoStore(db, 0))
	if err := repo.EnsureIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	return &sequenceFixture{ctx: ctx, db: db, repo: repo, clock: ddd.NewFixedClock(time.Now())}
}

func (f *sequenceFixture) handler(t *testing.T) *command.SendMessageHandler {
	alloc := mongo.NewSegmentAllocator(mongo.NewMongoSegmentStore(f.db, f.repo), 100, nil)
	t.Cleanup(alloc.WaitPrefetch)
	return command.NewSendMessageHandler(f.repo, alloc, nil, nil, nil, &f.ids, f.clock, nil)
}

func sequenceCommand(id string) inbound.SendMessageCommand {
	return inbound.SendMessageCommand{
		SenderID: 1001, TargetID: 1002, ConvType: model.ConvTypeSingle,
		ClientMsgID: id, MsgType: model.MsgTypeText,
		Payload: model.MessagePayload{Text: &model.TextBody{Content: id}},
	}
}

type sequenceAcks map[string]inbound.SendMessageResult

func (f *sequenceFixture) send(t *testing.T, h *command.SendMessageHandler, id string, wantSeq uint64) inbound.SendMessageResult {
	t.Helper()
	ack, err := h.Execute(f.ctx, sequenceCommand(id))
	if err != nil || ack == nil {
		t.Fatalf("send %q: ack=%+v, err=%v", id, ack, err)
	}
	if ack.Seq != wantSeq {
		t.Errorf("send %q: committed seq=%d, want %d", id, ack.Seq, wantSeq)
	}
	return *ack
}

// Only committed ACKs must cover 1..N. Segment candidates and completion order can differ.
func (f *sequenceFixture) checkTimeline(t *testing.T, acks sequenceAcks) {
	t.Helper()
	count, err := f.db.Collection("messages").CountDocuments(f.ctx, bson.D{})
	if err != nil || count != int64(len(acks)) {
		t.Fatalf("messages=%d, want %d, err=%v", count, len(acks), err)
	}
	bySeq := make(map[uint64]string, len(acks))
	for id, ack := range acks {
		if ack.Deduplicated || ack.MsgID == 0 || ack.ConversationID != "c2c:1001_1002" ||
			bySeq[ack.Seq] != "" {
			t.Fatalf("invalid or duplicate ACK for %q: %+v", id, ack)
		}
		bySeq[ack.Seq] = id
		msg, err := f.repo.FindByClientMsgID(f.ctx, 1001, id)
		if err != nil {
			t.Fatalf("read message %q: %v", id, err)
		}
		if msg.MsgID() != ack.MsgID || msg.ConversationID().String() != ack.ConversationID ||
			msg.Seq() != ack.Seq || msg.CreatedAt().UnixMilli() != ack.ServerTsMs {
			t.Fatalf("message %q (msg_id=%d seq=%d) disagrees with ACK %+v", id, msg.MsgID(), msg.Seq(), ack)
		}
	}

	cur, err := f.db.Collection("outbox_events").Find(f.ctx, bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	var records []struct {
		Payload []byte `bson:"payload"`
	}
	if err := cur.All(f.ctx, &records); err != nil {
		t.Fatal(err)
	}
	if len(records) != len(acks) {
		t.Fatalf("outbox records=%d, want %d", len(records), len(acks))
	}
	for _, rec := range records {
		var env eventsv1.EventEnvelope
		if err := proto.Unmarshal(rec.Payload, &env); err != nil || env.EventType != event.EventTypeMessageAccepted {
			t.Fatalf("decode accepted envelope: type=%q, err=%v", env.EventType, err)
		}
		var accepted eventsv1.MessageAcceptedEvent
		if err := proto.Unmarshal(env.Payload, &accepted); err != nil || accepted.Message == nil {
			t.Fatalf("decode accepted message: %v", err)
		}
		m := accepted.Message
		id, ok := bySeq[m.Seq]
		ack := acks[id]
		if !ok || id != m.ClientMsgId || m.MsgId != ack.MsgID || m.ConversationId != ack.ConversationID || m.CreatedAtMs != ack.ServerTsMs {
			t.Fatalf("unexpected or duplicate outbox message %v, ACK for seq=%d: %+v", m, m.Seq, ack)
		}
		delete(bySeq, m.Seq)
	}
	// With N distinct sequences, membership in 1..N proves there are no holes.
	for id, ack := range acks {
		if ack.Seq == 0 || ack.Seq > uint64(len(acks)) {
			t.Fatalf("committed seq for %q=%d, want unique seq in 1..%d", id, ack.Seq, len(acks))
		}
	}
}

func TestSequenceIntegration_Restart(t *testing.T) {
	f := newSequenceFixture(t)
	h := f.handler(t)
	acks := make(sequenceAcks)
	for i, id := range []string{"one", "two", "three"} {
		acks[id] = f.send(t, h, id, uint64(i+1))
	}
	acks["four"] = f.send(t, f.handler(t), "four", 4)
	f.checkTimeline(t, acks)
}

func TestSequenceIntegration_ConcurrentHandlers(t *testing.T) {
	f := newSequenceFixture(t)
	const workers, perWorker = 4, 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	var results [workers * perWorker]*inbound.SendMessageResult
	var errs [workers * perWorker]error
	for worker := range workers {
		h := f.handler(t)
		wg.Go(func() {
			<-start
			for i := range perWorker {
				idx := worker*perWorker + i
				results[idx], errs[idx] = h.Execute(f.ctx, sequenceCommand(fmt.Sprintf("concurrent-%d", idx)))
			}
		})
	}
	close(start)
	wg.Wait()
	acks := make(sequenceAcks)
	for i, ack := range results {
		if errs[i] != nil || ack == nil {
			t.Fatalf("send concurrent-%d: ack=%+v, err=%v", i, ack, errs[i])
		}
		acks[fmt.Sprintf("concurrent-%d", i)] = *ack
	}
	f.checkTimeline(t, acks)
}

func TestSequenceIntegration_Duplicate(t *testing.T) {
	f := newSequenceFixture(t)
	h := f.handler(t)
	first := f.send(t, h, "original", 1)
	f.clock.Advance(time.Minute)
	want := first
	want.Deduplicated = true
	if got := f.send(t, h, "original", 1); got != want {
		t.Fatalf("duplicate ACK=%+v, want %+v", got, want)
	}
	f.checkTimeline(t, sequenceAcks{"original": first, "next": f.send(t, h, "next", 2)})
}

func TestSequenceIntegration_OutboxRollback(t *testing.T) {
	f := newSequenceFixture(t)
	h := f.handler(t)
	first := f.send(t, h, "first", 1)
	indexes := f.db.Collection("outbox_events").Indexes()
	name, err := indexes.CreateOne(f.ctx, mongodrv.IndexModel{
		Keys:    bson.D{{Key: "partition_key", Value: 1}},
		Options: options.Index().SetUnique(true).SetName("test_reject_second_event"),
	})
	if err != nil {
		t.Fatal(err)
	}
	ack, err := h.Execute(f.ctx, sequenceCommand("retry"))
	if ack != nil || !mongodrv.IsDuplicateKeyError(err) || !strings.Contains(err.Error(), name) {
		t.Fatalf("expected outbox index %q to reject insert, ack=%+v, err=%v", name, ack, err)
	}
	f.checkTimeline(t, sequenceAcks{"first": first})
	if err := indexes.DropOne(f.ctx, name); err != nil {
		t.Fatal(err)
	}
	f.checkTimeline(t, sequenceAcks{"first": first, "retry": f.send(t, h, "retry", 2)})
}

func TestSequenceIntegration_ConcurrentDuplicate(t *testing.T) {
	f := newSequenceFixture(t)
	const n = 8
	var wg sync.WaitGroup
	var results [n]*inbound.SendMessageResult
	var errs [n]error
	start := make(chan struct{})
	for i := range n {
		h := f.handler(t)
		wg.Go(func() { <-start; results[i], errs[i] = h.Execute(f.ctx, sequenceCommand("same")) })
	}
	close(start)
	wg.Wait()
	originals := 0
	for i, res := range results {
		if errs[i] != nil || res == nil {
			t.Fatalf("send %d: %v", i, errs[i])
		}
		if !res.Deduplicated {
			originals++
		}
		if res.Seq != 1 || res.MsgID != results[0].MsgID || res.ServerTsMs != results[0].ServerTsMs {
			t.Fatalf("inconsistent ACK: %+v", res)
		}
	}
	if originals != 1 {
		t.Fatalf("got %d original ACKs", originals)
	}
	original := *results[0]
	original.Deduplicated = false
	f.checkTimeline(t, sequenceAcks{"same": original, "next": f.send(t, f.handler(t), "next", 2)})
}

func TestSequenceIntegration_RedisReservation(t *testing.T) {
	addr := os.Getenv("M5_REDIS_ADDR")
	if addr == "" {
		t.Skip("set M5_REDIS_ADDR to a disposable Redis instance")
	}
	f := newSequenceFixture(t)
	redis := goredis.NewClient(&goredis.Options{Addr: addr})
	t.Cleanup(func() { _ = redis.Close() })
	// Use a unique conversation even on a reused test server. Require a fresh key before cleanup.
	cmd := sequenceCommand("first")
	cmd.TargetID = uint64(time.Now().UnixNano())
	conv, err := model.NewSingleConversationID(cmd.SenderID, cmd.TargetID)
	if err != nil {
		t.Fatal(err)
	}
	key := "im:seq:conv:" + conv.String()
	if ok, err := redis.SetNX(f.ctx, key, 0, time.Minute).Result(); err != nil || !ok {
		t.Fatalf("reserve test key: %v, %v", ok, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := redis.Del(ctx, key).Err(); err != nil {
			t.Error(err)
		}
	})
	alloc := outboundredis.NewSequenceAllocator(redis, f.repo)
	h := command.NewSendMessageHandler(f.repo, alloc, nil, nil, nil, &f.ids, f.clock, nil)
	for i, id := range []string{"first", "first", "second"} {
		if i == 2 { // Simulate a reservation that never reached the message transaction.
			if _, err := alloc.NextSeq(f.ctx, conv); err != nil {
				t.Fatal(err)
			}
		}
		cmd.ClientMsgID = id
		ack, err := h.Execute(f.ctx, cmd)
		if err != nil || ack == nil || ack.Seq != []uint64{1, 1, 2}[i] || ack.Deduplicated != (i == 1) {
			t.Fatalf("send %d: ack=%+v err=%v", i, ack, err)
		}
	}
}

func TestSequenceIntegration_TxMode(t *testing.T) {
	f := newSequenceFixture(t)
	const workers, perWorker = 4, 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	var results [workers * perWorker]*inbound.SendMessageResult
	var errs [workers * perWorker]error
	for worker := range workers {
		h := command.NewSendMessageHandler(f.repo, nil, nil, nil, nil, &f.ids, f.clock, nil)
		wg.Go(func() {
			<-start
			for i := range perWorker {
				idx := worker*perWorker + i
				results[idx], errs[idx] = h.Execute(f.ctx, sequenceCommand(fmt.Sprintf("tx-%d", idx)))
			}
		})
	}
	close(start)
	wg.Wait()
	acks := make(sequenceAcks)
	for i, ack := range results {
		if errs[i] != nil || ack == nil {
			t.Fatalf("tx send %d: ack=%+v err=%v", i, ack, errs[i])
		}
		acks[fmt.Sprintf("tx-%d", i)] = *ack
	}
	f.checkTimeline(t, acks)
}

func TestSequenceIntegration_BatchCommitAndConflicts(t *testing.T) {
	f := newSequenceFixture(t)
	h := command.NewSendMessageHandler(f.repo, nil, nil, nil, nil, &f.ids, f.clock, nil)

	// 1. Atomic batch commit of 10 messages -> contiguous 1..10 with per-item traceparent preserved.
	items := make([]inbound.BatchSendItem, 10)
	for i := range items {
		id := fmt.Sprintf("batch-%d", i+1)
		items[i] = inbound.BatchSendItem{
			Cmd:         sequenceCommand(id),
			Traceparent: fmt.Sprintf("00-4bf92f3577b34da6a3ce929d0e0e47%02x-00f067aa0ba902%02x-01", i+1, i+1),
			RequestID:   id,
		}
	}
	outcomes := h.ExecuteBatch(f.ctx, items)
	acks := make(sequenceAcks)
	for i, out := range outcomes {
		if out.Err != nil || out.Result == nil || out.Result.Seq != uint64(i+1) || out.Result.Deduplicated {
			t.Fatalf("batch item %d: got %+v, want seq=%d", i, out, i+1)
		}
		acks[fmt.Sprintf("batch-%d", i+1)] = *out.Result
	}
	f.checkTimeline(t, acks)

	// Verify each outbox document preserved its exact W3C traceparent (not a RequestID fallback).
	wantTraces := make(map[string]bool, len(items))
	for _, it := range items {
		wantTraces[it.Traceparent] = true
	}
	cur, err := f.db.Collection("outbox_events").Find(f.ctx, bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	var outboxDocs []struct {
		TraceID string `bson:"trace_id"`
	}
	if err := cur.All(f.ctx, &outboxDocs); err != nil {
		t.Fatal(err)
	}
	seenTraces := make(map[string]bool, len(outboxDocs))
	for _, d := range outboxDocs {
		if !wantTraces[d.TraceID] {
			t.Fatalf("unexpected outbox trace_id=%q (expected exact W3C traceparent)", d.TraceID)
		}
		seenTraces[d.TraceID] = true
	}
	if len(seenTraces) != len(wantTraces) {
		t.Fatalf("expected %d distinct traceparents in outbox_events, got %d", len(wantTraces), len(seenTraces))
	}

	// 2. Batch mixing new messages with an already-committed uncached duplicate ->
	// batch tx rolls back cleanly and falls back per-item with zero holes.
	mixed := []inbound.BatchSendItem{
		{Cmd: sequenceCommand("batch-new-11"), RequestID: "batch-new-11"},
		{Cmd: sequenceCommand("batch-5"), RequestID: "batch-5"},
		{Cmd: sequenceCommand("batch-new-12"), RequestID: "batch-new-12"},
	}
	mixedOut := h.ExecuteBatch(f.ctx, mixed)
	if mixedOut[0].Err != nil || mixedOut[0].Result.Seq != 11 || mixedOut[0].Result.Deduplicated {
		t.Fatalf("mixed[0] failed: %+v", mixedOut[0])
	}
	if mixedOut[1].Err != nil || !mixedOut[1].Result.Deduplicated || mixedOut[1].Result.Seq != 5 || mixedOut[1].Result.MsgID != acks["batch-5"].MsgID {
		t.Fatalf("mixed[1] duplicate mismatch: %+v", mixedOut[1])
	}
	if mixedOut[2].Err != nil || mixedOut[2].Result.Seq != 12 || mixedOut[2].Result.Deduplicated {
		t.Fatalf("mixed[2] failed: %+v", mixedOut[2])
	}
	acks["batch-new-11"] = *mixedOut[0].Result
	acks["batch-new-12"] = *mixedOut[2].Result
	f.checkTimeline(t, acks)

	// 3. Concurrent batch writers racing on uk_conv_seq converge cleanly to 13..28.
	const concurrentBatches, batchLen = 4, 4
	start := make(chan struct{})
	var wg sync.WaitGroup
	var batchResults [concurrentBatches][]inbound.BatchSendOutcome
	for w := range concurrentBatches {
		hw := command.NewSendMessageHandler(f.repo, nil, nil, nil, nil, &f.ids, f.clock, nil)
		wg.Go(func() {
			<-start
			req := make([]inbound.BatchSendItem, batchLen)
			for i := range batchLen {
				id := fmt.Sprintf("race-w%d-m%d", w, i)
				req[i] = inbound.BatchSendItem{Cmd: sequenceCommand(id), RequestID: id}
			}
			batchResults[w] = hw.ExecuteBatch(f.ctx, req)
		})
	}
	close(start)
	wg.Wait()
	for w := range concurrentBatches {
		for i, out := range batchResults[w] {
			if out.Err != nil || out.Result == nil {
				t.Fatalf("concurrent batch w%d m%d failed: %+v", w, i, out)
			}
			if i > 0 && out.Result.Seq != batchResults[w][i-1].Result.Seq+1 {
				t.Fatalf("within batch w%d seqs not contiguous: %d then %d", w, batchResults[w][i-1].Result.Seq, out.Result.Seq)
			}
			acks[fmt.Sprintf("race-w%d-m%d", w, i)] = *out.Result
		}
	}
	f.checkTimeline(t, acks)
}

func TestSequenceIntegration_BatchOutboxRollback(t *testing.T) {
	f := newSequenceFixture(t)
	h := command.NewSendMessageHandler(f.repo, nil, nil, nil, nil, &f.ids, f.clock, nil)
	first := f.send(t, h, "first", 1)

	indexes := f.db.Collection("outbox_events").Indexes()
	name, err := indexes.CreateOne(f.ctx, mongodrv.IndexModel{
		Keys:    bson.D{{Key: "partition_key", Value: 1}},
		Options: options.Index().SetUnique(true).SetName("test_reject_batch_outbox"),
	})
	if err != nil {
		t.Fatal(err)
	}
	failed := h.ExecuteBatch(f.ctx, []inbound.BatchSendItem{
		{Cmd: sequenceCommand("rollback-a"), RequestID: "rollback-a"},
		{Cmd: sequenceCommand("rollback-b"), RequestID: "rollback-b"},
	})
	for i, out := range failed {
		if out.Result != nil || !mongodrv.IsDuplicateKeyError(out.Err) || !strings.Contains(out.Err.Error(), name) {
			t.Fatalf("expected outbox index %q rollback on item %d, got %+v", name, i, out)
		}
	}
	f.checkTimeline(t, sequenceAcks{"first": first})

	if err := indexes.DropOne(f.ctx, name); err != nil {
		t.Fatal(err)
	}
	recovered := h.ExecuteBatch(f.ctx, []inbound.BatchSendItem{
		{Cmd: sequenceCommand("rollback-a"), RequestID: "rollback-a"},
		{Cmd: sequenceCommand("rollback-b"), RequestID: "rollback-b"},
	})
	if recovered[0].Err != nil || recovered[0].Result.Seq != 2 || recovered[1].Err != nil || recovered[1].Result.Seq != 3 {
		t.Fatalf("expected clean recovery at seq 2,3, got %+v", recovered)
	}
	f.checkTimeline(t, sequenceAcks{
		"first":      first,
		"rollback-a": *recovered[0].Result,
		"rollback-b": *recovered[1].Result,
	})
}

func TestSequenceIntegration_ConcurrentBatchDuplicate(t *testing.T) {
	f := newSequenceFixture(t)
	const workers, batchLen = 4, 4
	start := make(chan struct{})
	var wg sync.WaitGroup
	var results [workers][]inbound.BatchSendOutcome
	for w := range workers {
		hw := command.NewSendMessageHandler(f.repo, nil, nil, nil, nil, &f.ids, f.clock, nil)
		wg.Go(func() {
			<-start
			req := make([]inbound.BatchSendItem, batchLen)
			for i := range batchLen {
				// All workers submit overlapping client_msg_ids ("shared-0".."shared-3").
				id := fmt.Sprintf("shared-%d", i)
				req[i] = inbound.BatchSendItem{Cmd: sequenceCommand(id), RequestID: id}
			}
			results[w] = hw.ExecuteBatch(f.ctx, req)
		})
	}
	close(start)
	wg.Wait()

	originals := make(map[string]inbound.SendMessageResult, batchLen)
	origCount := make(map[string]int, batchLen)
	for w := range workers {
		if len(results[w]) != batchLen {
			t.Fatalf("worker %d: got %d outcomes, want %d", w, len(results[w]), batchLen)
		}
		for i, out := range results[w] {
			id := fmt.Sprintf("shared-%d", i)
			if out.Err != nil || out.Result == nil {
				t.Fatalf("worker %d item %s failed: %+v", w, id, out)
			}
			if !out.Result.Deduplicated {
				origCount[id]++
				originals[id] = *out.Result
			}
		}
	}
	for i := range batchLen {
		id := fmt.Sprintf("shared-%d", i)
		if origCount[id] != 1 {
			t.Fatalf("item %s: got %d originals, want 1", id, origCount[id])
		}
		want := originals[id]
		for w := range workers {
			got := results[w][i].Result
			if got.MsgID != want.MsgID || got.Seq != want.Seq || got.ServerTsMs != want.ServerTsMs {
				t.Fatalf("worker %d item %s inconsistent ACK: got %+v, want %+v", w, id, got, want)
			}
		}
	}
	f.checkTimeline(t, originals)
}

func TestSequenceIntegration_LargeRequestIDAndUnpublishablePayload(t *testing.T) {
	f := newSequenceFixture(t)
	h := command.NewSendMessageHandler(f.repo, nil, nil, nil, nil, &f.ids, f.clock, nil)

	// 1. A 600 KiB client RequestID with OTLP off must never leak into EventEnvelope.TraceId
	// or outbox.trace_id (which would otherwise double-bloat Kafka records past 1,000,012 bytes).
	giantReqID := strings.Repeat("r", 600*1024)
	out := h.ExecuteBatch(f.ctx, []inbound.BatchSendItem{
		{Cmd: sequenceCommand("giant-req-1"), RequestID: giantReqID},
		{Cmd: sequenceCommand("giant-req-2"), RequestID: "normal-req-2"},
	})
	if out[0].Err != nil || out[0].Result == nil || out[0].Result.Seq != 1 ||
		out[1].Err != nil || out[1].Result == nil || out[1].Result.Seq != 2 {
		t.Fatalf("unexpected batch outcomes with large RequestID: %+v", out)
	}

	cur, err := f.db.Collection("outbox_events").Find(f.ctx, bson.D{})
	if err != nil {
		t.Fatal(err)
	}
	var outboxDocs []struct {
		PartitionKey string `bson:"partition_key"`
		Payload      []byte `bson:"payload"`
		TraceID      string `bson:"trace_id"`
	}
	if err := cur.All(f.ctx, &outboxDocs); err != nil {
		t.Fatal(err)
	}
	if len(outboxDocs) != 2 {
		t.Fatalf("expected 2 outbox docs, got %d", len(outboxDocs))
	}
	for i, d := range outboxDocs {
		if d.TraceID != "" {
			t.Fatalf("outbox doc %d leaked trace_id len=%d", i, len(d.TraceID))
		}
		var env eventsv1.EventEnvelope
		if err := proto.Unmarshal(d.Payload, &env); err != nil {
			t.Fatalf("unmarshal outbox envelope %d: %v", i, err)
		}
		if env.TraceId != "" {
			t.Fatalf("outbox envelope %d leaked TraceId len=%d", i, len(env.TraceId))
		}
		if err := kafka.ValidatePublishableRecord(d.PartitionKey, d.Payload, env.TraceId, ""); err != nil {
			t.Fatalf("outbox doc %d is not publishable to Kafka: %v", i, err)
		}
	}

	// 2. An oversized message whose serialized outbox event exceeds Kafka's record limit
	// must fail pre-commit with ErrInvalidPayload while healthy siblings in the same batch
	// still commit contiguously with zero sequence holes.
	oversizedCmd := sequenceCommand("too-big")
	oversizedCmd.Payload.Ext = map[string]string{"blob": strings.Repeat("a", 1_000_000)}
	mixed := h.ExecuteBatch(f.ctx, []inbound.BatchSendItem{
		{Cmd: sequenceCommand("ok-before"), RequestID: "ok-before"},
		{Cmd: oversizedCmd, RequestID: "too-big"},
		{Cmd: sequenceCommand("ok-after"), RequestID: "ok-after"},
	})
	if mixed[0].Err != nil || mixed[0].Result == nil || mixed[0].Result.Seq != 3 {
		t.Fatalf("ok-before should commit at seq=3, got %+v", mixed[0])
	}
	if !errors.Is(mixed[1].Err, model.ErrInvalidPayload) || mixed[1].Result != nil {
		t.Fatalf("oversized item should fail with ErrInvalidPayload, got %+v", mixed[1])
	}
	if mixed[2].Err != nil || mixed[2].Result == nil || mixed[2].Result.Seq != 4 {
		t.Fatalf("ok-after should commit at seq=4 with no hole, got %+v", mixed[2])
	}

	f.checkTimeline(t, sequenceAcks{
		"giant-req-1": *out[0].Result,
		"giant-req-2": *out[1].Result,
		"ok-before":   *mixed[0].Result,
		"ok-after":    *mixed[2].Result,
	})
}
