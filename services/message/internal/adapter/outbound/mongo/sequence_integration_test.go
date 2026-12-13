//go:build integration

package mongo_test

import (
	"context"
	"crypto/rand"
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
