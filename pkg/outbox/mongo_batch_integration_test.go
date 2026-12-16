//go:build integration

package outbox

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	pkgmongo "github.com/hxf/im-ddd/pkg/storage/mongo"
)

func testMongoRelay(t *testing.T) (context.Context, *MongoStore) {
	t.Helper()
	uri := os.Getenv("M5_MONGO_URI")
	if uri == "" {
		t.Skip("set M5_MONGO_URI to a disposable MongoDB replica set")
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
			t.Error(err)
		}
	})
	db := client.Database("m6_relay_" + rand.Text())
	if err := db.CreateCollection(ctx, defaultMongoCollection); err != nil {
		t.Fatal(err)
	}
	s := NewMongoStore(db, time.Minute)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.coll.Drop(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := s.EnsureIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, s
}

func TestMongoRelayLease(t *testing.T) {
	ctx, s := testMongoRelay(t)
	base := time.Now().UTC()
	for i := range 20 {
		if err := s.Insert(ctx, Record{EventID: fmt.Sprint(100 - i), CreatedAt: base.Add(time.Duration(i) * time.Millisecond)}); err != nil {
			t.Fatal(err)
		}
	}
	var batches [2]mongoBatch
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range batches {
		wg.Go(func() {
			<-start
			b, err := s.claimBatch(ctx, 20)
			if err != nil {
				t.Error(err)
			}
			batches[i] = b
		})
	}
	close(start)
	wg.Wait()
	seen := make(map[string]bool)
	for _, b := range batches {
		for i, rec := range b.records {
			if seen[rec.EventID] || (i > 0 && rec.CreatedAt.Before(b.records[i-1].CreatedAt)) {
				t.Fatalf("duplicate or unordered: %v", b.records)
			}
			seen[rec.EventID] = true
		}
	}
	if len(seen) != 20 {
		t.Fatalf("claimed %d/20", len(seen))
	}
	if b, err := s.claimBatch(ctx, 20); err != nil || len(b.records) != 0 {
		t.Fatalf("active leases claimed: %+v %v", b, err)
	}
	s.nowFunc = func() time.Time { return base.Add(2 * time.Minute) }
	fresh, err := s.claimBatch(ctx, 20)
	if err != nil || len(fresh.records) != 20 {
		t.Fatalf("reclaim: %d %v", len(fresh.records), err)
	}
	for _, old := range batches {
		if n := len(old.records); n > 0 {
			if err := s.settleBatch(ctx, old, make([]error, n), 5, base); err == nil {
				t.Fatal("stale owner settled new lease")
			}
		}
	}
	if err := s.settleBatch(ctx, fresh, make([]error, 20), 5, base); err != nil {
		t.Fatal(err)
	}
	if n, err := s.coll.CountDocuments(ctx, bson.M{"status": StatusSent, "locked_until": nil, "lease_id": nil}); err != nil || n != 20 {
		t.Fatalf("sent=%d err=%v", n, err)
	}
}

func TestMongoRelayKafka(t *testing.T) {
	ctx, s := testMongoRelay(t)
	broker := os.Getenv("M5_KAFKA_BROKER")
	if broker == "" {
		t.Skip("set M5_KAFKA_BROKER to a disposable Kafka broker")
	}
	topic := "m6-" + rand.Text()
	producer, err := kafka.NewProducer(config.KafkaConfig{Brokers: []string{broker}}, kgo.AllowIdempotentProduceCancellation())
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	w, err := NewRelayWorker(s, NewKafkaPublisher(producer), RelayConfig{MaxRetries: 2})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now()
	// An immediate validation failure and an oversized Kafka record must not
	// steal either successful broker ACK, even if they complete first.
	for i, rec := range []Record{
		{Topic: topic, Payload: []byte("first")}, {Topic: ""},
		{Topic: topic, Payload: make([]byte, 1<<20), RetryCount: 1}, {Topic: topic, Payload: []byte("last")},
	} {
		rec.EventID, rec.PartitionKey, rec.TraceID = fmt.Sprint(i), "same", fmt.Sprintf("trace-%d", i)
		rec.CreatedAt = base.Add(time.Duration(i) * time.Millisecond)
		if err := s.Insert(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	if n, sent, failed, err := w.processBatch(ctx); err != nil || n != 4 || sent != 2 || failed != 2 {
		t.Fatalf("batch %d %d %d %v", n, sent, failed, err)
	}
	for i, status := range []Status{StatusSent, StatusPending, StatusFailed, StatusSent} {
		var doc mongoOutboxDoc
		if err := s.coll.FindOne(ctx, bson.M{"_id": fmt.Sprint(i), "lease_id": nil}).Decode(&doc); err != nil {
			t.Fatal(err)
		}
		if doc.Status != status || doc.RetryCount != []int{0, 1, 2, 0}[i] || (doc.SentAt != nil) != (status == StatusSent) || doc.LockedUntil != nil {
			t.Fatalf("bad result %d: status=%v retries=%d", i, doc.Status, doc.RetryCount)
		}
	}
	if n, sent, failed, err := w.processBatch(ctx); err != nil || n != 1 || sent != 0 || failed != 1 {
		t.Fatalf("retry %d %d %d %v", n, sent, failed, err)
	}
	if b, err := s.claimBatch(ctx, 4); err != nil || len(b.records) != 0 {
		t.Fatalf("terminal failures remain eligible: %d %v", len(b.records), err)
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var records []*kgo.Record
	for len(records) < 2 {
		fetches := reader.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		records = append(records, fetches.Records()...)
	}
	if len(records) != 2 {
		t.Fatalf("unexpected records: %d", len(records))
	}
	for i, r := range records {
		if string(r.Value) != []string{"first", "last"}[i] || string(r.Key) != "same" || len(r.Headers) == 0 || r.Headers[0].Key != kafka.TraceIDHeaderKey || string(r.Headers[0].Value) != []string{"trace-0", "trace-3"}[i] {
			t.Fatalf("wrong Kafka record %d", i)
		}
	}
}

type cancelledPublisher struct {
	Publisher
	cancel context.CancelFunc
}

func (p cancelledPublisher) publishBatch(_ context.Context, _ []Record) []error {
	p.cancel()
	return []error{context.Canceled}
}

func TestMongoRelayCancel(t *testing.T) {
	ctx, s := testMongoRelay(t)
	if err := s.Insert(ctx, Record{EventID: "cancel"}); err != nil {
		t.Fatal(err)
	}
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	w, err := NewRelayWorker(s, cancelledPublisher{cancel: cancel}, RelayConfig{MaxRetries: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := w.processBatch(child); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	s.nowFunc = func() time.Time { return time.Now().Add(2 * time.Minute) }
	b, err := s.claimBatch(ctx, 1)
	if err != nil || len(b.records) != 1 || b.records[0].RetryCount != 0 {
		t.Fatalf("shutdown lost record or spent retry: %+v %v", b, err)
	}
}

func TestMongoRelayLeaseTimeout(t *testing.T) {
	ctx, s := testMongoRelay(t)
	broker := os.Getenv("M5_KAFKA_BROKER")
	if broker == "" {
		t.Skip("set M5_KAFKA_BROKER to a disposable Kafka broker")
	}
	var online atomic.Bool
	producer, err := kafka.NewProducer(config.KafkaConfig{Brokers: []string{broker}},
		kgo.AllowIdempotentProduceCancellation(), kgo.Dialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
			if !online.Load() {
				return nil, errors.New("test broker unavailable")
			}
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	w, err := NewRelayWorker(s, NewKafkaPublisher(producer), RelayConfig{MaxRetries: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Insert(ctx, Record{EventID: "waiting", Topic: "m6-" + rand.Text(), Payload: []byte("recover")}); err != nil {
		t.Fatal(err)
	}
	s.leaseDuration = 250 * time.Millisecond
	for i := range 3 {
		if n, sent, failed, err := w.processBatch(ctx); err != nil || n != 1 || sent != 0 || failed != 1 {
			t.Fatalf("offline %d: %d %d %d %v", i, n, sent, failed, err)
		}
		if err := s.coll.FindOne(ctx, bson.M{"_id": "waiting", "status": StatusPending, "retry_count": 0, "lease_id": nil}).Err(); err != nil {
			t.Fatalf("lease %d consumed retry budget: %v", i, err)
		}
	}
	online.Store(true)
	s.leaseDuration = 15 * time.Second
	if n, sent, failed, err := w.processBatch(ctx); err != nil || n != 1 || sent != 1 || failed != 0 {
		t.Fatalf("recovery: %d %d %d %v", n, sent, failed, err)
	}
	if err := s.coll.FindOne(ctx, bson.M{"_id": "waiting", "status": StatusSent, "retry_count": 0, "lease_id": nil}).Err(); err != nil {
		t.Fatal(err)
	}
}

type hookBatchPublisher struct {
	Publisher
	fn func(ctx context.Context, records []Record) []error
}

func (p hookBatchPublisher) publishBatch(ctx context.Context, records []Record) []error {
	return p.fn(ctx, records)
}

func TestMongoRelayPipelinedDrain(t *testing.T) {
	ctx, s := testMongoRelay(t)
	base := time.Now().UTC()

	// 1. Multi-batch pipelined drain (25 records with BatchSize=10 -> 10, 10, 5).
	for i := range 25 {
		rec := Record{
			EventID:      fmt.Sprintf("pipe-%02d", i),
			Topic:        "t.pipe",
			PartitionKey: "k",
			Payload:      []byte("ok"),
			CreatedAt:    base.Add(time.Duration(i) * time.Millisecond),
		}
		if err := s.Insert(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}

	var mu sync.Mutex
	var published []string
	var batchSizes []int
	pub := hookBatchPublisher{
		fn: func(_ context.Context, records []Record) []error {
			mu.Lock()
			batchSizes = append(batchSizes, len(records))
			for _, r := range records {
				published = append(published, r.EventID)
			}
			mu.Unlock()
			return make([]error, len(records))
		},
	}
	w, err := NewRelayWorker(s, pub, RelayConfig{BatchSize: 10, MaxRetries: 3})
	if err != nil {
		t.Fatal(err)
	}
	sent, failed, err := w.drain(ctx)
	if err != nil || sent != 25 || failed != 0 {
		t.Fatalf("pipelined drain: sent=%d failed=%d err=%v", sent, failed, err)
	}
	if len(batchSizes) != 3 || batchSizes[0] != 10 || batchSizes[1] != 10 || batchSizes[2] != 5 {
		t.Fatalf("unexpected batch sizes: %v", batchSizes)
	}
	for i, id := range published {
		want := fmt.Sprintf("pipe-%02d", i)
		if id != want {
			t.Fatalf("publish order mismatch at %d: got %s want %s", i, id, want)
		}
	}
	if n, err := s.coll.CountDocuments(ctx, bson.M{"status": StatusSent, "locked_until": nil, "lease_id": nil}); err != nil || n != 25 {
		t.Fatalf("expected 25 settled SENT docs, got %d err=%v", n, err)
	}

	// 2. Partial initial batch that receives Notify() during publish drains follow-up
	// records in the same drain() call without stalling on batch 1's settle.
	for i := range 3 {
		if err := s.Insert(ctx, Record{
			EventID:   fmt.Sprintf("notify-a-%d", i),
			CreatedAt: base.Add(time.Duration(100+i) * time.Millisecond),
		}); err != nil {
			t.Fatal(err)
		}
	}
	var calls int
	notifyPub := hookBatchPublisher{
		fn: func(pCtx context.Context, records []Record) []error {
			calls++
			if calls == 1 {
				for i := range 4 {
					if err := s.Insert(pCtx, Record{
						EventID:   fmt.Sprintf("notify-b-%d", i),
						CreatedAt: base.Add(time.Duration(200+i) * time.Millisecond),
					}); err != nil {
						t.Errorf("insert follow-up: %v", err)
					}
				}
				w.Notify()
			}
			return make([]error, len(records))
		},
	}
	w, err = NewRelayWorker(s, notifyPub, RelayConfig{BatchSize: 10, MaxRetries: 3})
	if err != nil {
		t.Fatal(err)
	}
	sent, failed, err = w.drain(ctx)
	if err != nil || sent != 7 || failed != 0 || calls != 2 {
		t.Fatalf("notify-pipelined drain: sent=%d failed=%d calls=%d err=%v", sent, failed, calls, err)
	}

	// 3. If batch 1 loses its lease before background settle finishes, batch 2 still
	// settles cleanly to SENT and drain() surfaces the lost-lease error.
	for i := range 15 {
		if err := s.Insert(ctx, Record{
			EventID:   fmt.Sprintf("lost-%02d", i),
			CreatedAt: base.Add(time.Duration(300+i) * time.Millisecond),
		}); err != nil {
			t.Fatal(err)
		}
	}
	var lostCalls int
	lostPub := hookBatchPublisher{
		fn: func(pCtx context.Context, records []Record) []error {
			lostCalls++
			if lostCalls == 1 {
				// Steal lease on one record from batch 1 before background settle executes.
				_, _ = s.coll.UpdateOne(pCtx, bson.M{"_id": "lost-00"}, bson.M{"$set": bson.M{"lease_id": "stolen-owner"}})
			}
			return make([]error, len(records))
		},
	}
	w, err = NewRelayWorker(s, lostPub, RelayConfig{BatchSize: 10, MaxRetries: 3})
	if err != nil {
		t.Fatal(err)
	}
	sent, failed, err = w.drain(ctx)
	if err == nil || !strings.Contains(err.Error(), "lost lease") || sent != 5 || failed != 0 {
		t.Fatalf("expected lost-lease error with batch 2 settled (sent=5), got sent=%d failed=%d err=%v", sent, failed, err)
	}
	// All 5 records from batch 2 must be settled as SENT despite batch 1's lost lease.
	for i := 10; i < 15; i++ {
		if err := s.coll.FindOne(ctx, bson.M{"_id": fmt.Sprintf("lost-%02d", i), "status": StatusSent, "lease_id": nil}).Err(); err != nil {
			t.Fatalf("batch 2 record lost-%02d was not settled SENT: %v", i, err)
		}
	}
}

