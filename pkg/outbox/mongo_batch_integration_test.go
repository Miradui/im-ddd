//go:build integration

package outbox

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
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
