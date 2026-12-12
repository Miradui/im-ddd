package outbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/outbox"
)

type memoryOutboxStore struct {
	mu          sync.Mutex
	order       []string
	records     map[string]*outbox.Record
	batchScopes atomic.Int32
}

func newMemoryOutboxStore() *memoryOutboxStore {
	return &memoryOutboxStore{
		records: make(map[string]*outbox.Record),
	}
}

func (s *memoryOutboxStore) WithinBatch(ctx context.Context, fn func(ctx context.Context) error) error {
	s.batchScopes.Add(1)
	return fn(ctx)
}

func (s *memoryOutboxStore) Insert(_ context.Context, rec outbox.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := rec
	copied.Status = outbox.StatusPending
	s.records[rec.EventID] = &copied
	s.order = append(s.order, rec.EventID)
	return nil
}

func (s *memoryOutboxStore) ClaimPending(_ context.Context, limit int) ([]outbox.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var out []outbox.Record
	for _, id := range s.order {
		if len(out) >= limit {
			break
		}
		rec := s.records[id]
		if rec.Status == outbox.StatusPending {
			rec.Status = outbox.StatusProcessing
			out = append(out, *rec)
		}
	}
	return out, nil
}

func (s *memoryOutboxStore) MarkSent(_ context.Context, eventID string, sentAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.records[eventID]; ok {
		rec.Status = outbox.StatusSent
		ts := sentAt
		rec.SentAt = &ts
	}
	return nil
}

func (s *memoryOutboxStore) MarkFailed(_ context.Context, eventID string, retryable bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.records[eventID]; ok {
		rec.RetryCount++
		if retryable {
			rec.Status = outbox.StatusPending
		} else {
			rec.Status = outbox.StatusFailed
		}
	}
	return nil
}

func (s *memoryOutboxStore) get(eventID string) (outbox.Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[eventID]
	if !ok {
		return outbox.Record{}, false
	}
	return *rec, true
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestRelayWorkerNotifyImmediateDeliveryAndShutdown(t *testing.T) {
	store := newMemoryOutboxStore()
	fixedNow := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)

	var pubMu sync.Mutex
	var published []string
	deliveredCh := make(chan struct{}, 2)

	pub := outbox.PublisherFunc(func(_ context.Context, rec outbox.Record) error {
		pubMu.Lock()
		published = append(published, rec.EventID)
		pubMu.Unlock()
		deliveredCh <- struct{}{}
		return nil
	})

	// Deliberately long poll interval so Notify() must be what wakes the worker quickly.
	worker, err := outbox.NewRelayWorker(store, pub, outbox.RelayConfig{
		PollInterval: 10 * time.Second,
		BatchSize:    10,
		MaxRetries:   3,
		BaseBackoff:  5 * time.Millisecond,
		Clock:        ddd.NewFixedClock(fixedNow),
		Logger:       discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewRelayWorker: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- worker.Run(ctx)
	}()

	// Allow initial empty drain to enter select wait.
	time.Sleep(15 * time.Millisecond)

	start := time.Now()
	_ = store.Insert(ctx, outbox.Record{EventID: "ev-1", Topic: "t.events", PartitionKey: "k1", EventType: "v1", Payload: []byte("p1")})
	_ = store.Insert(ctx, outbox.Record{EventID: "ev-2", Topic: "t.events", PartitionKey: "k1", EventType: "v1", Payload: []byte("p2")})
	worker.Notify()

	for i := 0; i < 2; i++ {
		select {
		case <-deliveredCh:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for Notify-triggered relay delivery")
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("expected instant wake via Notify, took %v", elapsed)
	}

	cancel()
	select {
	case runErr := <-doneCh:
		if runErr != nil {
			t.Fatalf("expected nil on graceful shutdown, got %v", runErr)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not exit gracefully on cancel")
	}

	pubMu.Lock()
	if len(published) != 2 || published[0] != "ev-1" || published[1] != "ev-2" {
		t.Fatalf("unexpected published order: %v", published)
	}
	pubMu.Unlock()

	rec1, _ := store.get("ev-1")
	if rec1.Status != outbox.StatusSent || rec1.SentAt == nil || !rec1.SentAt.Equal(fixedNow) {
		t.Fatalf("unexpected ev-1 final state: %+v", rec1)
	}
	if store.batchScopes.Load() == 0 {
		t.Fatal("expected TransactionalStore.WithinBatch to be invoked")
	}
}

func TestRelayWorkerRetryBackoffAndTerminalFailure(t *testing.T) {
	store := newMemoryOutboxStore()
	_ = store.Insert(context.Background(), outbox.Record{
		EventID:      "ev-transient",
		Topic:        "t.events",
		PartitionKey: "p1",
		EventType:    "v1",
		Payload:      []byte("retry-then-ok"),
	})
	_ = store.Insert(context.Background(), outbox.Record{
		EventID:      "ev-permanent",
		Topic:        "t.events",
		PartitionKey: "p2",
		EventType:    "v1",
		Payload:      []byte("always-fail"),
	})

	var transientAttempts atomic.Int32
	var permanentAttempts atomic.Int32

	pub := outbox.PublisherFunc(func(_ context.Context, rec outbox.Record) error {
		switch rec.EventID {
		case "ev-transient":
			if transientAttempts.Add(1) <= 2 {
				return errors.New("temporary broker outage")
			}
			return nil
		case "ev-permanent":
			permanentAttempts.Add(1)
			return errors.New("permanent serialization failure")
		default:
			return nil
		}
	})

	worker, err := outbox.NewRelayWorker(store, pub, outbox.RelayConfig{
		PollInterval: 10 * time.Millisecond,
		BatchSize:    10,
		MaxRetries:   3,
		BaseBackoff:  5 * time.Millisecond,
		MaxBackoff:   20 * time.Millisecond,
		Logger:       discardLogger(),
	})
	if err != nil {
		t.Fatalf("NewRelayWorker: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- worker.Run(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r1, _ := store.get("ev-transient")
		r2, _ := store.get("ev-permanent")
		if r1.Status == outbox.StatusSent && r2.Status == outbox.StatusFailed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	<-doneCh

	r1, _ := store.get("ev-transient")
	if r1.Status != outbox.StatusSent || r1.RetryCount != 2 {
		t.Fatalf("expected ev-transient SENT after 2 retries, got status=%d retry=%d", r1.Status, r1.RetryCount)
	}

	r2, _ := store.get("ev-permanent")
	if r2.Status != outbox.StatusFailed || r2.RetryCount != 3 {
		t.Fatalf("expected ev-permanent FAILED after 3 retries, got status=%d retry=%d", r2.Status, r2.RetryCount)
	}
	if permanentAttempts.Load() != 3 {
		t.Fatalf("expected exactly 3 publish attempts for ev-permanent, got %d", permanentAttempts.Load())
	}
}
