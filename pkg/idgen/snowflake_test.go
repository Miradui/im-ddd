package idgen_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hxf/im-ddd/pkg/idgen"
)

func TestNewSnowflakeValidation(t *testing.T) {
	if _, err := idgen.NewSnowflake(idgen.MaxWorkerID + 1); !errors.Is(err, idgen.ErrInvalidWorkerID) {
		t.Fatalf("expected ErrInvalidWorkerID, got %v", err)
	}

	future := time.Now().UTC().Add(24 * time.Hour)
	if _, err := idgen.NewSnowflake(1, idgen.WithEpoch(future)); !errors.Is(err, idgen.ErrInvalidEpoch) {
		t.Fatalf("expected ErrInvalidEpoch, got %v", err)
	}

	gen, err := idgen.NewSnowflake(idgen.MaxWorkerID)
	if err != nil {
		t.Fatalf("unexpected error for max worker ID: %v", err)
	}
	id, err := gen.NextID()
	if err != nil {
		t.Fatalf("NextID failed: %v", err)
	}
	parts := gen.Parse(id)
	if parts.WorkerID != idgen.MaxWorkerID {
		t.Fatalf("expected parsed workerID %d, got %d", idgen.MaxWorkerID, parts.WorkerID)
	}
}

func TestSnowflakeMonotonicSingleGoroutine(t *testing.T) {
	customEpoch := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	gen, err := idgen.NewSnowflake(42, idgen.WithEpoch(customEpoch))
	if err != nil {
		t.Fatalf("NewSnowflake failed: %v", err)
	}

	const count = 20000
	var prev uint64
	for i := 0; i < count; i++ {
		id, err := gen.NextID()
		if err != nil {
			t.Fatalf("NextID failed at %d: %v", i, err)
		}
		if id <= prev {
			t.Fatalf("ID not strictly increasing at %d: prev=%d curr=%d", i, prev, id)
		}
		if i == 0 {
			parts := gen.Parse(id)
			if parts.WorkerID != 42 {
				t.Fatalf("expected workerID 42, got %d", parts.WorkerID)
			}
			if parts.TimestampMs < customEpoch.UnixMilli() {
				t.Fatalf("parsed timestamp %d before epoch %d", parts.TimestampMs, customEpoch.UnixMilli())
			}
		}
		prev = id
	}
}

func TestSnowflakeConcurrent100KZeroDuplicatesAndMonotonic(t *testing.T) {
	gen, err := idgen.NewSnowflake(7)
	if err != nil {
		t.Fatalf("NewSnowflake failed: %v", err)
	}

	const (
		goroutines = 16
		perWorker  = 6250 // 16 * 6250 = 100,000 IDs
		total      = goroutines * perWorker
	)

	results := make([][]uint64, goroutines)
	errCh := make(chan error, goroutines)

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		g := g
		results[g] = make([]uint64, perWorker)
		go func() {
			defer wg.Done()
			var prev uint64
			for i := 0; i < perWorker; i++ {
				id, err := gen.NextID()
				if err != nil {
					errCh <- err
					return
				}
				// Each goroutine must observe strictly increasing IDs over its own calls.
				if id <= prev {
					errCh <- errors.New("non-monotonic ID observed within goroutine")
					return
				}
				prev = id
				results[g][i] = id
			}
		}()
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent generation error: %v", err)
	}

	seen := make(map[uint64]struct{}, total)
	for g := 0; g < goroutines; g++ {
		for _, id := range results[g] {
			if id == 0 {
				t.Fatal("generated zero ID")
			}
			if _, dup := seen[id]; dup {
				t.Fatalf("duplicate ID detected: %d", id)
			}
			seen[id] = struct{}{}
		}
	}

	if len(seen) != total {
		t.Fatalf("expected %d unique IDs, got %d", total, len(seen))
	}
}

func TestSnowflakeClockRollbackProtection(t *testing.T) {
	epoch := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	baseMs := epoch.Add(10 * time.Second).UnixMilli()

	// Case 1: Large rollback beyond tolerance fails immediately.
	var clockMs atomic.Int64
	clockMs.Store(baseMs)
	gen, err := idgen.NewSnowflake(
		1,
		idgen.WithEpoch(epoch),
		idgen.WithMaxClockBackward(10*time.Millisecond),
		idgen.WithNowFunc(func() time.Time {
			return time.UnixMilli(clockMs.Load()).UTC()
		}),
	)
	if err != nil {
		t.Fatalf("NewSnowflake failed: %v", err)
	}

	first, err := gen.NextID()
	if err != nil {
		t.Fatalf("first NextID failed: %v", err)
	}

	clockMs.Store(baseMs - 100) // 100ms rollback > 10ms tolerance
	if _, err := gen.NextID(); !errors.Is(err, idgen.ErrClockMovedBackwards) {
		t.Fatalf("expected ErrClockMovedBackwards, got %v", err)
	}

	// Case 2: Small rollback within tolerance waits until clock catches up and preserves monotonicity.
	clockMs.Store(baseMs - 5) // 5ms rollback <= 10ms tolerance
	go func() {
		time.Sleep(5 * time.Millisecond)
		clockMs.Store(baseMs + 1)
	}()

	second, err := gen.NextID()
	if err != nil {
		t.Fatalf("expected recovery after small rollback, got error: %v", err)
	}
	if second <= first {
		t.Fatalf("expected monotonic ID after rollback recovery: first=%d second=%d", first, second)
	}
}
