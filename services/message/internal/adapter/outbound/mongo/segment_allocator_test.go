package mongo

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

func gatherCounterValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			match := true
			for k, v := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					match = false
					break
				}
			}
			if match {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

type fakeMaxSeqLoader struct {
	mu      sync.Mutex
	maxSeqs map[string]uint64
	calls   map[string]int
}

func newFakeMaxSeqLoader(seed map[string]uint64) *fakeMaxSeqLoader {
	cp := make(map[string]uint64, len(seed))
	for k, v := range seed {
		cp[k] = v
	}
	return &fakeMaxSeqLoader{
		maxSeqs: cp,
		calls:   make(map[string]int),
	}
}

func (l *fakeMaxSeqLoader) MaxSeq(_ context.Context, convID string) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls[convID]++
	return l.maxSeqs[convID], nil
}

// memorySegmentStore simulates MongoSegmentStore's atomic per-conversation segment allocation
// including cold-start seeding from MaxSeqLoader.
type memorySegmentStore struct {
	mu          sync.Mutex
	watermarks  map[string]uint64
	loader      MaxSeqLoader
	allocCalls  atomic.Int64
	delay       time.Duration
	onAllocate  func(convID string, callNum int64) error
	perConvCall map[string]int
}

func newMemorySegmentStore(loader MaxSeqLoader) *memorySegmentStore {
	return &memorySegmentStore{
		watermarks:  make(map[string]uint64),
		loader:      loader,
		perConvCall: make(map[string]int),
	}
}

func (s *memorySegmentStore) AllocateSegment(ctx context.Context, convID string, step uint64) (SegmentRange, error) {
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return SegmentRange{}, ctx.Err()
		}
	}

	callNum := s.allocCalls.Add(1)
	if s.onAllocate != nil {
		if err := s.onAllocate(convID, callNum); err != nil {
			return SegmentRange{}, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	cur, exists := s.watermarks[convID]
	if !exists && s.loader != nil {
		base, err := s.loader.MaxSeq(ctx, convID)
		if err != nil {
			return SegmentRange{}, err
		}
		cur = base
	}
	nextMax := cur + step
	s.watermarks[convID] = nextMax
	s.perConvCall[convID]++
	return SegmentRange{Start: cur + 1, End: nextMax}, nil
}

func TestSegmentAllocator_Concurrent64GoroutinesContiguousUnique(t *testing.T) {
	store := newMemorySegmentStore(nil)
	store.delay = 200 * time.Microsecond // exercise concurrent contention across segment boundaries

	const (
		step         uint64 = 16
		goroutines          = 64
		perGoroutine        = 25
		total               = goroutines * perGoroutine
	)

	alloc := NewSegmentAllocator(store, step, nil)
	convID, err := model.ParseConversationID("c2c:1001_1002")
	if err != nil {
		t.Fatalf("ParseConversationID: %v", err)
	}

	results := make([]uint64, total)
	errs := make([]error, goroutines)

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(gid int) {
			defer wg.Done()
			baseIdx := gid * perGoroutine
			for i := 0; i < perGoroutine; i++ {
				seq, seqErr := alloc.NextSeq(context.Background(), convID)
				if seqErr != nil {
					errs[gid] = seqErr
					return
				}
				results[baseIdx+i] = seq
			}
		}(g)
	}
	wg.Wait()
	alloc.WaitPrefetch()

	for i, e := range errs {
		if e != nil {
			t.Fatalf("goroutine %d failed: %v", i, e)
		}
	}

	sort.Slice(results, func(i, j int) bool { return results[i] < results[j] })
	for i := 0; i < total; i++ {
		want := uint64(i + 1)
		if results[i] != want {
			t.Fatalf("index %d: got seq=%d, want %d (duplicate or gap)", i, results[i], want)
		}
	}
}

func TestSegmentAllocator_PrefetchAt80PercentAndSeamlessHandover(t *testing.T) {
	prefetchStarted := make(chan struct{}, 4)
	store := newMemorySegmentStore(nil)
	store.onAllocate = func(_ string, callNum int64) error {
		if callNum == 2 {
			prefetchStarted <- struct{}{}
		}
		return nil
	}

	const step uint64 = 10
	alloc := NewSegmentAllocator(store, step, nil)
	convID, err := model.ParseConversationID("c2c:2001_2002")
	if err != nil {
		t.Fatalf("ParseConversationID: %v", err)
	}

	syncBefore := gatherCounterValue(t, "im_msg_seq_segment_allocations_total", map[string]string{"mode": "sync"})
	prefetchBefore := gatherCounterValue(t, "im_msg_seq_segment_allocations_total", map[string]string{"mode": "prefetch"})

	// Calls 1..7 should consume from initial sync segment [1..10] without triggering prefetch.
	for i := uint64(1); i <= 7; i++ {
		seq, err := alloc.NextSeq(context.Background(), convID)
		if err != nil {
			t.Fatalf("NextSeq(%d): %v", i, err)
		}
		if seq != i {
			t.Fatalf("call %d: got %d, want %d", i, seq, i)
		}
	}
	if got := store.allocCalls.Load(); got != 1 {
		t.Fatalf("before 80%% threshold: expected 1 store call, got %d", got)
	}

	// Call 8 consumes 8/10 (80% consumed, 20% remaining) -> must trigger async prefetch.
	seq8, err := alloc.NextSeq(context.Background(), convID)
	if err != nil || seq8 != 8 {
		t.Fatalf("call 8: got (%d, %v), want (8, nil)", seq8, err)
	}

	select {
	case <-prefetchStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background prefetch at 80% consumption")
	}
	alloc.WaitPrefetch()

	if got := store.allocCalls.Load(); got != 2 {
		t.Fatalf("after 80%% prefetch: expected 2 store calls, got %d", got)
	}

	// Calls 9..17 must seamlessly cross from [1..10] into prefetched [11..20] without a sync store call.
	for i := uint64(9); i <= 17; i++ {
		seq, err := alloc.NextSeq(context.Background(), convID)
		if err != nil {
			t.Fatalf("NextSeq(%d): %v", i, err)
		}
		if seq != i {
			t.Fatalf("call %d: got %d, want %d", i, seq, i)
		}
	}
	if got := store.allocCalls.Load(); got != 2 {
		t.Fatalf("during seamless handover to prefetched buffer: expected still 2 store calls, got %d", got)
	}

	syncDelta := gatherCounterValue(t, "im_msg_seq_segment_allocations_total", map[string]string{"mode": "sync"}) - syncBefore
	prefetchDelta := gatherCounterValue(t, "im_msg_seq_segment_allocations_total", map[string]string{"mode": "prefetch"}) - prefetchBefore
	if syncDelta != 1 {
		t.Fatalf("expected 1 sync allocation metric increment, got %v", syncDelta)
	}
	if prefetchDelta != 1 {
		t.Fatalf("expected 1 prefetch allocation metric increment, got %v", prefetchDelta)
	}
}

func TestSegmentAllocator_ColdStartSeedsFromMaxSeq(t *testing.T) {
	loader := newFakeMaxSeqLoader(map[string]uint64{
		"c2c:3001_3002": 42,
	})
	store := newMemorySegmentStore(loader)
	alloc := NewSegmentAllocator(store, 10, nil)
	convID, err := model.ParseConversationID("c2c:3001_3002")
	if err != nil {
		t.Fatalf("ParseConversationID: %v", err)
	}

	for want := uint64(43); want <= 55; want++ {
		got, err := alloc.NextSeq(context.Background(), convID)
		if err != nil {
			t.Fatalf("NextSeq want %d: %v", want, err)
		}
		if got != want {
			t.Fatalf("cold-start seq mismatch: got %d, want %d", got, want)
		}
	}
	alloc.WaitPrefetch()

	loader.mu.Lock()
	loaderCalls := loader.calls["c2c:3001_3002"]
	loader.mu.Unlock()
	if loaderCalls != 1 {
		t.Fatalf("expected MaxSeqLoader called once on cold start, got %d", loaderCalls)
	}
}

func TestSegmentAllocator_MultipleConversationsIsolated(t *testing.T) {
	loader := newFakeMaxSeqLoader(map[string]uint64{
		"c2c:1_2": 0,
		"c2c:3_4": 100,
		"grp:900": 500,
	})
	store := newMemorySegmentStore(loader)
	alloc := NewSegmentAllocator(store, 5, nil)

	convs := []struct {
		raw   string
		start uint64
	}{
		{raw: "c2c:1_2", start: 1},
		{raw: "c2c:3_4", start: 101},
		{raw: "grp:900", start: 501},
	}

	var wg sync.WaitGroup
	for _, tc := range convs {
		tc := tc
		wg.Add(1)
		go func() {
			defer wg.Done()
			cid, err := model.ParseConversationID(tc.raw)
			if err != nil {
				t.Errorf("ParseConversationID(%s): %v", tc.raw, err)
				return
			}
			for i := uint64(0); i < 12; i++ {
				got, err := alloc.NextSeq(context.Background(), cid)
				if err != nil {
					t.Errorf("%s call %d: %v", tc.raw, i, err)
					return
				}
				if want := tc.start + i; got != want {
					t.Errorf("%s call %d: got %d, want %d", tc.raw, i, got, want)
					return
				}
			}
		}()
	}
	wg.Wait()
	alloc.WaitPrefetch()
}

func TestSegmentAllocator_PrefetchFailureFallsBackGracefully(t *testing.T) {
	var failSecond atomic.Bool
	failSecond.Store(true)

	store := newMemorySegmentStore(nil)
	store.onAllocate = func(_ string, callNum int64) error {
		if callNum == 2 && failSecond.CompareAndSwap(true, false) {
			return errors.New("transient mongo timeout")
		}
		return nil
	}

	alloc := NewSegmentAllocator(store, 5, nil)
	convID, err := model.ParseConversationID("c2c:5001_5002")
	if err != nil {
		t.Fatalf("ParseConversationID: %v", err)
	}

	for want := uint64(1); want <= 10; want++ {
		got, err := alloc.NextSeq(context.Background(), convID)
		if err != nil {
			t.Fatalf("NextSeq want %d: %v", want, err)
		}
		if got != want {
			t.Fatalf("got %d, want %d", got, want)
		}
		if want == 4 {
			alloc.WaitPrefetch()
		}
	}
	alloc.WaitPrefetch()
}
