package adapter

import (
	"context"
	"log/slog"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	// DefaultRingBufferCapacity keeps the most recent 500 push notifications for debugging and E2E inspection.
	DefaultRingBufferCapacity = 500
)

var (
	pushDispatchedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_push_dispatched_total",
		Help: "Total offline push notifications dispatched by push-svc.",
	}, []string{"adapter", "result"})
)

// MockRingBufferAdapter deduplicates pushes only while retained for /debug/pushes.
type MockRingBufferAdapter struct {
	mu       sync.RWMutex
	buf      []PushRecord
	retained map[string]struct{}
	capacity int
	head     int // next write index
	count    int // current number of valid items
	logger   *slog.Logger
}

var _ PushAdapter = (*MockRingBufferAdapter)(nil)

// NewMockRingBufferAdapter constructs a ring buffer adapter with the given capacity (defaults to 500).
func NewMockRingBufferAdapter(capacity int, logger *slog.Logger) *MockRingBufferAdapter {
	if capacity <= 0 {
		capacity = DefaultRingBufferCapacity
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &MockRingBufferAdapter{
		buf:      make([]PushRecord, capacity),
		retained: make(map[string]struct{}, capacity),
		capacity: capacity,
		logger:   logger,
	}
}

// Send records the push notification in the ring buffer and emits a structured log line.
func (a *MockRingBufferAdapter) Send(ctx context.Context, rec PushRecord) error {
	key := rec.idempotencyKey()
	a.mu.Lock()
	if _, exists := a.retained[key]; exists {
		a.mu.Unlock()
		pushDispatchedTotal.WithLabelValues("ring_buffer", "duplicate").Inc()
		return nil
	}
	if a.count == a.capacity {
		delete(a.retained, a.buf[a.head].idempotencyKey())
	} else {
		a.count++
	}
	a.retained[key] = struct{}{}
	a.buf[a.head] = rec
	a.head = (a.head + 1) % a.capacity
	a.mu.Unlock()

	pushDispatchedTotal.WithLabelValues("ring_buffer", "ok").Inc()
	a.logger.InfoContext(ctx, "offline push recorded", slog.Uint64("msg_id", rec.MsgID))
	return nil
}

// Query returns retained push records in chronological order (oldest to newest).
// If filterByUser is true, only records matching userID are returned.
func (a *MockRingBufferAdapter) Query(userID uint64, filterByUser bool) []PushRecord {
	a.mu.RLock()
	defer a.mu.RUnlock()

	out := make([]PushRecord, 0, a.count)
	if a.count == 0 {
		return out
	}

	start := (a.head - a.count + a.capacity) % a.capacity
	for i := 0; i < a.count; i++ {
		rec := a.buf[(start+i)%a.capacity]
		if filterByUser && rec.UserID != userID {
			continue
		}
		out = append(out, rec)
	}
	return out
}

// Len returns the current number of buffered records.
func (a *MockRingBufferAdapter) Len() int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.count
}
