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

// MockRingBufferAdapter is a thread-safe fixed-capacity ring buffer PushAdapter that logs every push
// and retains the most recent records for /debug/pushes queries.
type MockRingBufferAdapter struct {
	mu       sync.RWMutex
	buf      []PushRecord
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
		capacity: capacity,
		logger:   logger,
	}
}

// Send records the push notification in the ring buffer and emits a structured log line.
func (a *MockRingBufferAdapter) Send(ctx context.Context, rec PushRecord) error {
	a.mu.Lock()
	a.buf[a.head] = rec
	a.head = (a.head + 1) % a.capacity
	if a.count < a.capacity {
		a.count++
	}
	a.mu.Unlock()

	pushDispatchedTotal.WithLabelValues("ring_buffer", "ok").Inc()
	a.logger.InfoContext(ctx, "offline push dispatched",
		slog.String("event_id", rec.EventID),
		slog.Uint64("user_id", rec.UserID),
		slog.String("conversation_id", rec.ConversationID),
		slog.Uint64("msg_id", rec.MsgID),
		slog.String("title", rec.Title),
		slog.String("body", rec.Body),
	)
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
