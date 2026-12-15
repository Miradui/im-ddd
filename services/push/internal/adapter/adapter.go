package adapter

import (
	"context"
	"fmt"
)

// PushRecord represents a dispatched offline push notification.
type PushRecord struct {
	EventID        string `json:"event_id"`
	UserID         uint64 `json:"user_id"`
	ConversationID string `json:"conversation_id"`
	MsgID          uint64 `json:"msg_id"`
	Title          string `json:"title"`
	Body           string `json:"body"`
	OccurredAtMs   int64  `json:"occurred_at_ms"`
	ReceivedAtMs   int64  `json:"received_at_ms"`
}

// Older delivery workers generated a fresh event ID on every publish attempt.
func (r PushRecord) idempotencyKey() string {
	return fmt.Sprintf("im.push.offline:%d:%d", r.MsgID, r.UserID)
}

// PushAdapter delivers an offline push notification to a concrete channel (ring buffer, webhook, APNs/FCM, etc.).
type PushAdapter interface {
	Send(ctx context.Context, rec PushRecord) error
}

// MultiAdapter fans out a PushRecord to multiple PushAdapters in order.
type MultiAdapter struct {
	adapters []PushAdapter
}

// NewMultiAdapter creates a PushAdapter that invokes every non-nil adapter in adapters.
func NewMultiAdapter(adapters ...PushAdapter) *MultiAdapter {
	filtered := make([]PushAdapter, 0, len(adapters))
	for _, a := range adapters {
		if a != nil {
			filtered = append(filtered, a)
		}
	}
	return &MultiAdapter{adapters: filtered}
}

// Send dispatches rec to all configured adapters.
func (m *MultiAdapter) Send(ctx context.Context, rec PushRecord) error {
	for _, a := range m.adapters {
		if err := a.Send(ctx, rec); err != nil {
			return err
		}
	}
	return nil
}
