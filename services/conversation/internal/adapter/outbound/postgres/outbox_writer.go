package postgres

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/pkg/outbox"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/event"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
)

// OutboxWriter serializes Conversation domain events as Protobuf EventEnvelopes
// and writes them into PostgreSQL outbox_events within the active transaction.
type OutboxWriter struct {
	store outbox.Store
}

var _ outbound.OutboxWriter = (*OutboxWriter)(nil)

// NewOutboxWriter constructs an OutboxWriter backed by outbox.Store.
func NewOutboxWriter(store outbox.Store) *OutboxWriter {
	return &OutboxWriter{store: store}
}

func (w *OutboxWriter) SaveEvents(ctx context.Context, events []ddd.DomainEvent) error {
	traceID := obs.TraceIDFromContext(ctx)
	recordTraceID := obs.TraceparentOrTraceID(ctx)
	for _, ev := range events {
		rec, err := encodeDomainEvent(ev, traceID)
		if err != nil {
			return err
		}
		if recordTraceID != "" {
			rec.TraceID = recordTraceID
		}
		if err := w.store.Insert(ctx, rec); err != nil {
			return fmt.Errorf("conversation/outbox: insert event %s: %w", rec.EventID, err)
		}
	}
	return nil
}

func encodeDomainEvent(ev ddd.DomainEvent, traceID string) (outbox.Record, error) {
	switch e := ev.(type) {
	case event.ConversationReadDomainEvent:
		inner := &eventsv1.ConversationReadEvent{
			UserId:         e.UserID,
			ConversationId: e.ConversationID,
			ConvType:       commonv1.ConversationType(e.ConvType),
			PeerId:         e.PeerID,
			ReadSeq:        e.ReadSeq,
			SourceDeviceId: e.SourceDeviceID,
			ReadAtMs:       e.ReadAt.UTC().UnixMilli(),
		}
		innerBytes, err := proto.Marshal(inner)
		if err != nil {
			return outbox.Record{}, fmt.Errorf("conversation/outbox: marshal ConversationReadEvent: %w", err)
		}

		envelope := &eventsv1.EventEnvelope{
			EventId:      e.EventID(),
			EventType:    event.ConversationReadEventType,
			AggregateId:  e.AggregateID(),
			TraceId:      traceID,
			OccurredAtMs: e.OccurredAt().UTC().UnixMilli(),
			Payload:      innerBytes,
		}
		envelopeBytes, err := proto.Marshal(envelope)
		if err != nil {
			return outbox.Record{}, fmt.Errorf("conversation/outbox: marshal EventEnvelope: %w", err)
		}

		return outbox.Record{
			EventID:      e.EventID(),
			Topic:        event.ConversationReadTopic,
			PartitionKey: e.ConversationID,
			EventType:    event.ConversationReadEventType,
			Payload:      envelopeBytes,
			TraceID:      traceID,
			CreatedAt:    e.OccurredAt().UTC(),
		}, nil
	default:
		return outbox.Record{}, fmt.Errorf("conversation/outbox: unsupported domain event type %T", ev)
	}
}
