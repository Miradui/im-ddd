package postgres

import (
	"context"
	"fmt"
	"strconv"

	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/pkg/outbox"
	"github.com/hxf/im-ddd/services/relation/internal/domain/event"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/port/outbound"
)

// OutboxWriter serializes Relationship domain events into Protobuf EventEnvelopes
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
			return fmt.Errorf("relation/outbox: insert event %s: %w", rec.EventID, err)
		}
	}
	return nil
}

func encodeDomainEvent(ev ddd.DomainEvent, traceID string) (outbox.Record, error) {
	switch e := ev.(type) {
	case event.RelationChangedDomainEvent:
		inner := &eventsv1.RelationChangedEvent{
			Action:     e.Action,
			FromUserId: e.FromUserID,
			ToUserId:   e.ToUserID,
			Message:    e.Message,
		}
		innerBytes, err := proto.Marshal(inner)
		if err != nil {
			return outbox.Record{}, fmt.Errorf("relation/outbox: marshal RelationChangedEvent: %w", err)
		}

		envelope := &eventsv1.EventEnvelope{
			EventId:      e.EventID(),
			EventType:    event.RelationChangedEventType,
			AggregateId:  e.AggregateID(),
			TraceId:      traceID,
			OccurredAtMs: e.OccurredAt().UTC().UnixMilli(),
			Payload:      innerBytes,
		}
		envelopeBytes, err := proto.Marshal(envelope)
		if err != nil {
			return outbox.Record{}, fmt.Errorf("relation/outbox: marshal EventEnvelope: %w", err)
		}

		return outbox.Record{
			EventID:      e.EventID(),
			Topic:        event.RelationEventsTopic,
			PartitionKey: strconv.FormatUint(e.TargetUserID, 10),
			EventType:    event.RelationChangedEventType,
			Payload:      envelopeBytes,
			TraceID:      traceID,
			CreatedAt:    e.OccurredAt().UTC(),
		}, nil
	default:
		return outbox.Record{}, fmt.Errorf("relation/outbox: unsupported domain event type %T", ev)
	}
}
