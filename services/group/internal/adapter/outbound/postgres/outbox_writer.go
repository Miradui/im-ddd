package postgres

import (
	"context"
	"fmt"
	"strconv"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/pkg/outbox"
	"github.com/hxf/im-ddd/services/group/internal/domain/event"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/outbound"
)

// OutboxWriter serializes Group domain events as Protobuf EventEnvelopes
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
			return fmt.Errorf("group/outbox: insert event %s: %w", rec.EventID, err)
		}
	}
	return nil
}

func encodeDomainEvent(ev ddd.DomainEvent, traceID string) (outbox.Record, error) {
	switch e := ev.(type) {
	case event.GroupMemberChangedDomainEvent:
		inner := &eventsv1.GroupMemberChangedEvent{
			GroupId:      e.GroupID,
			Action:       e.Action,
			OperatorId:   e.OperatorID,
			MemberIds:    e.MemberIDs,
			MemberCount:  e.MemberCount,
			GroupVersion: e.GroupVersion,
			FanoutMode:   commonv1.FanoutMode(e.FanoutMode),
		}
		return wrapEnvelope(e.BaseEvent, event.GroupMemberChangedType, strconv.FormatUint(e.GroupID, 10), traceID, inner)

	case event.GroupScaleModeChangedDomainEvent:
		inner := &eventsv1.GroupScaleModeChangedEvent{
			GroupId:      e.GroupID,
			OldMode:      commonv1.FanoutMode(e.OldMode),
			NewMode:      commonv1.FanoutMode(e.NewMode),
			MemberCount:  e.MemberCount,
			GroupVersion: e.GroupVersion,
		}
		return wrapEnvelope(e.BaseEvent, event.GroupScaleModeChangedType, strconv.FormatUint(e.GroupID, 10), traceID, inner)

	default:
		return outbox.Record{}, fmt.Errorf("group/outbox: unsupported domain event type %T", ev)
	}
}

func wrapEnvelope(
	base ddd.BaseEvent,
	eventType string,
	partitionKey string,
	traceID string,
	inner proto.Message,
) (outbox.Record, error) {
	innerBytes, err := proto.Marshal(inner)
	if err != nil {
		return outbox.Record{}, fmt.Errorf("group/outbox: marshal %s: %w", eventType, err)
	}

	envelope := &eventsv1.EventEnvelope{
		EventId:      base.EventID(),
		EventType:    eventType,
		AggregateId:  base.AggregateID(),
		TraceId:      traceID,
		OccurredAtMs: base.OccurredAt().UTC().UnixMilli(),
		Payload:      innerBytes,
	}
	envelopeBytes, err := proto.Marshal(envelope)
	if err != nil {
		return outbox.Record{}, fmt.Errorf("group/outbox: marshal EventEnvelope: %w", err)
	}

	return outbox.Record{
		EventID:      base.EventID(),
		Topic:        event.GroupEventsTopic,
		PartitionKey: partitionKey,
		EventType:    eventType,
		Payload:      envelopeBytes,
		TraceID:      traceID,
		CreatedAt:    base.OccurredAt().UTC(),
	}, nil
}
