package mongo

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/pkg/outbox"
	"github.com/hxf/im-ddd/services/message/internal/domain/event"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

// encodeOutboxRecord serializes a domain event into an outbox.Record whose Payload is
// a Protobuf-encoded eventsv1.EventEnvelope wrapping the specific event Protobuf payload.
func encodeOutboxRecord(ctx context.Context, msg *model.Message, ev ddd.DomainEvent) (outbox.Record, error) {
	traceID := sanitizeTraceID(obs.TraceIDFromContext(ctx))
	recordTraceID := sanitizeTraceID(obs.TraceparentOrTraceID(ctx))

	var (
		rec outbox.Record
		err error
	)
	switch e := ev.(type) {
	case event.MessageAccepted:
		rec, err = encodeMessageAccepted(traceID, msg, e)
	case *event.MessageAccepted:
		rec, err = encodeMessageAccepted(traceID, msg, *e)
	case event.MessageRecalled:
		rec, err = encodeMessageRecalled(traceID, e)
	case *event.MessageRecalled:
		rec, err = encodeMessageRecalled(traceID, *e)
	default:
		return outbox.Record{}, fmt.Errorf("mongo/outbox: unsupported domain event type %T", ev)
	}
	if err != nil {
		return outbox.Record{}, err
	}
	rec.TraceID = recordTraceID

	var traceparent string
	if strings.HasPrefix(recordTraceID, "00-") {
		traceparent = recordTraceID
	}
	if err := kafka.ValidatePublishableRecord(rec.PartitionKey, rec.Payload, traceID, traceparent); err != nil {
		return outbox.Record{}, model.ErrInvalidPayload.WithMessage(
			fmt.Sprintf("serialized event exceeds broker publish limit: %v", err),
		)
	}
	return rec, nil
}

func sanitizeTraceID(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > obs.MaxTraceIDBytes {
		return ""
	}
	return raw
}

func encodeMessageAccepted(traceID string, msg *model.Message, e event.MessageAccepted) (outbox.Record, error) {
	pbPayload := &commonv1.MessagePayload{}
	if len(e.PayloadBytes) > 0 {
		if err := proto.Unmarshal(e.PayloadBytes, pbPayload); err != nil {
			return outbox.Record{}, fmt.Errorf("mongo/outbox: unmarshal message payload bytes: %w", err)
		}
	} else if msg != nil {
		pbPayload = toProtoPayload(msg.Payload())
	}

	acceptedEvent := &eventsv1.MessageAcceptedEvent{
		Message: &commonv1.MessageItem{
			MsgId:          e.MsgID,
			ConversationId: e.ConversationID,
			ConvType:       commonv1.ConversationType(e.ConvType),
			Seq:            e.Seq,
			SenderId:       e.SenderID,
			ClientMsgId:    e.ClientMsgID,
			MsgType:        commonv1.MessageType(e.MsgType),
			Payload:        pbPayload,
			Status:         commonv1.MessageStatus(e.Status),
			CreatedAtMs:    e.CreatedAt.UTC().UnixMilli(),
		},
		TargetId:       e.TargetID,
		FanoutMode:     commonv1.FanoutMode(e.FanoutMode),
		SourceDeviceId: e.SourceDeviceID,
	}

	innerBytes, err := proto.Marshal(acceptedEvent)
	if err != nil {
		return outbox.Record{}, fmt.Errorf("mongo/outbox: marshal MessageAcceptedEvent: %w", err)
	}

	envelope := &eventsv1.EventEnvelope{
		EventId:      e.EventID(),
		EventType:    event.EventTypeMessageAccepted,
		AggregateId:  e.AggregateID(),
		TraceId:      traceID,
		OccurredAtMs: e.OccurredAt().UTC().UnixMilli(),
		Payload:      innerBytes,
	}

	envBytes, err := proto.Marshal(envelope)
	if err != nil {
		return outbox.Record{}, fmt.Errorf("mongo/outbox: marshal EventEnvelope: %w", err)
	}

	return outbox.Record{
		EventID:      e.EventID(),
		Topic:        event.TopicMessageAccepted,
		PartitionKey: e.ConversationID,
		EventType:    event.EventTypeMessageAccepted,
		Payload:      envBytes,
		TraceID:      traceID,
		CreatedAt:    e.OccurredAt().UTC(),
	}, nil
}

func encodeMessageRecalled(traceID string, e event.MessageRecalled) (outbox.Record, error) {
	recalledEvent := &eventsv1.MessageRecalledEvent{
		ConversationId: e.ConversationID,
		ConvType:       commonv1.ConversationType(e.ConvType),
		TargetId:       e.TargetID,
		MsgId:          e.MsgID,
		Seq:            e.Seq,
		SenderId:       e.SenderID,
		OperatorId:     e.OperatorID,
		RecalledAtMs:   e.RecalledAt.UTC().UnixMilli(),
	}

	innerBytes, err := proto.Marshal(recalledEvent)
	if err != nil {
		return outbox.Record{}, fmt.Errorf("mongo/outbox: marshal MessageRecalledEvent: %w", err)
	}

	envelope := &eventsv1.EventEnvelope{
		EventId:      e.EventID(),
		EventType:    event.EventTypeMessageRecalled,
		AggregateId:  e.AggregateID(),
		TraceId:      traceID,
		OccurredAtMs: e.OccurredAt().UTC().UnixMilli(),
		Payload:      innerBytes,
	}

	envBytes, err := proto.Marshal(envelope)
	if err != nil {
		return outbox.Record{}, fmt.Errorf("mongo/outbox: marshal EventEnvelope: %w", err)
	}

	return outbox.Record{
		EventID:      e.EventID(),
		Topic:        event.TopicMessageRecalled,
		PartitionKey: e.ConversationID,
		EventType:    event.EventTypeMessageRecalled,
		Payload:      envBytes,
		TraceID:      traceID,
		CreatedAt:    e.OccurredAt().UTC(),
	}, nil
}
