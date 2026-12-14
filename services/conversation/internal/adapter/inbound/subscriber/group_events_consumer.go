package subscriber

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
)

const (
	GroupEventsConsumerGroupName   = "cg-conversation-group-sync"
	GroupEventsTopic               = "im.group.events"
	EventTypeGroupMemberChanged    = "im.group.member_changed.v1"
	EventTypeGroupScaleModeChanged = "im.group.scale_mode_changed.v1"
)

// GroupEventsConsumer decodes Kafka records on im.group.events and drives ConversationCommandUseCase.
type GroupEventsConsumer struct {
	cmd    inbound.ConversationCommandUseCase
	logger *slog.Logger
}

// NewGroupEventsConsumer creates a Kafka inbound handler for group lifecycle & scale-mode events.
func NewGroupEventsConsumer(cmd inbound.ConversationCommandUseCase, logger *slog.Logger) *GroupEventsConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &GroupEventsConsumer{
		cmd:    cmd,
		logger: logger,
	}
}

// HandleRecord implements kafka.HandlerFunc.
func (c *GroupEventsConsumer) HandleRecord(ctx context.Context, rec kafka.Record) error {
	var envelope eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec.Value, &envelope); err != nil {
		c.logger.Error("drop malformed EventEnvelope on im.group.events",
			slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)),
			slog.Int64("offset", rec.Offset),
			slog.Any("error", err),
		)
		return nil
	}

	if traceID := strings.TrimSpace(envelope.GetTraceId()); traceID != "" && obs.TraceIDFromContext(ctx) == "" {
		ctx = obs.WithTraceID(ctx, traceID)
	}

	eventUUID := normalizeEventUUID(envelope.GetEventId(), rec)
	eventType := strings.TrimSpace(envelope.GetEventType())

	switch eventType {
	case EventTypeGroupMemberChanged:
		var ev eventsv1.GroupMemberChangedEvent
		if err := proto.Unmarshal(envelope.GetPayload(), &ev); err != nil {
			c.logger.Error("drop malformed GroupMemberChangedEvent payload",
				slog.String("event_id", envelope.GetEventId()),
				slog.Any("error", err),
			)
			return nil
		}
		if ev.GetGroupId() == 0 {
			c.logger.Warn("ignore GroupMemberChangedEvent with zero group_id",
				slog.String("event_id", envelope.GetEventId()),
			)
			return nil
		}
		memberIDs := make([]uint64, len(ev.GetMemberIds()))
		copy(memberIDs, ev.GetMemberIds())

		cmd := inbound.HandleGroupMemberChangedCommand{
			GroupVersion:  ev.GetGroupVersion(),
			FanoutMode:    model.FanoutMode(ev.GetFanoutMode()),
			EventID:       eventUUID,
			ConsumerGroup: GroupEventsConsumerGroupName,
			GroupID:       ev.GetGroupId(),
			Action:        ev.GetAction(),
			OperatorID:    ev.GetOperatorId(),
			MemberIDs:     memberIDs,
			MemberCount:   ev.GetMemberCount(),
		}
		if err := c.cmd.HandleGroupMemberChanged(ctx, cmd); err != nil {
			return fmt.Errorf("subscriber/group_events: member_changed event_id=%s group=%d action=%s: %w",
				eventUUID, cmd.GroupID, cmd.Action, err)
		}
		return nil

	case EventTypeGroupScaleModeChanged:
		var ev eventsv1.GroupScaleModeChangedEvent
		if err := proto.Unmarshal(envelope.GetPayload(), &ev); err != nil {
			c.logger.Error("drop malformed GroupScaleModeChangedEvent payload",
				slog.String("event_id", envelope.GetEventId()),
				slog.Any("error", err),
			)
			return nil
		}
		if ev.GetGroupId() == 0 {
			c.logger.Warn("ignore GroupScaleModeChangedEvent with zero group_id",
				slog.String("event_id", envelope.GetEventId()),
			)
			return nil
		}

		cmd := inbound.HandleGroupScaleModeChangedCommand{
			GroupVersion:  ev.GetGroupVersion(),
			EventID:       eventUUID,
			ConsumerGroup: GroupEventsConsumerGroupName,
			GroupID:       ev.GetGroupId(),
			OldMode:       fromProtoFanoutMode(ev.GetOldMode()),
			NewMode:       model.FanoutMode(ev.GetNewMode()),
			MemberCount:   ev.GetMemberCount(),
		}
		if err := c.cmd.HandleGroupScaleModeChanged(ctx, cmd); err != nil {
			return fmt.Errorf("subscriber/group_events: scale_mode_changed event_id=%s group=%d new_mode=%d: %w",
				eventUUID, cmd.GroupID, cmd.NewMode, err)
		}
		return nil

	default:
		c.logger.Debug("ignore unhandled event type on im.group.events",
			slog.String("event_id", envelope.GetEventId()),
			slog.String("event_type", eventType),
		)
		return nil
	}
}
