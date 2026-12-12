package subscriber

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
)

const (
	ConsumerGroupName        = "cg-conversation-updater"
	MessageAcceptedTopic     = "im.message.accepted"
	MessageRecalledTopic     = "im.message.recalled"
	EventTypeMessageAccepted = "im.message.accepted.v1"
	EventTypeMessageRecalled = "im.message.recalled.v1"
)

// MessageAcceptedConsumer decodes Kafka records on im.message.accepted and im.message.recalled
// under consumer group cg-conversation-updater and drives ConversationCommandUseCase.
type MessageAcceptedConsumer struct {
	cmd    inbound.ConversationCommandUseCase
	logger *slog.Logger
}

// NewMessageAcceptedConsumer creates a Kafka inbound handler for message accepted & recalled events.
func NewMessageAcceptedConsumer(cmd inbound.ConversationCommandUseCase, logger *slog.Logger) *MessageAcceptedConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &MessageAcceptedConsumer{
		cmd:    cmd,
		logger: logger,
	}
}

// HandleRecord implements kafka.HandlerFunc.
func (c *MessageAcceptedConsumer) HandleRecord(ctx context.Context, rec kafka.Record) error {
	var envelope eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec.Value, &envelope); err != nil {
		c.logger.Error("drop malformed EventEnvelope on conversation updater consumer",
			slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)),
			slog.Int64("offset", rec.Offset),
			slog.Any("error", err),
		)
		// Malformed poison record should not stall the partition forever.
		return nil
	}

	if traceID := strings.TrimSpace(envelope.GetTraceId()); traceID != "" && obs.TraceIDFromContext(ctx) == "" {
		ctx = obs.WithTraceID(ctx, traceID)
	}

	eventUUID := normalizeEventUUID(envelope.GetEventId(), rec)
	eventType := strings.TrimSpace(envelope.GetEventType())

	switch {
	case rec.Topic == MessageRecalledTopic || eventType == EventTypeMessageRecalled:
		return c.handleMessageRecalled(ctx, &envelope, eventUUID)
	case rec.Topic == MessageAcceptedTopic || eventType == EventTypeMessageAccepted || (rec.Topic == "" && eventType == ""):
		return c.handleMessageAccepted(ctx, &envelope, eventUUID)
	default:
		c.logger.Debug("ignore unhandled event on conversation updater consumer",
			slog.String("topic", rec.Topic),
			slog.String("event_id", envelope.GetEventId()),
			slog.String("event_type", eventType),
		)
		return nil
	}
}

func (c *MessageAcceptedConsumer) handleMessageAccepted(
	ctx context.Context,
	envelope *eventsv1.EventEnvelope,
	eventUUID string,
) error {
	var accepted eventsv1.MessageAcceptedEvent
	if err := proto.Unmarshal(envelope.GetPayload(), &accepted); err != nil {
		c.logger.Error("drop malformed MessageAcceptedEvent payload",
			slog.String("event_id", envelope.GetEventId()),
			slog.Any("error", err),
		)
		return nil
	}

	msg := accepted.GetMessage()
	if msg == nil {
		c.logger.Warn("ignore MessageAcceptedEvent with nil message",
			slog.String("event_id", envelope.GetEventId()),
		)
		return nil
	}

	var sentAt time.Time
	if msg.GetCreatedAtMs() > 0 {
		sentAt = time.UnixMilli(msg.GetCreatedAtMs()).UTC()
	} else if envelope.GetOccurredAtMs() > 0 {
		sentAt = time.UnixMilli(envelope.GetOccurredAtMs()).UTC()
	}

	cmd := inbound.HandleMessageAcceptedCommand{
		EventID:        eventUUID,
		ConsumerGroup:  ConsumerGroupName,
		ConversationID: msg.GetConversationId(),
		ConvType:       fromProtoConvType(msg.GetConvType()),
		FanoutMode:     fromProtoFanoutMode(accepted.GetFanoutMode()),
		SenderID:       msg.GetSenderId(),
		TargetID:       accepted.GetTargetId(),
		MsgID:          msg.GetMsgId(),
		Seq:            msg.GetSeq(),
		Preview:        extractPreview(msg),
		SentAt:         sentAt,
	}

	if err := c.cmd.HandleMessageAccepted(ctx, cmd); err != nil {
		return fmt.Errorf("subscriber/message_accepted: event_id=%s conv=%s seq=%d: %w",
			eventUUID, cmd.ConversationID, cmd.Seq, err)
	}
	return nil
}

func (c *MessageAcceptedConsumer) handleMessageRecalled(
	ctx context.Context,
	envelope *eventsv1.EventEnvelope,
	eventUUID string,
) error {
	var recalled eventsv1.MessageRecalledEvent
	if err := proto.Unmarshal(envelope.GetPayload(), &recalled); err != nil {
		c.logger.Error("drop malformed MessageRecalledEvent payload",
			slog.String("event_id", envelope.GetEventId()),
			slog.Any("error", err),
		)
		return nil
	}

	if strings.TrimSpace(recalled.GetConversationId()) == "" || recalled.GetMsgId() == 0 {
		c.logger.Warn("ignore MessageRecalledEvent with empty conversation_id or zero msg_id",
			slog.String("event_id", envelope.GetEventId()),
			slog.String("conversation_id", recalled.GetConversationId()),
			slog.Uint64("msg_id", recalled.GetMsgId()),
		)
		return nil
	}

	var recalledAt time.Time
	if recalled.GetRecalledAtMs() > 0 {
		recalledAt = time.UnixMilli(recalled.GetRecalledAtMs()).UTC()
	} else if envelope.GetOccurredAtMs() > 0 {
		recalledAt = time.UnixMilli(envelope.GetOccurredAtMs()).UTC()
	}

	cmd := inbound.HandleMessageRecalledCommand{
		EventID:        eventUUID,
		ConsumerGroup:  ConsumerGroupName,
		ConversationID: recalled.GetConversationId(),
		ConvType:       fromProtoConvType(recalled.GetConvType()),
		TargetID:       recalled.GetTargetId(),
		MsgID:          recalled.GetMsgId(),
		Seq:            recalled.GetSeq(),
		SenderID:       recalled.GetSenderId(),
		OperatorID:     recalled.GetOperatorId(),
		RecalledAt:     recalledAt,
	}

	if err := c.cmd.HandleMessageRecalled(ctx, cmd); err != nil {
		return fmt.Errorf("subscriber/message_recalled: event_id=%s conv=%s msg_id=%d: %w",
			eventUUID, cmd.ConversationID, cmd.MsgID, err)
	}
	return nil
}

func normalizeEventUUID(raw string, rec kafka.Record) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		fallback := fmt.Sprintf("%s:%d:%d", rec.Topic, rec.Partition, rec.Offset)
		return uuid.NewSHA1(uuid.NameSpaceOID, []byte(fallback)).String()
	}
	if parsed, err := uuid.Parse(trimmed); err == nil {
		return parsed.String()
	}
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(trimmed)).String()
}

func fromProtoConvType(t commonv1.ConversationType) model.ConversationType {
	switch t {
	case commonv1.ConversationType_CONVERSATION_TYPE_SINGLE:
		return model.ConversationTypeSingle
	case commonv1.ConversationType_CONVERSATION_TYPE_GROUP:
		return model.ConversationTypeGroup
	default:
		return model.ConversationTypeUnspecified
	}
}

func fromProtoFanoutMode(m commonv1.FanoutMode) model.FanoutMode {
	switch m {
	case commonv1.FanoutMode_FANOUT_MODE_READ:
		return model.FanoutModeRead
	default:
		return model.FanoutModeWrite
	}
}

func extractPreview(msg *commonv1.MessageItem) string {
	if msg == nil {
		return ""
	}
	payload := msg.GetPayload()
	if payload != nil {
		switch body := payload.GetBody().(type) {
		case *commonv1.MessagePayload_Text:
			if body.Text != nil {
				return body.Text.GetContent()
			}
		case *commonv1.MessagePayload_Image:
			return "[图片]"
		case *commonv1.MessagePayload_Voice:
			return "[语音]"
		case *commonv1.MessagePayload_File:
			if body.File != nil && strings.TrimSpace(body.File.GetFileName()) != "" {
				return "[文件] " + strings.TrimSpace(body.File.GetFileName())
			}
			return "[文件]"
		case *commonv1.MessagePayload_System:
			return "[系统消息]"
		}
	}

	switch msg.GetMsgType() {
	case commonv1.MessageType_MESSAGE_TYPE_IMAGE:
		return "[图片]"
	case commonv1.MessageType_MESSAGE_TYPE_VOICE:
		return "[语音]"
	case commonv1.MessageType_MESSAGE_TYPE_FILE:
		return "[文件]"
	case commonv1.MessageType_MESSAGE_TYPE_SYSTEM:
		return "[系统消息]"
	default:
		return ""
	}
}
