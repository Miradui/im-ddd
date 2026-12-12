package subscriber

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/inbound"
)

const (
	ConsumerGroupName    = "cg-search-indexer"
	TopicMessageAccepted = "im.message.accepted"
	TopicMessageRecalled = "im.message.recalled"
)

// MessageConsumer subscribes to im.message.accepted and im.message.recalled to maintain the CQRS search index.
type MessageConsumer struct {
	cmd    inbound.SearchCommandUseCase
	logger *slog.Logger
}

// NewMessageConsumer constructs an inbound Kafka consumer adapter for search indexing.
func NewMessageConsumer(cmd inbound.SearchCommandUseCase, logger *slog.Logger) *MessageConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &MessageConsumer{
		cmd:    cmd,
		logger: logger,
	}
}

// HandleRecord implements kafka.HandlerFunc.
func (c *MessageConsumer) HandleRecord(ctx context.Context, rec kafka.Record) error {
	var envelope eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec.Value, &envelope); err != nil {
		c.logger.Error("search: drop malformed EventEnvelope",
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

	switch rec.Topic {
	case TopicMessageAccepted:
		return c.handleMessageAccepted(ctx, &envelope)
	case TopicMessageRecalled:
		return c.handleMessageRecalled(ctx, &envelope)
	default:
		c.logger.Debug("search: ignoring unhandled topic", slog.String("topic", rec.Topic))
		return nil
	}
}

func (c *MessageConsumer) handleMessageAccepted(ctx context.Context, envelope *eventsv1.EventEnvelope) error {
	var ev eventsv1.MessageAcceptedEvent
	if err := proto.Unmarshal(envelope.GetPayload(), &ev); err != nil {
		c.logger.Error("search: drop malformed MessageAcceptedEvent",
			slog.String("event_id", envelope.GetEventId()),
			slog.Any("error", err),
		)
		return nil
	}

	msg := ev.GetMessage()
	if msg == nil {
		return nil
	}

	var textContent, fileName string
	if payload := msg.GetPayload(); payload != nil {
		switch body := payload.GetBody().(type) {
		case *commonv1.MessagePayload_Text:
			if body.Text != nil {
				textContent = body.Text.GetContent()
			}
		case *commonv1.MessagePayload_File:
			if body.File != nil {
				fileName = body.File.GetFileName()
			}
		}
	}

	createdAtMs := msg.GetCreatedAtMs()
	if createdAtMs <= 0 {
		createdAtMs = envelope.GetOccurredAtMs()
	}

	doc := model.IndexedMessage{
		MsgID:          msg.GetMsgId(),
		ConversationID: msg.GetConversationId(),
		ConvType:       uint32(msg.GetConvType()),
		Seq:            msg.GetSeq(),
		SenderID:       msg.GetSenderId(),
		ClientMsgID:    msg.GetClientMsgId(),
		MsgType:        uint32(msg.GetMsgType()),
		TextContent:    textContent,
		FileName:       fileName,
		CreatedAtMs:    createdAtMs,
	}

	if err := c.cmd.IndexMessage(ctx, doc); err != nil {
		return fmt.Errorf("search/subscriber: index accepted msg %d: %w", doc.MsgID, err)
	}
	return nil
}

func (c *MessageConsumer) handleMessageRecalled(ctx context.Context, envelope *eventsv1.EventEnvelope) error {
	var ev eventsv1.MessageRecalledEvent
	if err := proto.Unmarshal(envelope.GetPayload(), &ev); err != nil {
		c.logger.Error("search: drop malformed MessageRecalledEvent",
			slog.String("event_id", envelope.GetEventId()),
			slog.Any("error", err),
		)
		return nil
	}
	if ev.GetMsgId() == 0 {
		return nil
	}
	if err := c.cmd.DeleteMessage(ctx, ev.GetMsgId()); err != nil {
		return fmt.Errorf("search/subscriber: delete recalled msg %d: %w", ev.GetMsgId(), err)
	}
	return nil
}
