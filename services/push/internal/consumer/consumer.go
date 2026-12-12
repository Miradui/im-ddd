package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/push/internal/adapter"
)

const (
	ConsumerGroupName = "cg-offline-push-worker"
	TopicPushOffline  = "im.push.offline"
)

// OfflinePushConsumer decodes EventEnvelope -> OfflinePushEvent records from Kafka and dispatches them via PushAdapter.
type OfflinePushConsumer struct {
	pushAdapter adapter.PushAdapter
	logger      *slog.Logger
	nowFn       func() time.Time
}

// NewOfflinePushConsumer creates a Kafka consumer handler for im.push.offline.
func NewOfflinePushConsumer(pushAdapter adapter.PushAdapter, logger *slog.Logger) *OfflinePushConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &OfflinePushConsumer{
		pushAdapter: pushAdapter,
		logger:      logger,
		nowFn:       func() time.Time { return time.Now().UTC() },
	}
}

// HandleRecord implements kafka.HandlerFunc.
func (c *OfflinePushConsumer) HandleRecord(ctx context.Context, rec kafka.Record) error {
	var envelope eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec.Value, &envelope); err != nil {
		c.logger.Error("push: drop malformed EventEnvelope",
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

	var ev eventsv1.OfflinePushEvent
	if err := proto.Unmarshal(envelope.GetPayload(), &ev); err != nil {
		c.logger.Error("push: drop malformed OfflinePushEvent",
			slog.String("event_id", envelope.GetEventId()),
			slog.Any("error", err),
		)
		return nil
	}

	if ev.GetUserId() == 0 {
		c.logger.Warn("push: drop OfflinePushEvent with zero user_id",
			slog.String("event_id", envelope.GetEventId()),
		)
		return nil
	}

	pushRec := adapter.PushRecord{
		EventID:        envelope.GetEventId(),
		UserID:         ev.GetUserId(),
		ConversationID: ev.GetConversationId(),
		MsgID:          ev.GetMsgId(),
		Title:          ev.GetTitle(),
		Body:           ev.GetBody(),
		OccurredAtMs:   envelope.GetOccurredAtMs(),
		ReceivedAtMs:   c.nowFn().UnixMilli(),
	}

	if err := c.pushAdapter.Send(ctx, pushRec); err != nil {
		return fmt.Errorf("push/consumer: dispatch push for user %d msg %d: %w", pushRec.UserID, pushRec.MsgID, err)
	}
	return nil
}
