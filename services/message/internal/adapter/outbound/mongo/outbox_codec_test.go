package mongo

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/message/internal/domain/event"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

func TestEncodeOutboxRecord_MessageAcceptedAndRecalled(t *testing.T) {
	ctx := obs.WithTraceID(context.Background(), "trace-abc-123")
	now := time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC)

	convID, err := model.NewSingleConversationID(1001, 1002)
	if err != nil {
		t.Fatalf("NewSingleConversationID: %v", err)
	}

	pbPayload := &commonv1.MessagePayload{
		Body: &commonv1.MessagePayload_Text{
			Text: &commonv1.TextBody{
				Content:          "hello outbox",
				MentionedUserIds: []uint64{1002},
			},
		},
		Ext: map[string]string{"k": "v"},
	}
	payloadBytes, err := proto.Marshal(pbPayload)
	if err != nil {
		t.Fatalf("proto.Marshal payload: %v", err)
	}

	msg, err := model.NewMessage(model.NewMessageParams{
		MsgID:          7283910421889024001,
		ConversationID: convID,
		ConvType:       model.ConvTypeSingle,
		TargetID:       1002,
		Seq:            42,
		SenderID:       1001,
		ClientMsgID:    "01J8X-test",
		MsgType:        model.MsgTypeText,
		Payload: model.MessagePayload{
			Text: &model.TextBody{Content: "hello outbox", MentionedUserIDs: []uint64{1002}},
			Ext:  map[string]string{"k": "v"},
		},
		PayloadBytes:   payloadBytes,
		FanoutMode:     model.FanoutModeWrite,
		SourceDeviceID: "web-1",
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("NewMessage: %v", err)
	}

	// Verify MessageAccepted encoding.
	events := msg.PullEvents()
	if len(events) != 1 {
		t.Fatalf("expected 1 accepted event, got %d", len(events))
	}
	rec, err := encodeOutboxRecord(ctx, msg, events[0])
	if err != nil {
		t.Fatalf("encodeOutboxRecord accepted: %v", err)
	}
	if rec.Topic != event.TopicMessageAccepted {
		t.Fatalf("expected topic %q, got %q", event.TopicMessageAccepted, rec.Topic)
	}
	if rec.PartitionKey != "c2c:1001_1002" {
		t.Fatalf("expected partition_key c2c:1001_1002, got %q", rec.PartitionKey)
	}
	if rec.EventType != event.EventTypeMessageAccepted {
		t.Fatalf("expected event_type %q, got %q", event.EventTypeMessageAccepted, rec.EventType)
	}

	var env eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec.Payload, &env); err != nil {
		t.Fatalf("unmarshal EventEnvelope: %v", err)
	}
	if env.EventId != rec.EventID || env.EventType != event.EventTypeMessageAccepted || env.AggregateId != "c2c:1001_1002" || env.TraceId != "trace-abc-123" {
		t.Fatalf("unexpected envelope metadata: %+v", &env)
	}

	var accepted eventsv1.MessageAcceptedEvent
	if err := proto.Unmarshal(env.Payload, &accepted); err != nil {
		t.Fatalf("unmarshal MessageAcceptedEvent: %v", err)
	}
	if accepted.TargetId != 1002 || accepted.FanoutMode != commonv1.FanoutMode_FANOUT_MODE_WRITE || accepted.SourceDeviceId != "web-1" {
		t.Fatalf("unexpected accepted event fields: %+v", &accepted)
	}
	if accepted.Message == nil || accepted.Message.MsgId != 7283910421889024001 || accepted.Message.Seq != 42 || accepted.Message.Payload.GetText().GetContent() != "hello outbox" {
		t.Fatalf("unexpected accepted message item: %+v", accepted.Message)
	}

	// Verify MessageRecalled encoding.
	recallTime := now.Add(20 * time.Second)
	if err := msg.Recall(1001, model.GroupRoleUnspecified, 2*time.Minute, recallTime); err != nil {
		t.Fatalf("Recall: %v", err)
	}
	recallEvents := msg.PullEvents()
	rec2, err := encodeOutboxRecord(ctx, msg, recallEvents[0])
	if err != nil {
		t.Fatalf("encodeOutboxRecord recalled: %v", err)
	}
	if rec2.Topic != event.TopicMessageRecalled || rec2.EventType != event.EventTypeMessageRecalled || rec2.PartitionKey != "c2c:1001_1002" {
		t.Fatalf("unexpected recall outbox record: %+v", rec2)
	}

	var env2 eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec2.Payload, &env2); err != nil {
		t.Fatalf("unmarshal recall EventEnvelope: %v", err)
	}
	var recalled eventsv1.MessageRecalledEvent
	if err := proto.Unmarshal(env2.Payload, &recalled); err != nil {
		t.Fatalf("unmarshal MessageRecalledEvent: %v", err)
	}
	if recalled.MsgId != 7283910421889024001 || recalled.Seq != 42 || recalled.OperatorId != 1001 || recalled.RecalledAtMs != recallTime.UnixMilli() {
		t.Fatalf("unexpected MessageRecalledEvent: %+v", &recalled)
	}
}

func TestEncodeOutboxRecord_SanitizesOversizedTraceAndRejectsUnpublishableEvent(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	convID, err := model.NewSingleConversationID(1001, 1002)
	if err != nil {
		t.Fatalf("NewSingleConversationID: %v", err)
	}

	makeMsg := func(ext map[string]string) *model.Message {
		t.Helper()
		pb := &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "hello"}},
			Ext:  ext,
		}
		raw, err := proto.Marshal(pb)
		if err != nil {
			t.Fatalf("proto.Marshal: %v", err)
		}
		msg, err := model.NewMessage(model.NewMessageParams{
			MsgID:          7283910421889024099,
			ConversationID: convID,
			ConvType:       model.ConvTypeSingle,
			TargetID:       1002,
			Seq:            1,
			SenderID:       1001,
			ClientMsgID:    "cmsg-size-check",
			MsgType:        model.MsgTypeText,
			Payload:        model.MessagePayload{Text: &model.TextBody{Content: "hello"}, Ext: ext},
			PayloadBytes:   raw,
			FanoutMode:     model.FanoutModeWrite,
			SourceDeviceID: "web-1",
			CreatedAt:      now,
		})
		if err != nil {
			t.Fatalf("NewMessage: %v", err)
		}
		return msg
	}

	// 1. Large client RequestID or oversized manual TraceID never inflates envelope or outbox TraceID.
	giant := strings.Repeat("x", 600*1024)
	for _, tc := range []struct {
		name string
		ctx  context.Context
	}{
		{name: "request_id", ctx: obs.WithRequestID(context.Background(), giant)},
		{name: "oversized_trace_id", ctx: obs.WithTraceID(context.Background(), giant)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := makeMsg(nil)
			rec, err := encodeOutboxRecord(tc.ctx, msg, msg.PullEvents()[0])
			if err != nil {
				t.Fatalf("encodeOutboxRecord(%s) failed: %v", tc.name, err)
			}
			if rec.TraceID != "" {
				t.Fatalf("expected empty outbox TraceID, got len=%d", len(rec.TraceID))
			}
			var env eventsv1.EventEnvelope
			if err := proto.Unmarshal(rec.Payload, &env); err != nil {
				t.Fatalf("unmarshal EventEnvelope: %v", err)
			}
			if env.TraceId != "" {
				t.Fatalf("expected empty envelope TraceId, got len=%d", len(env.TraceId))
			}
		})
	}

	// 2. Payload whose encoded EventEnvelope exceeds Kafka's 1,000,012-byte publish limit
	// is rejected before MongoDB persistence with model.ErrInvalidPayload.
	oversizedMsg := makeMsg(map[string]string{"blob": strings.Repeat("a", 1_000_000)})
	if _, err := encodeOutboxRecord(context.Background(), oversizedMsg, oversizedMsg.PullEvents()[0]); !errors.Is(err, model.ErrInvalidPayload) {
		t.Fatalf("expected model.ErrInvalidPayload for unpublishable event, got %v", err)
	}
}
