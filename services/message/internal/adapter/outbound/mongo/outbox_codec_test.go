package mongo

import (
	"context"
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
