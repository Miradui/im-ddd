package postgres

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/event"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
)

func TestEncodeDomainEvent_ConversationReadEnvelope(t *testing.T) {
	now := time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC)
	ev := event.NewConversationReadDomainEvent(
		"22222222-2222-2222-2222-222222222222",
		2002,
		"c2c:1001_2002",
		int16(model.ConversationTypeSingle),
		1001,
		12,
		"ios-dev-1",
		now,
	)

	rec, err := encodeDomainEvent(ev, "trace-abc")
	if err != nil {
		t.Fatalf("encodeDomainEvent failed: %v", err)
	}
	if rec.Topic != "im.conversation.read" {
		t.Fatalf("unexpected topic: %q", rec.Topic)
	}
	if rec.EventType != "im.conversation.read.v1" {
		t.Fatalf("unexpected event_type: %q", rec.EventType)
	}
	if rec.PartitionKey != "c2c:1001_2002" {
		t.Fatalf("unexpected partition_key: %q", rec.PartitionKey)
	}

	var env eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec.Payload, &env); err != nil {
		t.Fatalf("unmarshal EventEnvelope: %v", err)
	}
	if env.GetEventId() != ev.EventID() || env.GetEventType() != "im.conversation.read.v1" || env.GetTraceId() != "trace-abc" {
		t.Fatalf("unexpected envelope: %+v", &env)
	}

	var inner eventsv1.ConversationReadEvent
	if err := proto.Unmarshal(env.GetPayload(), &inner); err != nil {
		t.Fatalf("unmarshal ConversationReadEvent: %v", err)
	}
	if inner.GetUserId() != 2002 || inner.GetPeerId() != 1001 || inner.GetReadSeq() != 12 ||
		inner.GetConvType() != commonv1.ConversationType_CONVERSATION_TYPE_SINGLE ||
		inner.GetSourceDeviceId() != "ios-dev-1" {
		t.Fatalf("unexpected ConversationReadEvent: %+v", &inner)
	}
}
