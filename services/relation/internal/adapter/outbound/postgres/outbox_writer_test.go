package postgres

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/services/relation/internal/domain/event"
)

func TestEncodeRelationChangedEvent(t *testing.T) {
	ts := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	domEv := event.NewRelationChangedDomainEvent(
		"11111111-1111-1111-1111-111111111111",
		event.ActionFriendRequest,
		1001,
		2002,
		2002,
		"hi there",
		ts,
	)

	rec, err := encodeDomainEvent(domEv, "trace-rel-1")
	if err != nil {
		t.Fatalf("encodeDomainEvent failed: %v", err)
	}
	if rec.Topic != event.RelationEventsTopic {
		t.Fatalf("topic: want %q, got %q", event.RelationEventsTopic, rec.Topic)
	}
	if rec.EventType != event.RelationChangedEventType {
		t.Fatalf("eventType: want %q, got %q", event.RelationChangedEventType, rec.EventType)
	}
	if rec.PartitionKey != "2002" {
		t.Fatalf("partitionKey: want 2002, got %q", rec.PartitionKey)
	}

	var env eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec.Payload, &env); err != nil {
		t.Fatalf("unmarshal EventEnvelope: %v", err)
	}
	if env.GetEventType() != event.RelationChangedEventType || env.GetTraceId() != "trace-rel-1" {
		t.Fatalf("unexpected envelope: %+v", &env)
	}

	var payload eventsv1.RelationChangedEvent
	if err := proto.Unmarshal(env.GetPayload(), &payload); err != nil {
		t.Fatalf("unmarshal RelationChangedEvent: %v", err)
	}
	if payload.GetAction() != event.ActionFriendRequest || payload.GetFromUserId() != 1001 || payload.GetToUserId() != 2002 || payload.GetMessage() != "hi there" {
		t.Fatalf("unexpected payload: %+v", &payload)
	}
}
