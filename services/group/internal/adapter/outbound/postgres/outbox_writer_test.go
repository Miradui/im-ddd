package postgres

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/services/group/internal/domain/event"
	"github.com/hxf/im-ddd/services/group/internal/domain/model"
)

func TestEncodeGroupEvents(t *testing.T) {
	ts := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	const version int64 = 1<<32 + 7

	memberEv := event.NewGroupMemberChangedDomainEvent(
		"22222222-2222-2222-2222-222222222222",
		9001,
		event.ActionJoined,
		1001,
		[]uint64{1002, 1003},
		501,
		version,
		int16(model.FanoutModeRead),
		ts,
	)
	rec, err := encodeDomainEvent(memberEv, "trace-grp-1")
	if err != nil {
		t.Fatalf("encode GroupMemberChanged: %v", err)
	}
	if rec.Topic != event.GroupEventsTopic || rec.PartitionKey != "9001" || rec.EventType != event.GroupMemberChangedType {
		t.Fatalf("unexpected record header: %+v", rec)
	}
	var env eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec.Payload, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	var memberPayload eventsv1.GroupMemberChangedEvent
	if err := proto.Unmarshal(env.GetPayload(), &memberPayload); err != nil {
		t.Fatalf("unmarshal GroupMemberChangedEvent: %v", err)
	}
	if !proto.Equal(&memberPayload, &eventsv1.GroupMemberChangedEvent{
		GroupId:      9001,
		Action:       "JOINED",
		OperatorId:   1001,
		MemberIds:    []uint64{1002, 1003},
		MemberCount:  501,
		GroupVersion: version,
		FanoutMode:   commonv1.FanoutMode_FANOUT_MODE_READ,
	}) {
		t.Fatalf("unexpected member payload: %+v", &memberPayload)
	}

	scaleEv := event.NewGroupScaleModeChangedDomainEvent(
		"33333333-3333-3333-3333-333333333333",
		9001,
		int16(model.FanoutModeWrite),
		int16(model.FanoutModeRead),
		501,
		version,
		ts,
	)
	rec2, err := encodeDomainEvent(scaleEv, "trace-grp-2")
	if err != nil {
		t.Fatalf("encode GroupScaleModeChanged: %v", err)
	}
	if rec2.Topic != event.GroupEventsTopic || rec2.PartitionKey != "9001" || rec2.EventType != event.GroupScaleModeChangedType {
		t.Fatalf("unexpected scale record header: %+v", rec2)
	}
	var env2 eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec2.Payload, &env2); err != nil {
		t.Fatalf("unmarshal scale envelope: %v", err)
	}
	var scalePayload eventsv1.GroupScaleModeChangedEvent
	if err := proto.Unmarshal(env2.GetPayload(), &scalePayload); err != nil {
		t.Fatalf("unmarshal GroupScaleModeChangedEvent: %v", err)
	}
	if !proto.Equal(&scalePayload, &eventsv1.GroupScaleModeChangedEvent{
		GroupId:      9001,
		OldMode:      commonv1.FanoutMode_FANOUT_MODE_WRITE,
		NewMode:      commonv1.FanoutMode_FANOUT_MODE_READ,
		MemberCount:  501,
		GroupVersion: version,
	}) {
		t.Fatalf("unexpected scale payload: %+v", &scalePayload)
	}
}
