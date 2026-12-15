package subscriber_test

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/services/conversation/internal/adapter/inbound/subscriber"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
)

type spyCommandUC struct {
	inbound.ConversationCommandUseCase
	memberCmds []inbound.HandleGroupMemberChangedCommand
	scaleCmds  []inbound.HandleGroupScaleModeChangedCommand
}

func (s *spyCommandUC) HandleGroupMemberChanged(_ context.Context, cmd inbound.HandleGroupMemberChangedCommand) error {
	s.memberCmds = append(s.memberCmds, cmd)
	return nil
}

func (s *spyCommandUC) HandleGroupScaleModeChanged(_ context.Context, cmd inbound.HandleGroupScaleModeChangedCommand) error {
	s.scaleCmds = append(s.scaleCmds, cmd)
	return nil
}

func TestGroupEventsConsumer_DispatchAndPoisonTolerance(t *testing.T) {
	ctx := context.Background()
	spy := &spyCommandUC{}
	consumer := subscriber.NewGroupEventsConsumer(spy, nil)

	// 1. GroupMemberChangedEvent (CREATED)
	memberPayload, err := proto.Marshal(&eventsv1.GroupMemberChangedEvent{
		GroupId:      90001,
		Action:       "CREATED",
		OperatorId:   1001,
		MemberIds:    []uint64{1001, 1002, 1003},
		MemberCount:  3,
		GroupVersion: 9,
		FanoutMode:   commonv1.FanoutMode_FANOUT_MODE_READ,
	})
	if err != nil {
		t.Fatalf("marshal member event: %v", err)
	}
	env1, err := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:   "22222222-2222-2222-2222-222222222222",
		EventType: subscriber.EventTypeGroupMemberChanged,
		Payload:   memberPayload,
	})
	if err != nil {
		t.Fatalf("marshal envelope 1: %v", err)
	}
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.GroupEventsTopic, Value: env1}); err != nil {
		t.Fatalf("HandleRecord member_changed failed: %v", err)
	}
	if len(spy.memberCmds) != 1 || spy.memberCmds[0].GroupID != 90001 || spy.memberCmds[0].Action != "CREATED" || len(spy.memberCmds[0].MemberIDs) != 3 {
		t.Fatalf("unexpected memberCmds: %+v", spy.memberCmds)
	}
	if spy.memberCmds[0].GroupVersion != 9 || spy.memberCmds[0].FanoutMode != model.FanoutModeRead {
		t.Fatalf("missing group projection state: %+v", spy.memberCmds[0])
	}
	if spy.memberCmds[0].ConsumerGroup != subscriber.GroupEventsConsumerGroupName {
		t.Fatalf("unexpected consumer group: %q", spy.memberCmds[0].ConsumerGroup)
	}

	// 2. GroupScaleModeChangedEvent (WRITE -> READ)
	scalePayload, err := proto.Marshal(&eventsv1.GroupScaleModeChangedEvent{
		GroupId:      90001,
		OldMode:      commonv1.FanoutMode_FANOUT_MODE_WRITE,
		NewMode:      commonv1.FanoutMode_FANOUT_MODE_READ,
		MemberCount:  501,
		GroupVersion: 11,
	})
	if err != nil {
		t.Fatalf("marshal scale event: %v", err)
	}
	env2, err := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:   "33333333-3333-3333-3333-333333333333",
		EventType: subscriber.EventTypeGroupScaleModeChanged,
		Payload:   scalePayload,
	})
	if err != nil {
		t.Fatalf("marshal envelope 2: %v", err)
	}
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.GroupEventsTopic, Value: env2}); err != nil {
		t.Fatalf("HandleRecord scale_mode_changed failed: %v", err)
	}
	if len(spy.scaleCmds) != 1 || spy.scaleCmds[0].GroupVersion != 11 || spy.scaleCmds[0].OldMode != model.FanoutModeWrite || spy.scaleCmds[0].NewMode != model.FanoutModeRead {
		t.Fatalf("unexpected scaleCmds: %+v", spy.scaleCmds)
	}

	// Malformed known events go to DLQ; unrelated future event types are ignored.
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.GroupEventsTopic, Value: []byte("not-protobuf")}); !errors.Is(err, kafka.ErrInvalidEnvelope) {
		t.Fatalf("malformed envelope: %v", err)
	}
	for _, typ := range []string{subscriber.EventTypeGroupMemberChanged, subscriber.EventTypeGroupScaleModeChanged} {
		for _, tc := range []struct {
			payload []byte
			want    error
		}{{[]byte{0xff}, kafka.ErrInvalidPayload}, {nil, kafka.ErrInvalidEvent}} {
			raw, _ := proto.Marshal(&eventsv1.EventEnvelope{EventType: typ, Payload: tc.payload})
			if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.GroupEventsTopic, Value: raw}); !errors.Is(err, tc.want) {
				t.Fatalf("%s: got %v, want %v", typ, err, tc.want)
			}
		}
	}
	envUnknown, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:   "44444444-4444-4444-4444-444444444444",
		EventType: "im.group.future_event.v1",
	})
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.GroupEventsTopic, Value: envUnknown}); err != nil {
		t.Fatalf("unknown event type should not return error: %v", err)
	}
	legacy, _ := proto.Marshal(&eventsv1.GroupMemberChangedEvent{GroupId: 90001, Action: "LEFT", MemberIds: []uint64{1001}})
	buf, _ := proto.Marshal(&eventsv1.EventEnvelope{EventType: subscriber.EventTypeGroupMemberChanged, Payload: legacy})
	rec := kafka.Record{Topic: subscriber.GroupEventsTopic, Value: buf, Replayed: true}
	if err := consumer.HandleRecord(ctx, rec); !errors.Is(err, kafka.ErrInvalidEvent) || len(spy.memberCmds) != 1 {
		t.Fatalf("legacy replay: %v", err)
	}
	rec.Replayed = false
	if err := consumer.HandleRecord(ctx, rec); err != nil || len(spy.memberCmds) != 2 {
		t.Fatalf("legacy live: %v", err)
	}
}
