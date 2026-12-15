package subscriber_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/services/conversation/internal/adapter/inbound/subscriber"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
)

type spyMessageUpdaterUC struct {
	inbound.ConversationCommandUseCase
	acceptedCmds []inbound.HandleMessageAcceptedCommand
	recalledCmds []inbound.HandleMessageRecalledCommand
}

func (s *spyMessageUpdaterUC) HandleMessageAccepted(_ context.Context, cmd inbound.HandleMessageAcceptedCommand) error {
	s.acceptedCmds = append(s.acceptedCmds, cmd)
	return nil
}

func (s *spyMessageUpdaterUC) HandleMessageRecalled(_ context.Context, cmd inbound.HandleMessageRecalledCommand) error {
	s.recalledCmds = append(s.recalledCmds, cmd)
	return nil
}

func TestMessageAcceptedConsumer_DispatchAcceptedAndRecalled(t *testing.T) {
	ctx := context.Background()
	spy := &spyMessageUpdaterUC{}
	consumer := subscriber.NewMessageAcceptedConsumer(spy, nil)

	ts := time.Date(2026, 12, 11, 15, 30, 0, 0, time.UTC)

	// 1. Dispatch im.message.accepted
	acceptedPayload, err := proto.Marshal(&eventsv1.MessageAcceptedEvent{
		Message: &commonv1.MessageItem{
			MsgId:          90001,
			ConversationId: "c2c:1001_2002",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			Seq:            1,
			SenderId:       1001,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload: &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "hi"}},
			},
			CreatedAtMs: ts.UnixMilli(),
		},
		TargetId:   2002,
		FanoutMode: commonv1.FanoutMode_FANOUT_MODE_WRITE,
	})
	if err != nil {
		t.Fatalf("marshal accepted: %v", err)
	}
	envAccepted, err := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:      "11111111-aaaa-1111-1111-111111111111",
		EventType:    subscriber.EventTypeMessageAccepted,
		OccurredAtMs: ts.UnixMilli(),
		Payload:      acceptedPayload,
	})
	if err != nil {
		t.Fatalf("marshal envelope accepted: %v", err)
	}
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.MessageAcceptedTopic, Value: envAccepted}); err != nil {
		t.Fatalf("HandleRecord accepted failed: %v", err)
	}
	if len(spy.acceptedCmds) != 1 || spy.acceptedCmds[0].MsgID != 90001 || spy.acceptedCmds[0].Preview != "hi" {
		t.Fatalf("unexpected acceptedCmds: %+v", spy.acceptedCmds)
	}
	groupPayload, _ := proto.Marshal(&eventsv1.MessageAcceptedEvent{TargetId: 9, FanoutMode: 99, Message: &commonv1.MessageItem{
		MsgId: 42, SenderId: 1, Seq: 1, ConversationId: "grp:9", ConvType: commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
	}})
	invalid, _ := proto.Marshal(&eventsv1.EventEnvelope{Payload: groupPayload})
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.MessageAcceptedTopic, Value: invalid}); !errors.Is(err, kafka.ErrInvalidEvent) || len(spy.acceptedCmds) != 1 {
		t.Fatalf("invalid fanout mode reached projection: %v", err)
	}

	// 2. Dispatch im.message.recalled (by topic & EventType "im.message.recalled.v1")
	recalledPayload, err := proto.Marshal(&eventsv1.MessageRecalledEvent{
		ConversationId: "c2c:1001_2002",
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       2002,
		MsgId:          90001,
		Seq:            1,
		SenderId:       1001,
		OperatorId:     1001,
		RecalledAtMs:   ts.Add(10 * time.Second).UnixMilli(),
	})
	if err != nil {
		t.Fatalf("marshal recalled: %v", err)
	}
	envRecalled, err := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:      "22222222-bbbb-2222-2222-222222222222",
		EventType:    subscriber.EventTypeMessageRecalled,
		OccurredAtMs: ts.Add(10 * time.Second).UnixMilli(),
		Payload:      recalledPayload,
	})
	if err != nil {
		t.Fatalf("marshal envelope recalled: %v", err)
	}
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.MessageRecalledTopic, Value: envRecalled}); err != nil {
		t.Fatalf("HandleRecord recalled failed: %v", err)
	}
	if len(spy.recalledCmds) != 1 {
		t.Fatalf("expected 1 recalled cmd, got %d", len(spy.recalledCmds))
	}
	got := spy.recalledCmds[0]
	if got.EventID != "22222222-bbbb-2222-2222-222222222222" ||
		got.ConsumerGroup != subscriber.ConsumerGroupName ||
		got.ConversationID != "c2c:1001_2002" ||
		got.ConvType != model.ConversationTypeSingle ||
		got.MsgID != 90001 ||
		got.OperatorID != 1001 {
		t.Fatalf("unexpected recalled cmd: %+v", got)
	}

	// Quarantine invalid events without invoking the command.
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.MessageRecalledTopic, Value: []byte("bad-proto")}); !errors.Is(err, kafka.ErrInvalidEnvelope) {
		t.Fatalf("malformed envelope: %v", err)
	}
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.MessageAcceptedTopic, Value: envRecalled}); !errors.Is(err, kafka.ErrInvalidEvent) {
		t.Fatalf("cross-topic recall: %v", err)
	}
	zeroRecalledPayload, _ := proto.Marshal(&eventsv1.MessageRecalledEvent{
		ConversationId: "c2c:1001_2002",
		MsgId:          0,
	})
	envZero, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:   "33333333-cccc-3333-3333-333333333333",
		EventType: subscriber.EventTypeMessageRecalled,
		Payload:   zeroRecalledPayload,
	})
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.MessageRecalledTopic, Value: envZero}); !errors.Is(err, kafka.ErrInvalidEvent) {
		t.Fatalf("zero msg_id recall: %v", err)
	}
	if len(spy.recalledCmds) != 1 {
		t.Fatalf("zero msg_id recall must not invoke command usecase")
	}
}

func TestLegacyEventUsesOriginalCoordinates(t *testing.T) {
	spy := &spyMessageUpdaterUC{}
	c := subscriber.NewMessageAcceptedConsumer(spy, nil)
	payload, _ := proto.Marshal(&eventsv1.MessageRecalledEvent{ConversationId: "c2c:1_2", MsgId: 7})
	raw, _ := proto.Marshal(&eventsv1.EventEnvelope{Payload: payload})
	for _, offset := range []int64{17, 17, 18} {
		if err := c.HandleRecord(t.Context(), kafka.Record{Topic: subscriber.MessageRecalledTopic, Partition: 3, Offset: offset, Value: raw}); err != nil {
			t.Fatal(err)
		}
	}
	cmds := spy.recalledCmds
	if len(cmds) != 3 || cmds[0].EventID == "" || cmds[0].EventID != cmds[1].EventID || cmds[0].EventID == cmds[2].EventID {
		t.Fatalf("unstable deduplication: %+v", cmds)
	}
}
