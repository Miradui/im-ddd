package subscriber_test

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/services/search/internal/adapter/inbound/subscriber"
	"github.com/hxf/im-ddd/services/search/internal/domain/model"
)

type spyCommand struct {
	indexed []model.IndexedMessage
	deleted []uint64
	err     error
}

func (s *spyCommand) IndexMessage(_ context.Context, doc model.IndexedMessage) error {
	s.indexed = append(s.indexed, doc)
	return s.err
}

func (s *spyCommand) DeleteMessage(_ context.Context, msgID uint64) error {
	s.deleted = append(s.deleted, msgID)
	return s.err
}

func mustMarshalEnvelope(t *testing.T, eventType string, payload proto.Message) []byte {
	t.Helper()
	rawPayload, err := proto.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	envBytes, err := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:      "evt-1",
		EventType:    eventType,
		AggregateId:  "c2c:1_2",
		OccurredAtMs: 1700000000000,
		Payload:      rawPayload,
	})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return envBytes
}

func TestMessageConsumer_AcceptedAndRecalled(t *testing.T) {
	ctx := context.Background()
	spy := &spyCommand{}
	consumer := subscriber.NewMessageConsumer(spy, slog.Default())

	// 1. TEXT message accepted.
	textPayload := mustMarshalEnvelope(t, "im.message.accepted.v1", &eventsv1.MessageAcceptedEvent{
		Message: &commonv1.MessageItem{
			MsgId:          1001,
			ConversationId: "c2c:1_2",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			Seq:            1,
			SenderId:       1,
			ClientMsgId:    "c-1",
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload: &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_Text{
					Text: &commonv1.TextBody{Content: "hello world"},
				},
			},
			CreatedAtMs: 1700000001000,
		},
	})
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.TopicMessageAccepted, Value: textPayload}); err != nil {
		t.Fatalf("handle accepted text: %v", err)
	}

	// 2. FILE message accepted.
	filePayload := mustMarshalEnvelope(t, "im.message.accepted.v1", &eventsv1.MessageAcceptedEvent{
		Message: &commonv1.MessageItem{
			MsgId:          1002,
			ConversationId: "c2c:1_2",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			Seq:            2,
			SenderId:       2,
			ClientMsgId:    "c-2",
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_FILE,
			Payload: &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_File{
					File: &commonv1.FileBody{FileName: "quarterly-report.pdf"},
				},
			},
			CreatedAtMs: 1700000002000,
		},
	})
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.TopicMessageAccepted, Value: filePayload}); err != nil {
		t.Fatalf("handle accepted file: %v", err)
	}

	// 3. Message recalled -> triggers DeleteMessage.
	recalledPayload := mustMarshalEnvelope(t, "im.message.recalled.v1", &eventsv1.MessageRecalledEvent{
		ConversationId: "c2c:1_2",
		MsgId:          1001,
		Seq:            1,
		SenderId:       1,
		OperatorId:     1,
	})
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.TopicMessageRecalled, Value: recalledPayload}); err != nil {
		t.Fatalf("handle recalled: %v", err)
	}

	// Invalid events must not reach the projection.
	bad, _ := proto.Marshal(&eventsv1.EventEnvelope{Payload: []byte{0xff}})
	for _, tc := range []struct {
		value []byte
		want  error
	}{{[]byte("not-a-proto"), kafka.ErrInvalidEnvelope}, {bad, kafka.ErrInvalidPayload}, {recalledPayload, kafka.ErrInvalidEvent}} {
		if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.TopicMessageAccepted, Value: tc.value}); !errors.Is(err, tc.want) {
			t.Fatalf("got %v, want %v", err, tc.want)
		}
	}

	if len(spy.indexed) != 2 {
		t.Fatalf("expected 2 indexed docs, got %d", len(spy.indexed))
	}
	if spy.indexed[0].TextContent != "hello world" || spy.indexed[1].FileName != "quarterly-report.pdf" {
		t.Fatalf("unexpected indexed docs: %+v", spy.indexed)
	}
	if len(spy.deleted) != 1 || spy.deleted[0] != 1001 {
		t.Fatalf("expected deleted=[1001], got %+v", spy.deleted)
	}
}

func TestMessageConsumer_RecallByIDAndRetry(t *testing.T) {
	ctx := context.Background()
	spy := &spyCommand{err: errors.New("index unavailable")}
	consumer := subscriber.NewMessageConsumer(spy, nil)
	recall := func(id uint64) kafka.Record {
		return kafka.Record{
			Topic: subscriber.TopicMessageRecalled,
			Value: mustMarshalEnvelope(t, "im.message.recalled.v1", &eventsv1.MessageRecalledEvent{MsgId: id}),
		}
	}
	if err := consumer.HandleRecord(ctx, recall(0)); !errors.Is(err, kafka.ErrInvalidEvent) || len(spy.deleted) != 0 {
		t.Fatalf("zero ID reached the indexer: deleted=%v err=%v", spy.deleted, err)
	}
	rec := recall(math.MaxUint64)
	if err := consumer.HandleRecord(ctx, rec); !errors.Is(err, spy.err) {
		t.Fatalf("recall failure must reach Kafka: %v", err)
	}
	spy.err = nil
	for range 2 {
		if err := consumer.HandleRecord(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	if len(spy.deleted) != 3 {
		t.Fatalf("expected all recall attempts, got %v", spy.deleted)
	}
	for _, id := range spy.deleted {
		if id != math.MaxUint64 {
			t.Fatalf("truncated recall ID: %d", id)
		}
	}
}
