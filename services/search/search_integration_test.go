package search_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	searchv1 "github.com/hxf/im-ddd/api/gen/go/search/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	grpcadapter "github.com/hxf/im-ddd/services/search/internal/adapter/inbound/grpc"
	"github.com/hxf/im-ddd/services/search/internal/adapter/inbound/subscriber"
	"github.com/hxf/im-ddd/services/search/internal/adapter/outbound/memory"
	"github.com/hxf/im-ddd/services/search/internal/usecase/command"
	"github.com/hxf/im-ddd/services/search/internal/usecase/query"
)

type staticACL struct {
	rules map[uint64]map[string]uint64
}

func (a staticACL) ListAccessibleConversations(_ context.Context, userID uint64) (map[string]uint64, error) {
	return a.rules[userID], nil
}

func wrapEvent(t *testing.T, eventType string, payload proto.Message) []byte {
	t.Helper()
	raw, err := proto.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	env, err := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:      "e-1",
		EventType:    eventType,
		OccurredAtMs: 1700000000000,
		Payload:      raw,
	})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return env
}

func TestSearchService_EndToEnd_ACLMinVisibleSeqAndRecall(t *testing.T) {
	ctx := context.Background()
	store := memory.NewIndexStore()
	indexer := command.NewIndexer(store)
	consumer := subscriber.NewMessageConsumer(indexer, slog.Default())

	acl := staticACL{
		rules: map[uint64]map[string]uint64{
			10: {
				"c2c:10_20": 1, // cleared seq <= 1
			},
			20: {
				"c2c:10_20": 0, // sees all seq > 0
				"grp:300":   0,
			},
		},
	}
	queryHandler := query.NewHandler(store, acl)
	grpcSrv := grpcadapter.NewServer(queryHandler)

	// Ingest 3 accepted messages via Kafka subscriber.
	acceptedEvents := []*commonv1.MessageItem{
		{
			MsgId:          501,
			ConversationId: "c2c:10_20",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			Seq:            1,
			SenderId:       10,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload:        &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "旧消息 关键字"}}},
			CreatedAtMs:    1000,
		},
		{
			MsgId:          502,
			ConversationId: "c2c:10_20",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			Seq:            2,
			SenderId:       20,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload:        &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "新消息 关键字"}}},
			CreatedAtMs:    2000,
		},
		{
			MsgId:          503,
			ConversationId: "grp:300",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
			Seq:            1,
			SenderId:       20,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_FILE,
			Payload:        &commonv1.MessagePayload{Body: &commonv1.MessagePayload_File{File: &commonv1.FileBody{FileName: "群文件-关键字.pdf"}}},
			CreatedAtMs:    3000,
		},
	}
	for _, m := range acceptedEvents {
		raw := wrapEvent(t, "im.message.accepted.v1", &eventsv1.MessageAcceptedEvent{Message: m})
		if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.TopicMessageAccepted, Value: raw}); err != nil {
			t.Fatalf("ingest msg %d: %v", m.MsgId, err)
		}
	}

	// User 10 global search: only msg 502 (seq=1 hidden by min_visible_seq=1; grp:300 inaccessible).
	resp10, err := grpcSrv.SearchMessages(ctx, &searchv1.SearchMessagesRequest{
		UserId: 10,
		Query:  "关键字",
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("SearchMessages user 10 failed: %v", err)
	}
	if len(resp10.GetHits()) != 1 || resp10.GetHits()[0].GetMessage().GetMsgId() != 502 {
		t.Fatalf("expected only msg 502 for user 10, got %+v", resp10.GetHits())
	}
	if !strings.Contains(resp10.GetHits()[0].GetHighlight(), "<mark>关键字</mark>") {
		t.Fatalf("expected highlight tag, got %q", resp10.GetHits()[0].GetHighlight())
	}

	// User 10 explicitly requesting unauthorized grp:300 returns empty hits.
	resp10Unauth, err := grpcSrv.SearchMessages(ctx, &searchv1.SearchMessagesRequest{
		UserId:         10,
		ConversationId: "grp:300",
		Query:          "关键字",
	})
	if err != nil || len(resp10Unauth.GetHits()) != 0 {
		t.Fatalf("expected 0 hits for unauthorized group, got hits=%+v err=%v", resp10Unauth.GetHits(), err)
	}

	// Recall msg 502 via Kafka im.message.recalled -> disappears immediately!
	recallRaw := wrapEvent(t, "im.message.recalled.v1", &eventsv1.MessageRecalledEvent{
		ConversationId: "c2c:10_20",
		MsgId:          502,
		Seq:            2,
		SenderId:       20,
		OperatorId:     20,
	})
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.TopicMessageRecalled, Value: recallRaw}); err != nil {
		t.Fatalf("handle recall failed: %v", err)
	}

	resp10AfterRecall, err := grpcSrv.SearchMessages(ctx, &searchv1.SearchMessagesRequest{
		UserId: 10,
		Query:  "关键字",
	})
	if err != nil {
		t.Fatalf("SearchMessages after recall failed: %v", err)
	}
	if len(resp10AfterRecall.GetHits()) != 0 {
		t.Fatalf("expected 0 hits after recall, got %+v", resp10AfterRecall.GetHits())
	}

	// User 20 still sees msg 503 (file) and msg 501 (text), ordered created_at_ms DESC.
	resp20, err := grpcSrv.SearchMessages(ctx, &searchv1.SearchMessagesRequest{
		UserId: 20,
		Query:  "关键字",
	})
	if err != nil {
		t.Fatalf("SearchMessages user 20 failed: %v", err)
	}
	if len(resp20.GetHits()) != 2 ||
		resp20.GetHits()[0].GetMessage().GetMsgId() != 503 ||
		resp20.GetHits()[1].GetMessage().GetMsgId() != 501 {
		t.Fatalf("expected [503, 501] for user 20, got %+v", resp20.GetHits())
	}
}
