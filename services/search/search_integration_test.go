package search_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	searchv1 "github.com/hxf/im-ddd/api/gen/go/search/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	grpcadapter "github.com/hxf/im-ddd/services/search/internal/adapter/inbound/grpc"
	"github.com/hxf/im-ddd/services/search/internal/adapter/inbound/subscriber"
	"github.com/hxf/im-ddd/services/search/internal/adapter/outbound/memory"
	"github.com/hxf/im-ddd/services/search/internal/adapter/outbound/opensearch"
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

	// A recall with only the message ID arrives before the corresponding file.
	earlyRecall := wrapEvent(t, "im.message.recalled.v1", &eventsv1.MessageRecalledEvent{MsgId: 504})
	if err := consumer.HandleRecord(ctx, kafka.Record{Topic: subscriber.TopicMessageRecalled, Value: earlyRecall}); err != nil {
		t.Fatal(err)
	}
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
		{
			MsgId:          504,
			ConversationId: "grp:300",
			Seq:            2,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_FILE,
			Payload:        &commonv1.MessagePayload{Body: &commonv1.MessagePayload_File{File: &commonv1.FileBody{FileName: "撤回-关键字.pdf"}}},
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
	recall := kafka.Record{Topic: subscriber.TopicMessageRecalled, Value: recallRaw}
	// Replaying the original accepted event after duplicate recalls must not restore the text.
	replay := kafka.Record{
		Topic: subscriber.TopicMessageAccepted,
		Value: wrapEvent(t, "im.message.accepted.v1", &eventsv1.MessageAcceptedEvent{Message: acceptedEvents[1]}),
	}
	for _, rec := range []kafka.Record{recall, recall, replay, replay} {
		if err := consumer.HandleRecord(ctx, rec); err != nil {
			t.Fatalf("handle %s failed: %v", rec.Topic, err)
		}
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

func messageRecords(t *testing.T) (kafka.Record, kafka.Record) {
	t.Helper()
	accepted := kafka.Record{
		Topic: subscriber.TopicMessageAccepted,
		Value: wrapEvent(t, "im.message.accepted.v1", &eventsv1.MessageAcceptedEvent{Message: &commonv1.MessageItem{
			MsgId: 42, ConversationId: "grp:1", Seq: 1,
			Payload: &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "report"}}},
		}}),
	}
	recall := kafka.Record{
		Topic: subscriber.TopicMessageRecalled,
		Value: wrapEvent(t, "im.message.recalled.v1", &eventsv1.MessageRecalledEvent{MsgId: 42}),
	}
	return accepted, recall
}

func TestSearchService_ConcurrentAcceptanceAndRecall(t *testing.T) {
	store := memory.NewIndexStore()
	consumer := subscriber.NewMessageConsumer(command.NewIndexer(store), nil)
	server := grpcadapter.NewServer(query.NewHandler(store, staticACL{rules: map[uint64]map[string]uint64{1: {"grp:1": 0}}}))
	accepted, recall := messageRecords(t)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, rec := range []kafka.Record{accepted, recall, accepted, recall} {
		wg.Go(func() {
			<-start
			if err := consumer.HandleRecord(t.Context(), rec); err != nil {
				t.Errorf("handle %s: %v", rec.Topic, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if err := consumer.HandleRecord(t.Context(), accepted); err != nil {
		t.Fatal(err)
	}
	resp, err := server.SearchMessages(t.Context(), &searchv1.SearchMessagesRequest{UserId: 1, Query: "report"})
	if err != nil || len(resp.GetHits()) != 0 {
		t.Fatalf("concurrent recall and replay: hits=%v err=%v", resp.GetHits(), err)
	}
}

func TestSearchService_OpenSearchFailuresReachKafka(t *testing.T) {
	accepted, recall := messageRecords(t)
	for _, status := range []int{http.StatusNotFound, http.StatusConflict, http.StatusServiceUnavailable} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, http.StatusText(status), status)
			}))
			defer srv.Close()
			store := opensearch.NewAdapter(srv.URL, srv.Client())
			consumer := subscriber.NewMessageConsumer(command.NewIndexer(store), nil)
			for _, rec := range []kafka.Record{accepted, recall} {
				err := consumer.HandleRecord(t.Context(), rec)
				if err == nil || !strings.Contains(err.Error(), strconv.Itoa(status)) {
					t.Fatalf("%s: expected HTTP %d to reach Kafka, got %v", rec.Topic, status, err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := consumer.HandleRecord(ctx, recall); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected recall cancellation to reach Kafka, got %v", err)
			}
		})
	}
}
