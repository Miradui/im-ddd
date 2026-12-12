package consumer_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/services/push/internal/adapter"
	"github.com/hxf/im-ddd/services/push/internal/consumer"
)

func marshalPushEnvelope(t *testing.T, eventID string, ev *eventsv1.OfflinePushEvent) []byte {
	t.Helper()
	payload, err := proto.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal OfflinePushEvent: %v", err)
	}
	envBytes, err := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:      eventID,
		EventType:    "im.push.offline.v1",
		AggregateId:  fmt.Sprintf("%d", ev.GetUserId()),
		OccurredAtMs: 1700000000000,
		Payload:      payload,
	})
	if err != nil {
		t.Fatalf("marshal EventEnvelope: %v", err)
	}
	return envBytes
}

func TestOfflinePushConsumer_RingBufferEvictionAndWebhook(t *testing.T) {
	ctx := context.Background()

	var (
		mu              sync.Mutex
		webhookReceived []adapter.PushRecord
	)
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var rec adapter.PushRecord
		if err := json.Unmarshal(raw, &rec); err == nil {
			mu.Lock()
			webhookReceived = append(webhookReceived, rec)
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer webhookSrv.Close()

	ring := adapter.NewMockRingBufferAdapter(3, slog.New(slog.NewTextHandler(io.Discard, nil)))
	webhook := adapter.NewWebhookAdapter(webhookSrv.URL, webhookSrv.Client(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	multi := adapter.NewMultiAdapter(ring, webhook)
	c := consumer.NewOfflinePushConsumer(multi, slog.New(slog.NewTextHandler(io.Discard, nil)))

	// Push 5 events into a capacity-3 ring buffer; oldest 2 should be evicted.
	events := []*eventsv1.OfflinePushEvent{
		{UserId: 1001, ConversationId: "c2c:1001_1002", MsgId: 1, Title: "Alice", Body: "msg-1"},
		{UserId: 1002, ConversationId: "c2c:1001_1002", MsgId: 2, Title: "Bob", Body: "msg-2"},
		{UserId: 1001, ConversationId: "c2c:1001_1002", MsgId: 3, Title: "Alice", Body: "msg-3"},
		{UserId: 1002, ConversationId: "grp:9", MsgId: 4, Title: "Group", Body: "msg-4"},
		{UserId: 1001, ConversationId: "grp:9", MsgId: 5, Title: "Group", Body: "msg-5"},
	}

	for i, ev := range events {
		raw := marshalPushEnvelope(t, fmt.Sprintf("evt-%d", i+1), ev)
		if err := c.HandleRecord(ctx, kafka.Record{Topic: consumer.TopicPushOffline, Value: raw}); err != nil {
			t.Fatalf("HandleRecord %d failed: %v", i, err)
		}
	}

	// Poison message dropped without error.
	if err := c.HandleRecord(ctx, kafka.Record{Topic: consumer.TopicPushOffline, Value: []byte("corrupt")}); err != nil {
		t.Fatalf("expected malformed record dropped, got %v", err)
	}

	webhook.Wait()

	if ring.Len() != 3 {
		t.Fatalf("expected ring len 3, got %d", ring.Len())
	}

	all := ring.Query(0, false)
	if len(all) != 3 || all[0].MsgID != 3 || all[1].MsgID != 4 || all[2].MsgID != 5 {
		t.Fatalf("expected latest 3 messages [3,4,5], got %+v", all)
	}

	user1001 := ring.Query(1001, true)
	if len(user1001) != 2 || user1001[0].MsgID != 3 || user1001[1].MsgID != 5 {
		t.Fatalf("expected user 1001 pushes [3,5], got %+v", user1001)
	}

	user9999 := ring.Query(9999, true)
	if len(user9999) != 0 {
		t.Fatalf("expected 0 pushes for user 9999, got %+v", user9999)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(webhookReceived) != 5 {
		t.Fatalf("expected 5 webhook deliveries, got %d", len(webhookReceived))
	}
}
