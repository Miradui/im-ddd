package consumer_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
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

func TestOfflinePushConsumer_InvalidRecords(t *testing.T) {
	ring := adapter.NewMockRingBufferAdapter(3, nil)
	c := consumer.NewOfflinePushConsumer(ring, nil)
	badPayload, err := proto.Marshal(&eventsv1.EventEnvelope{EventId: "evt", Payload: []byte{0xff}})
	if err != nil {
		t.Fatal(err)
	}
	wrongType, err := proto.Marshal(&eventsv1.EventEnvelope{EventType: "im.message.accepted.v1", Payload: []byte{0xff}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		value []byte
		want  error
	}{
		{[]byte{0xff}, kafka.ErrInvalidEnvelope},
		{nil, kafka.ErrInvalidEnvelope},
		{badPayload, kafka.ErrInvalidPayload},
		{wrongType, kafka.ErrInvalidEvent},
		{marshalPushEnvelope(t, "evt", &eventsv1.OfflinePushEvent{MsgId: 1, ConversationId: "grp:1"}), kafka.ErrInvalidEvent},
		{marshalPushEnvelope(t, "evt", &eventsv1.OfflinePushEvent{UserId: 2, ConversationId: "grp:1"}), kafka.ErrInvalidEvent},
		{marshalPushEnvelope(t, "evt", &eventsv1.OfflinePushEvent{UserId: 2, MsgId: 1, ConversationId: " "}), kafka.ErrInvalidEvent},
	} {
		err := c.HandleRecord(context.Background(), kafka.Record{Topic: consumer.TopicPushOffline, Value: tc.value})
		if !errors.Is(err, tc.want) {
			t.Fatalf("expected %v, got %v", tc.want, err)
		}
	}
	if ring.Len() != 0 {
		t.Fatal("invalid records must not be dispatched")
	}
}

func TestOfflinePushConsumer_RetryWithLegacyEventIDs(t *testing.T) {
	var mu sync.Mutex
	var keys []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		if len(keys) == 1 {
			http.Error(w, "private-response", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	ring := adapter.NewMockRingBufferAdapter(3, logger)
	webhook := adapter.NewWebhookAdapter(srv.URL+"?token=private-url", srv.Client(), logger)
	c := consumer.NewOfflinePushConsumer(adapter.NewMultiAdapter(ring, webhook), logger)
	send := func(id string, user, msg uint64) error {
		raw := marshalPushEnvelope(t, id, &eventsv1.OfflinePushEvent{
			UserId: user, MsgId: msg, ConversationId: "grp:10", Title: "private-title", Body: "private-body",
		})
		return c.HandleRecord(context.Background(), kafka.Record{Topic: consumer.TopicPushOffline, Value: raw})
	}
	err := send("legacy-1", 1, 42)
	if err == nil || errors.Is(err, kafka.ErrInvalidEnvelope) || errors.Is(err, kafka.ErrInvalidPayload) || errors.Is(err, kafka.ErrInvalidEvent) {
		t.Fatalf("webhook 503 must synchronously return a retryable error, got %v", err)
	}
	if strings.Contains(logs.String()+err.Error(), "private-") {
		t.Fatal("dispatch logs or errors contained private data")
	}
	if err := send("legacy-2", 1, 42); err != nil {
		t.Fatal(err)
	}
	if err := send("legacy-2", 2, 42); err != nil {
		t.Fatal(err)
	}
	if err := send("legacy-2", 1, 43); err != nil {
		t.Fatal(err)
	}
	if got := ring.Query(0, false); len(got) != 3 || got[0].EventID != "legacy-1" || got[1].UserID != 2 || got[2].MsgID != 43 {
		t.Fatalf("unexpected ring contents: %+v", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(keys) != 4 || keys[0] == "" || keys[0] != keys[1] || keys[0] == keys[2] || keys[0] == keys[3] {
		t.Fatalf("expected one stable key per (message, recipient), got %v", keys)
	}
}
