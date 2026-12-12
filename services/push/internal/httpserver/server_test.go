package httpserver_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hxf/im-ddd/services/push/internal/adapter"
	"github.com/hxf/im-ddd/services/push/internal/httpserver"
)

func TestHTTPServer_DebugPushesAndHealthEndpoints(t *testing.T) {
	ring := adapter.NewMockRingBufferAdapter(10, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_ = ring.Send(context.Background(), adapter.PushRecord{
		EventID:        "evt-1",
		UserID:         101,
		ConversationID: "c2c:101_102",
		MsgID:          11,
		Title:          "New Message",
		Body:           "Hello 101",
	})
	_ = ring.Send(context.Background(), adapter.PushRecord{
		EventID:        "evt-2",
		UserID:         202,
		ConversationID: "c2c:101_202",
		MsgID:          12,
		Title:          "New Message",
		Body:           "Hello 202",
	})

	handler := httpserver.NewHandler(httpserver.Config{Store: ring})

	// /healthz
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", rec.Code)
	}

	// /readyz
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /readyz, got %d", rec.Code)
	}

	// /metrics
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", rec.Code)
	}

	// GET /debug/pushes?user_id=101
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pushes?user_id=101", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /debug/pushes, got %d", rec.Code)
	}
	var payload struct {
		Pushes []adapter.PushRecord `json:"pushes"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	if len(payload.Pushes) != 1 || payload.Pushes[0].UserID != 101 || payload.Pushes[0].MsgID != 11 {
		t.Fatalf("unexpected pushes for user 101: %+v", payload.Pushes)
	}

	// GET /debug/pushes (all)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pushes", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /debug/pushes, got %d", rec.Code)
	}
	payload.Pushes = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	if len(payload.Pushes) != 2 {
		t.Fatalf("expected 2 total pushes, got %d", len(payload.Pushes))
	}

	// Invalid user_id -> 400
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pushes?user_id=abc", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid user_id, got %d", rec.Code)
	}
}
