package obs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/obs"
)

func TestLoggerInjectsTraceID(t *testing.T) {
	var buf bytes.Buffer
	logger := obs.NewLoggerWithWriter(config.LogConfig{
		Level:       "debug",
		Format:      "json",
		ServiceName: "test-svc",
	}, &buf)

	ctx := obs.WithTraceID(context.Background(), "trace-abc-123")
	if got := obs.TraceIDFromContext(ctx); got != "trace-abc-123" {
		t.Fatalf("expected trace-abc-123, got %q", got)
	}

	logger.InfoContext(ctx, "request handled", "latency_ms", 12)

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("unmarshal json log: %v (raw=%s)", err, buf.String())
	}
	if entry["trace_id"] != "trace-abc-123" {
		t.Fatalf("expected trace_id in log entry, got %+v", entry)
	}
	if entry["service"] != "test-svc" {
		t.Fatalf("expected service in log entry, got %+v", entry)
	}
	if entry["msg"] != "request handled" {
		t.Fatalf("unexpected msg: %+v", entry)
	}
}

func TestRequestIDIsolatedFromTraceID(t *testing.T) {
	var buf bytes.Buffer
	logger := obs.NewLoggerWithWriter(config.LogConfig{
		Level:       "debug",
		Format:      "json",
		ServiceName: "test-svc",
	}, &buf)

	longReqID := strings.Repeat("r", obs.MaxTraceIDBytes+64)
	ctx := obs.WithRequestID(context.Background(), longReqID)
	if got := obs.TraceIDFromContext(ctx); got != "" {
		t.Fatalf("request ID leaked into TraceIDFromContext: %q", got)
	}
	if got := obs.TraceparentOrTraceID(ctx); got != "" {
		t.Fatalf("request ID leaked into TraceparentOrTraceID: %q", got)
	}
	if got := obs.RequestIDFromContext(ctx); got != longReqID {
		t.Fatalf("RequestIDFromContext length=%d, want %d", len(got), len(longReqID))
	}

	logger.InfoContext(ctx, "correlated request")
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("unmarshal json log: %v (raw=%s)", err, buf.String())
	}
	if _, hasTrace := entry["trace_id"]; hasTrace {
		t.Fatalf("expected no trace_id when only request_id is set, got %+v", entry)
	}
	gotReq, _ := entry["request_id"].(string)
	if len(gotReq) != obs.MaxTraceIDBytes {
		t.Fatalf("expected logged request_id to be bounded to %d bytes, got %d", obs.MaxTraceIDBytes, len(gotReq))
	}
}

func TestStartAdminServer(t *testing.T) {
	reg := prometheus.NewRegistry()
	counter := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "obs_test_requests_total",
		Help: "Test counter",
	})
	reg.MustRegister(counter)
	counter.Inc()

	var ready atomic.Bool
	ready.Store(true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var logBuf bytes.Buffer
	logger := obs.NewLoggerWithWriter(config.LogConfig{Level: "error", Format: "text"}, &logBuf)

	srv, err := obs.StartAdminServer(ctx, obs.AdminServerConfig{
		Addr:     "127.0.0.1:0",
		Logger:   logger,
		Gatherer: reg,
		ReadinessCheck: func(context.Context) error {
			if !ready.Load() {
				return errors.New("dependency down")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("StartAdminServer failed: %v", err)
	}

	baseURL := "http://" + srv.Addr()
	client := &http.Client{Timeout: 2 * time.Second}

	// /healthz
	resp, err := client.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", resp.StatusCode)
	}

	// /readyz healthy
	resp, err = client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /readyz, got %d", resp.StatusCode)
	}

	// /readyz unhealthy
	ready.Store(false)
	resp, err = client.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz (unhealthy) failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on /readyz, got %d", resp.StatusCode)
	}

	// /metrics
	resp, err = client.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "obs_test_requests_total 1") {
		t.Fatalf("unexpected /metrics response: status=%d body=%s", resp.StatusCode, string(body))
	}

	// Graceful shutdown on context cancel.
	cancel()
	select {
	case <-srv.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("admin server did not shut down after context cancellation")
	}
}
