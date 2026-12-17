package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type fakeProvider struct{}

func (fakeProvider) CollectGateways(context.Context) []GatewayNodeTelemetry {
	return []GatewayNodeTelemetry{
		{GatewayID: "gw-1", WSAddr: "ws://127.0.0.1:8881/ws", Ready: true, ActiveConnections: 42, Goroutines: 95},
	}
}
func (fakeProvider) CollectServices(context.Context) []ServiceHealth {
	return []ServiceHealth{{Name: "message-svc", Addr: "127.0.0.1:19102", Ready: true, Status: "healthy"}}
}
func (fakeProvider) CollectFailedTasks(context.Context) FailedTaskSummary {
	return FailedTaskSummary{
		MongoOutboxPending: 0,
		MongoOutboxFailed:  1,
		PGOutboxPending:    map[string]int64{"im_conversation": 0},
		PGOutboxFailed:     map[string]int64{"im_conversation": 0},
		KafkaDLQOffsets:    map[string]int64{"im.message.accepted.dlq": 2},
	}
}
func (fakeProvider) CollectStorage(context.Context) StorageSummary {
	return StorageSummary{
		PostgresDBSizeBytes: map[string]int64{"im_identity": 8192000},
		MongoMessagesCount:  1234,
		MongoOutboxCount:    12,
		RedisKeys:           55,
		RedisUsedMemory:     "2.4M",
		MinIOBucket:         "im-media",
		MinIOObjects:        18,
		MinIOTotalBytes:     204800,
	}
}
func (fakeProvider) TracingInfo() TracingSummary {
	return TracingSummary{JaegerUIURL: "http://127.0.0.1:16686", PrometheusUIURL: "http://127.0.0.1:9090"}
}

func TestOpsAdmin_AuthRolesAuditAndPrivacyByDefault(t *testing.T) {
	auditFile := filepath.Join(t.TempDir(), "audit.jsonl")
	srv := NewServer(Config{
		OperatorToken: "op-secret-123",
		ViewerToken:   "view-secret-456",
		AuditLogPath:  auditFile,
		Provider:      fakeProvider{},
	})

	// 1. Unauthenticated request must return 401 and still be audited.
	req := httptest.NewRequest(http.MethodGet, "/api/admin/overview", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// 2. Viewer can access overview but is forbidden (403) on operator-only audit stream.
	reqViewer := httptest.NewRequest(http.MethodGet, "/api/admin/overview", nil)
	reqViewer.Header.Set("Authorization", "Bearer view-secret-456")
	reqViewer.Header.Set("X-Ops-Actor", "alice-viewer")
	recViewer := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recViewer, reqViewer)
	if recViewer.Code != http.StatusOK {
		t.Fatalf("expected 200 for viewer overview, got %d", recViewer.Code)
	}
	bodyStr := recViewer.Body.String()
	if !strings.Contains(bodyStr, `"total_connections":42`) || !strings.Contains(bodyStr, "metadata-only") {
		t.Fatalf("unexpected overview payload: %s", bodyStr)
	}
	if strings.Contains(bodyStr, `"text_content"`) || strings.Contains(bodyStr, `"payload"`) {
		t.Fatalf("ops overview must never include message body fields: %s", bodyStr)
	}

	reqViewerAudit := httptest.NewRequest(http.MethodGet, "/api/admin/audit", nil)
	reqViewerAudit.Header.Set("Authorization", "Bearer view-secret-456")
	recViewerAudit := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recViewerAudit, reqViewerAudit)
	if recViewerAudit.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for viewer on /api/admin/audit, got %d", recViewerAudit.Code)
	}

	// 3. Operator can read audit log and sees all prior attempts persisted to JSONL.
	reqOpAudit := httptest.NewRequest(http.MethodGet, "/api/admin/audit", nil)
	reqOpAudit.Header.Set("Authorization", "Bearer op-secret-123")
	reqOpAudit.Header.Set("X-Ops-Actor", "bob-oncall")
	recOpAudit := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recOpAudit, reqOpAudit)
	if recOpAudit.Code != http.StatusOK {
		t.Fatalf("expected 200 for operator audit, got %d", recOpAudit.Code)
	}
	var auditResp struct {
		Count   int          `json:"count"`
		Entries []AuditEntry `json:"entries"`
	}
	if err := json.Unmarshal(recOpAudit.Body.Bytes(), &auditResp); err != nil {
		t.Fatalf("decode audit response: %v", err)
	}
	if auditResp.Count < 3 {
		t.Fatalf("expected at least 3 audited requests prior to response, got %d", auditResp.Count)
	}

	rawLog, err := os.ReadFile(auditFile)
	if err != nil {
		t.Fatalf("read audit log file: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawLog)), "\n")
	if len(lines) < 4 {
		t.Fatalf("expected 4 JSONL audit lines written on disk, got %d", len(lines))
	}
}
