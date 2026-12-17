package admin

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// Role distinguishes read-only viewers from privileged operators.
type Role string

const (
	RoleAnonymous Role = "anonymous"
	RoleViewer    Role = "viewer"
	RoleOperator  Role = "operator"
)

// GatewayNodeTelemetry summarizes one gateway node's live connection and resource status.
type GatewayNodeTelemetry struct {
	GatewayID         string  `json:"gateway_id"`
	WSAddr            string  `json:"ws_addr"`
	GRPCAddr          string  `json:"grpc_addr"`
	AdminAddr         string  `json:"admin_addr"`
	Ready             bool    `json:"ready"`
	Draining          bool    `json:"draining"`
	ActiveConnections float64 `json:"active_connections"`
	Goroutines        float64 `json:"goroutines"`
	HeapAllocBytes    float64 `json:"heap_alloc_bytes"`
	ResidentBytes     float64 `json:"resident_bytes"`
	SendBatchesTotal  float64 `json:"send_batches_total"`
	Error             string  `json:"error,omitempty"`
}

// ServiceHealth captures one microservice's liveness/readiness probe result.
type ServiceHealth struct {
	Name   string `json:"name"`
	Addr   string `json:"addr"`
	Ready  bool   `json:"ready"`
	Status string `json:"status"`
}

// FailedTaskSummary summarizes failed/pending outbox tasks and Kafka DLQ backlogs (metadata only, no message bodies).
type FailedTaskSummary struct {
	MongoOutboxPending int64            `json:"mongo_outbox_pending"`
	MongoOutboxFailed  int64            `json:"mongo_outbox_failed"`
	PGOutboxPending    map[string]int64 `json:"pg_outbox_pending"`
	PGOutboxFailed     map[string]int64 `json:"pg_outbox_failed"`
	KafkaDLQOffsets    map[string]int64 `json:"kafka_dlq_offsets"`
	Errors             []string         `json:"errors,omitempty"`
}

// StorageSummary summarizes operational storage footprint without ever exposing message content.
type StorageSummary struct {
	PostgresDBSizeBytes map[string]int64 `json:"postgres_db_size_bytes"`
	MongoMessagesCount  int64            `json:"mongo_messages_count"`
	MongoOutboxCount    int64            `json:"mongo_outbox_count"`
	RedisKeys           int64            `json:"redis_keys"`
	RedisUsedMemory     string           `json:"redis_used_memory"`
	MinIOBucket         string           `json:"minio_bucket"`
	MinIOObjects        int64            `json:"minio_objects"`
	MinIOTotalBytes     int64            `json:"minio_total_bytes"`
	Errors              []string         `json:"errors,omitempty"`
}

// TracingSummary exposes tracing/metrics portal endpoints and active trace collector status.
type TracingSummary struct {
	JaegerUIURL     string `json:"jaeger_ui_url"`
	PrometheusUIURL string `json:"prometheus_ui_url"`
	GrafanaUIURL    string `json:"grafana_ui_url"`
}

// AuditEntry records one authorized or rejected ops console access.
type AuditEntry struct {
	Timestamp  string `json:"timestamp"`
	Actor      string `json:"actor"`
	Role       Role   `json:"role"`
	Method     string `json:"method"`
	Path       string `json:"path"`
	StatusCode int    `json:"status_code"`
	DurationMs int64  `json:"duration_ms"`
	RemoteAddr string `json:"remote_addr"`
}

// Provider supplies live operational telemetry to the admin HTTP server.
type Provider interface {
	CollectGateways(ctx context.Context) []GatewayNodeTelemetry
	CollectServices(ctx context.Context) []ServiceHealth
	CollectFailedTasks(ctx context.Context) FailedTaskSummary
	CollectStorage(ctx context.Context) StorageSummary
	TracingInfo() TracingSummary
}

// Config configures the authorized ops-admin HTTP server.
type Config struct {
	OperatorToken string
	ViewerToken   string
	AuditLogPath  string
	Logger        *slog.Logger
	Provider      Provider
}

// Server serves the independent authorized ops console and JSON APIs.
type Server struct {
	cfg     Config
	handler http.Handler

	auditMu  sync.RWMutex
	auditLog []AuditEntry
}

const maxAuditEntries = 200

// NewServer constructs an authorized ops-admin HTTP server.
func NewServer(cfg Config) *Server {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	s := &Server{
		cfg:      cfg,
		auditLog: make([]AuditEntry, 0, 64),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /", s.handleIndex)

	// Authorized ops telemetry endpoints (viewer or operator).
	mux.Handle("GET /api/admin/overview", s.authorize(RoleViewer, http.HandlerFunc(s.handleOverview)))
	mux.Handle("GET /api/admin/connections", s.authorize(RoleViewer, http.HandlerFunc(s.handleConnections)))
	mux.Handle("GET /api/admin/failed-tasks", s.authorize(RoleViewer, http.HandlerFunc(s.handleFailedTasks)))
	mux.Handle("GET /api/admin/storage", s.authorize(RoleViewer, http.HandlerFunc(s.handleStorage)))

	// Operator-only audit stream endpoint.
	mux.Handle("GET /api/admin/audit", s.authorize(RoleOperator, http.HandlerFunc(s.handleAudit)))

	s.handler = mux
	return s
}

// Handler returns the root http.Handler.
func (s *Server) Handler() http.Handler {
	return s.handler
}

func (s *Server) authenticate(r *http.Request) (Role, string) {
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(strings.ToLower(authz), "bearer ") {
		return RoleAnonymous, "anonymous"
	}
	token := strings.TrimSpace(authz[len("bearer "):])
	if token == "" {
		return RoleAnonymous, "anonymous"
	}
	actor := strings.TrimSpace(r.Header.Get("X-Ops-Actor"))
	if actor == "" {
		actor = "token-user"
	}
	if s.cfg.OperatorToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.OperatorToken)) == 1 {
		return RoleOperator, actor
	}
	if s.cfg.ViewerToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.ViewerToken)) == 1 {
		return RoleViewer, actor
	}
	return RoleAnonymous, "invalid-token"
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) authorize(minRole Role, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		role, actor := s.authenticate(r)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}

		defer func() {
			entry := AuditEntry{
				Timestamp:  time.Now().UTC().Format(time.RFC3339),
				Actor:      actor,
				Role:       role,
				Method:     r.Method,
				Path:       r.URL.Path,
				StatusCode: rec.status,
				DurationMs: time.Since(start).Milliseconds(),
				RemoteAddr: r.RemoteAddr,
			}
			s.recordAudit(entry)
		}()

		if role == RoleAnonymous {
			writeJSON(rec, http.StatusUnauthorized, map[string]string{"error": "unauthorized: valid Bearer token required"})
			return
		}
		if minRole == RoleOperator && role != RoleOperator {
			writeJSON(rec, http.StatusForbidden, map[string]string{"error": "forbidden: operator role required"})
			return
		}
		next.ServeHTTP(rec, r)
	})
}

func (s *Server) recordAudit(entry AuditEntry) {
	s.auditMu.Lock()
	if len(s.auditLog) >= maxAuditEntries {
		copy(s.auditLog, s.auditLog[1:])
		s.auditLog[len(s.auditLog)-1] = entry
	} else {
		s.auditLog = append(s.auditLog, entry)
	}
	s.auditMu.Unlock()

	s.cfg.Logger.Info("ops_admin_audit",
		slog.String("actor", entry.Actor),
		slog.String("role", string(entry.Role)),
		slog.String("method", entry.Method),
		slog.String("path", entry.Path),
		slog.Int("status", entry.StatusCode),
		slog.Int64("duration_ms", entry.DurationMs),
		slog.String("remote_addr", entry.RemoteAddr),
	)

	if p := strings.TrimSpace(s.cfg.AuditLogPath); p != "" {
		if raw, err := json.Marshal(entry); err == nil {
			if f, openErr := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); openErr == nil {
				_, _ = f.Write(append(raw, '\n'))
				_ = f.Close()
			}
		}
	}
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	gateways := s.cfg.Provider.CollectGateways(ctx)
	var totalConns float64
	for _, g := range gateways {
		totalConns += g.ActiveConnections
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"generated_at":       time.Now().UTC().Format(time.RFC3339),
		"privacy_policy":     "metadata-only: message bodies are never queried or displayed",
		"total_connections":  totalConns,
		"gateways":           gateways,
		"services":           s.cfg.Provider.CollectServices(ctx),
		"tracing":            s.cfg.Provider.TracingInfo(),
		"failed_tasks":       s.cfg.Provider.CollectFailedTasks(ctx),
		"storage":            s.cfg.Provider.CollectStorage(ctx),
	})
}

func (s *Server) handleConnections(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	writeJSON(w, http.StatusOK, map[string]any{
		"generated_at": time.Now().UTC().Format(time.RFC3339),
		"gateways":     s.cfg.Provider.CollectGateways(ctx),
	})
}

func (s *Server) handleFailedTasks(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	writeJSON(w, http.StatusOK, s.cfg.Provider.CollectFailedTasks(ctx))
}

func (s *Server) handleStorage(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	writeJSON(w, http.StatusOK, s.cfg.Provider.CollectStorage(ctx))
}

func (s *Server) handleAudit(w http.ResponseWriter, _ *http.Request) {
	s.auditMu.RLock()
	out := make([]AuditEntry, len(s.auditLog))
	copy(out, s.auditLog)
	s.auditMu.RUnlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"count":   len(out),
		"entries": out,
	})
}

func (s *Server) handleIndex(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(indexHTML))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

const indexHTML = `<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>IM-DDD Ops Admin Console</title>
  <style>
    body{font-family:system-ui,-apple-system,sans-serif;background:#0f172a;color:#e2e8f0;margin:0;padding:24px}
    .wrap{max-width:1100px;margin:0 auto}
    h1{font-size:20px;margin:0 0 8px}
    .note{font-size:12px;color:#94a3b8;margin-bottom:16px}
    .bar{display:flex;gap:8px;margin-bottom:16px;flex-wrap:wrap}
    input{background:#1e293b;border:1px solid #334155;color:#f8fafc;padding:8px 12px;border-radius:8px;min-width:260px}
    button{background:#4f46e5;color:#fff;border:none;padding:8px 14px;border-radius:8px;cursor:pointer;font-weight:600}
    button:hover{background:#6366f1}
    .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:14px}
    .card{background:#1e293b;border:1px solid #334155;border-radius:12px;padding:14px}
    .card h2{font-size:14px;margin:0 0 10px;color:#a5b4fc}
    pre{background:#020617;padding:10px;border-radius:8px;overflow:auto;font-size:12px;max-height:280px;margin:0}
    .err{color:#fca5a5;font-size:13px;margin-bottom:12px}
  </style>
</head>
<body>
<div class="wrap">
  <h1>IM-DDD 独立运维控制台（仅展示元数据，不暴露消息正文）</h1>
  <div class="note">所有访问均需 Bearer Token 授权并写入结构化审计日志。</div>
  <div class="bar">
    <input id="tok" type="password" placeholder="输入 Operator / Viewer Bearer Token" />
    <input id="actor" type="text" placeholder="操作人标识 (可选，如 ops-oncall)" value="ops-console" />
    <button onclick="loadAll()">刷新集群视图</button>
    <button onclick="loadAudit()">查看审计日志 (Operator)</button>
  </div>
  <div id="err" class="err"></div>
  <div class="grid">
    <div class="card"><h2>网关连接与排水状态</h2><pre id="gateways">等待认证...</pre></div>
    <div class="card"><h2>微服务健康与追踪入口</h2><pre id="services">等待认证...</pre></div>
    <div class="card"><h2>失败任务（Outbox &amp; Kafka DLQ）</h2><pre id="failed">等待认证...</pre></div>
    <div class="card"><h2>存储水位（PG / Mongo / Redis / MinIO）</h2><pre id="storage">等待认证...</pre></div>
    <div class="card" style="grid-column:1/-1"><h2>操作审计日志</h2><pre id="audit">点击「查看审计日志」加载</pre></div>
  </div>
</div>
<script>
async function api(path) {
  const tok = document.getElementById('tok').value.trim();
  const actor = document.getElementById('actor').value.trim() || 'ops-console';
  const res = await fetch(path, { headers: { 'Authorization': 'Bearer ' + tok, 'X-Ops-Actor': actor } });
  const body = await res.json();
  if (!res.ok) throw new Error(res.status + ' ' + (body.error || 'request failed'));
  return body;
}
async function loadAll() {
  document.getElementById('err').textContent = '';
  try {
    const ov = await api('/api/admin/overview');
    document.getElementById('gateways').textContent = JSON.stringify({ total_connections: ov.total_connections, gateways: ov.gateways }, null, 2);
    document.getElementById('services').textContent = JSON.stringify({ services: ov.services, tracing: ov.tracing }, null, 2);
    document.getElementById('failed').textContent = JSON.stringify(ov.failed_tasks, null, 2);
    document.getElementById('storage').textContent = JSON.stringify(ov.storage, null, 2);
  } catch (e) { document.getElementById('err').textContent = e.message; }
}
async function loadAudit() {
  document.getElementById('err').textContent = '';
  try {
    const data = await api('/api/admin/audit');
    document.getElementById('audit').textContent = JSON.stringify(data, null, 2);
  } catch (e) { document.getElementById('err').textContent = e.message; }
}
</script>
</body>
</html>`
