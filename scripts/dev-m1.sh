#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_DIR="${ROOT_DIR}/bin"
RUN_DIR="${ROOT_DIR}/.run"
LOG_DIR="${RUN_DIR}/logs"
PID_DIR="${RUN_DIR}/pids"

# Configurable ReadFanout threshold (default 500; override e.g. GROUP_READ_FANOUT_THRESHOLD=3 for E2E demo)
GROUP_READ_FANOUT_THRESHOLD="${GROUP_READ_FANOUT_THRESHOLD:-500}"
GROUP_WRITE_FANOUT_HYSTERESIS="${GROUP_WRITE_FANOUT_HYSTERESIS:-}"

# M4 HA & Chaos tunables
SEQ_ALLOCATOR_MODE="${SEQ_ALLOCATOR_MODE:-redis}"
SEQ_SEGMENT_STEP="${SEQ_SEGMENT_STEP:-100}"
OUTBOX_BATCH_SIZE="${OUTBOX_BATCH_SIZE:-100}"
GATEWAY_RATE_LIMIT_RPS="${GATEWAY_RATE_LIMIT_RPS:-50}"
GATEWAY_RATE_LIMIT_BURST="${GATEWAY_RATE_LIMIT_BURST:-100}"
GATEWAY_SEND_BATCH_SIZE="${GATEWAY_SEND_BATCH_SIZE:-1}"
GATEWAY_CHAOS_ENABLED="${GATEWAY_CHAOS_ENABLED:-false}"

# Optional OpenTelemetry OTLP HTTP endpoint (e.g. http://127.0.0.1:4318 for Jaeger)
OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT:-}"

mkdir -p "${BIN_DIR}" "${LOG_DIR}" "${PID_DIR}"

build_all() {
  echo "==> Building all 12 Go microservices into ${BIN_DIR}..."
  (cd "${ROOT_DIR}" && \
    go build -o "${BIN_DIR}/identity-svc"     ./services/identity/cmd && \
    go build -o "${BIN_DIR}/relation-svc"     ./services/relation/cmd && \
    go build -o "${BIN_DIR}/group-svc"        ./services/group/cmd && \
    go build -o "${BIN_DIR}/media-svc"        ./services/media/cmd && \
    go build -o "${BIN_DIR}/search-svc"       ./services/search/cmd && \
    go build -o "${BIN_DIR}/push-svc"         ./services/push/cmd && \
    go build -o "${BIN_DIR}/message-svc"      ./services/message/cmd && \
    go build -o "${BIN_DIR}/conversation-svc" ./services/conversation/cmd && \
    go build -o "${BIN_DIR}/presence-svc"     ./services/presence/cmd/server && \
    go build -o "${BIN_DIR}/delivery-svc"     ./services/delivery/cmd/server && \
    go build -o "${BIN_DIR}/gateway-svc"      ./services/gateway/cmd/server && \
    go build -o "${BIN_DIR}/api-gateway"      ./services/api-gateway/cmd/server && \
    go build -o "${BIN_DIR}/cli-bench"        ./clients/cli-bench)
  echo "==> Build complete."
}

start_proc() {
  local name="$1"
  shift
  local pid_file="${PID_DIR}/${name}.pid"
  local log_file="${LOG_DIR}/${name}.log"

  if [[ -f "${pid_file}" ]] && kill -0 "$(cat "${pid_file}")" 2>/dev/null; then
    echo "  [skip] ${name} already running (pid=$(cat "${pid_file}"))"
    return 0
  fi

  nohup "$@" >"${log_file}" 2>&1 &
  local pid=$!
  echo "${pid}" >"${pid_file}"
  echo "  [start] ${name} (pid=${pid}, log=.run/logs/${name}.log)"
}

wait_http() {
  local name="$1"
  local url="$2"
  local retries="${3:-40}"
  for ((i = 1; i <= retries; i++)); do
    if curl -sf "${url}" >/dev/null 2>&1; then
      echo "  [ready] ${name} (${url})"
      return 0
    fi
    sleep 0.25
  done
  echo "  [FAIL] ${name} did not become ready at ${url}; tail log:" >&2
  tail -n 30 "${LOG_DIR}/${name}.log" >&2 || true
  return 1
}

cmd_up() {
  build_all

  echo "==> Starting full distributed IM cluster (13 processes, ReadFanoutThreshold=${GROUP_READ_FANOUT_THRESHOLD})..."
  # 1. Identity first so gateways & api-gateway can immediately fetch Ed25519 public key
  start_proc "identity-svc" env \
    IDENTITY_GRPC_ADDR=":9101" \
    IDENTITY_ADMIN_ADDR=":19101" \
    PG_DSN="postgres://im_user:im_pass@127.0.0.1:5432/im_identity?sslmode=disable" \
    REDIS_ADDR="127.0.0.1:6379" \
    KAFKA_BROKERS="127.0.0.1:19092" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/identity-svc"
  wait_http "identity-svc" "http://127.0.0.1:19101/healthz"

  # 2. Upstream domain, media & presence services
  start_proc "relation-svc" env \
    RELATION_GRPC_ADDR=":9106" \
    RELATION_ADMIN_ADDR=":19106" \
    PG_DSN="postgres://im_user:im_pass@127.0.0.1:5432/im_relation?sslmode=disable" \
    REDIS_ADDR="127.0.0.1:6379" \
    KAFKA_BROKERS="127.0.0.1:19092" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/relation-svc"

  start_proc "group-svc" env \
    GROUP_GRPC_ADDR=":9107" \
    GROUP_ADMIN_ADDR=":19107" \
    PG_DSN="postgres://im_user:im_pass@127.0.0.1:5432/im_group?sslmode=disable" \
    REDIS_ADDR="127.0.0.1:6379" \
    KAFKA_BROKERS="127.0.0.1:19092" \
    GROUP_READ_FANOUT_THRESHOLD="${GROUP_READ_FANOUT_THRESHOLD}" \
    GROUP_WRITE_FANOUT_HYSTERESIS="${GROUP_WRITE_FANOUT_HYSTERESIS}" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/group-svc"

  start_proc "media-svc" env \
    MEDIA_GRPC_ADDR=":9108" \
    MEDIA_ADMIN_ADDR=":19108" \
    PG_DSN="postgres://im_user:im_pass@127.0.0.1:5432/im_media?sslmode=disable" \
    MINIO_ENDPOINT="127.0.0.1:9000" \
    MINIO_ACCESS_KEY="im_minio" \
    MINIO_SECRET_KEY="im_minio_pass" \
    MINIO_BUCKET="im-media" \
    MINIO_USE_SSL="false" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/media-svc"

  start_proc "presence-svc" env \
    PRESENCE_GRPC_ADDR=":9104" \
    PRESENCE_ADMIN_ADDR=":19104" \
    REDIS_ADDR="127.0.0.1:6379" \
    ETCD_ENDPOINTS="127.0.0.1:2379" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/presence-svc"

  wait_http "relation-svc" "http://127.0.0.1:19106/healthz"
  wait_http "group-svc" "http://127.0.0.1:19107/healthz"
  wait_http "media-svc" "http://127.0.0.1:19108/healthz"
  wait_http "presence-svc" "http://127.0.0.1:19104/healthz"

  # 3. Core Messaging & Conversation services
  start_proc "message-svc" env \
    MESSAGE_GRPC_ADDR=":9102" \
    MESSAGE_ADMIN_ADDR=":19102" \
    MONGO_URI="mongodb://127.0.0.1:27017/im_message?replicaSet=rs0&directConnection=true" \
    MONGO_DB="im_message" \
    REDIS_ADDR="127.0.0.1:6379" \
    KAFKA_BROKERS="127.0.0.1:19092" \
    RELATION_ADDR="127.0.0.1:9106" \
    GROUP_ADDR="127.0.0.1:9107" \
    MEDIA_ADDR="127.0.0.1:9108" \
    SEQ_ALLOCATOR_MODE="${SEQ_ALLOCATOR_MODE}" \
    SEQ_SEGMENT_STEP="${SEQ_SEGMENT_STEP}" \
    OUTBOX_BATCH_SIZE="${OUTBOX_BATCH_SIZE}" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/message-svc"

  start_proc "conversation-svc" env \
    CONVERSATION_GRPC_ADDR=":9103" \
    CONVERSATION_ADMIN_ADDR=":19103" \
    PG_DSN="postgres://im_user:im_pass@127.0.0.1:5432/im_conversation?sslmode=disable" \
    REDIS_ADDR="127.0.0.1:6379" \
    KAFKA_BROKERS="127.0.0.1:19092" \
    GROUP_ADDR="127.0.0.1:9107" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/conversation-svc"

  wait_http "message-svc" "http://127.0.0.1:19102/healthz"
  wait_http "conversation-svc" "http://127.0.0.1:19103/healthz"

  # 4. Search (CQRS) & Offline Push workers
  start_proc "search-svc" env \
    SEARCH_GRPC_ADDR=":9109" \
    SEARCH_ADMIN_ADDR=":19109" \
    KAFKA_BROKERS="127.0.0.1:19092" \
    CONVERSATION_ADDR="127.0.0.1:9103" \
    OPENSEARCH_URL="http://127.0.0.1:9200" \
    SEARCH_BACKEND="auto" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/search-svc"

  start_proc "push-svc" env \
    PUSH_ADMIN_ADDR=":19110" \
    KAFKA_BROKERS="127.0.0.1:19092" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/push-svc"

  # 5. Dual Gateway nodes (gw-1 & gw-2)
  start_gateway_1

  start_proc "gateway-2" env \
    GATEWAY_ID="gw-2" \
    GATEWAY_WS_ADDR="127.0.0.1:8882" \
    GATEWAY_GRPC_ADDR="127.0.0.1:9082" \
    GATEWAY_ADVERTISE_GRPC_ADDR="127.0.0.1:9082" \
    GATEWAY_ADVERTISE_WS_ADDR="ws://127.0.0.1:8882/ws" \
    GATEWAY_ADMIN_ADDR="127.0.0.1:18082" \
    GATEWAY_RATE_LIMIT_RPS="${GATEWAY_RATE_LIMIT_RPS}" \
    GATEWAY_RATE_LIMIT_BURST="${GATEWAY_RATE_LIMIT_BURST}" \
    GATEWAY_SEND_BATCH_SIZE="${GATEWAY_SEND_BATCH_SIZE}" \
    GATEWAY_CHAOS_ENABLED="${GATEWAY_CHAOS_ENABLED}" \
    IDENTITY_ADDR="127.0.0.1:9101" \
    MESSAGE_ADDR="127.0.0.1:9102" \
    CONVERSATION_ADDR="127.0.0.1:9103" \
    PRESENCE_ADDR="127.0.0.1:9104" \
    REDIS_ADDR="127.0.0.1:6379" \
    ETCD_ENDPOINTS="127.0.0.1:2379" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/gateway-svc"

  # 6. Delivery router & API Gateway
  start_proc "delivery-svc" env \
    DELIVERY_ADMIN_ADDR=":19105" \
    KAFKA_BROKERS="127.0.0.1:19092" \
    PRESENCE_ADDR="127.0.0.1:9104" \
    GROUP_ADDR="127.0.0.1:9107" \
    CONVERSATION_ADDR="127.0.0.1:9103" \
    ETCD_ENDPOINTS="127.0.0.1:2379" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/delivery-svc"

  start_proc "api-gateway" env \
    API_HTTP_ADDR=":8080" \
    API_ADMIN_ADDR=":18080" \
    IDENTITY_ADDR="127.0.0.1:9101" \
    RELATION_ADDR="127.0.0.1:9106" \
    GROUP_ADDR="127.0.0.1:9107" \
    MEDIA_ADDR="127.0.0.1:9108" \
    SEARCH_ADDR="127.0.0.1:9109" \
    MESSAGE_ADDR="127.0.0.1:9102" \
    CONVERSATION_ADDR="127.0.0.1:9103" \
    ETCD_ENDPOINTS="127.0.0.1:2379" \
    REDIS_ADDR="127.0.0.1:6379" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/api-gateway"

  wait_http "search-svc" "http://127.0.0.1:19109/healthz"
  wait_http "push-svc" "http://127.0.0.1:19110/healthz"
  wait_http "gateway-1" "http://127.0.0.1:18081/healthz"
  wait_http "gateway-2" "http://127.0.0.1:18082/healthz"
  wait_http "delivery-svc" "http://127.0.0.1:19105/healthz"
  wait_http "api-gateway" "http://127.0.0.1:8080/healthz"

  echo ""
  echo "[OK] Full distributed IM cluster (13 processes) is UP!"
  echo "  - API Gateway : http://127.0.0.1:8080"
  echo "  - Gateway 1   : ws://127.0.0.1:8881/ws (gRPC :9081)"
  echo "  - Gateway 2   : ws://127.0.0.1:8882/ws (gRPC :9082)"
  echo "  - Services    : identity:9101 message:9102 conv:9103 presence:9104 relation:9106 group:9107 media:9108 search:9109"
  echo "  - Push Debug  : http://127.0.0.1:19110/debug/pushes"
  echo "  - Logs        : .run/logs/*.log"
}

cmd_down() {
  echo "==> Stopping distributed IM cluster..."
  shopt -s nullglob
  for pid_file in "${PID_DIR}"/*.pid; do
    name="$(basename "${pid_file}" .pid)"
    pid="$(cat "${pid_file}")"
    if kill -0 "${pid}" 2>/dev/null; then
      kill -TERM "${pid}" 2>/dev/null || true
      echo "  [stop] ${name} (pid=${pid})"
    fi
    rm -f "${pid_file}"
  done
  sleep 0.5
  echo "[OK] Stopped."
}

cmd_status() {
  shopt -s nullglob
  local found=0
  for pid_file in "${PID_DIR}"/*.pid; do
    found=1
    name="$(basename "${pid_file}" .pid)"
    pid="$(cat "${pid_file}")"
    if kill -0 "${pid}" 2>/dev/null; then
      printf "  %-18s RUNNING (pid=%s)\n" "${name}" "${pid}"
    else
      printf "  %-18s DEAD    (stale pid=%s)\n" "${name}" "${pid}"
    fi
  done
  if [[ "${found}" -eq 0 ]]; then
    echo "  No cluster processes recorded."
  fi
}

start_gateway_1() {
  start_proc "gateway-1" env \
    GATEWAY_ID="gw-1" \
    GATEWAY_WS_ADDR="127.0.0.1:8881" \
    GATEWAY_GRPC_ADDR="127.0.0.1:9081" \
    GATEWAY_ADVERTISE_GRPC_ADDR="127.0.0.1:9081" \
    GATEWAY_ADVERTISE_WS_ADDR="ws://127.0.0.1:8881/ws" \
    GATEWAY_ADMIN_ADDR="127.0.0.1:18081" \
    GATEWAY_RATE_LIMIT_RPS="${GATEWAY_RATE_LIMIT_RPS}" \
    GATEWAY_RATE_LIMIT_BURST="${GATEWAY_RATE_LIMIT_BURST}" \
    GATEWAY_SEND_BATCH_SIZE="${GATEWAY_SEND_BATCH_SIZE}" \
    GATEWAY_CHAOS_ENABLED="${GATEWAY_CHAOS_ENABLED}" \
    IDENTITY_ADDR="127.0.0.1:9101" \
    MESSAGE_ADDR="127.0.0.1:9102" \
    CONVERSATION_ADDR="127.0.0.1:9103" \
    PRESENCE_ADDR="127.0.0.1:9104" \
    REDIS_ADDR="127.0.0.1:6379" \
    ETCD_ENDPOINTS="127.0.0.1:2379" \
    OTEL_EXPORTER_OTLP_ENDPOINT="${OTEL_EXPORTER_OTLP_ENDPOINT}" \
    "${BIN_DIR}/gateway-svc"
}

cmd_start_gw1() {
  start_gateway_1
  wait_http "gateway-1" "http://127.0.0.1:18081/healthz"
}

case "${1:-up}" in
  up)        cmd_up ;;
  down)      cmd_down ;;
  status)    cmd_status ;;
  start-gw1) cmd_start_gw1 ;;
  *)
    echo "Usage: $0 {up|down|status|start-gw1}" >&2
    exit 1
    ;;
esac
