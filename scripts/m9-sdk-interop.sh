#!/usr/bin/env bash
set -euo pipefail

# M9 Cross-SDK Interoperability Verification:
# Headless Node.js TypeScript SDK (@im-ddd/sdk) on gateway-1 <-> Go SDK (sdk/go/imclient) on gateway-2

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

API_URL="${API_URL:-http://127.0.0.1:8080}"
GW1_WS="${GW1_WS:-ws://127.0.0.1:8881/ws}"
GW2_WS="${GW2_WS:-ws://127.0.0.1:8882/ws}"
RUN_TAG="m9_$(date +%s)"
TS_USER="${RUN_TAG}_ts"
GO_USER="${RUN_TAG}_go"
IM_PASS="Passw0rd!"

echo "=== [M9] Building @im-ddd/sdk (TS) and Go SDK CLI ==="
(cd "$ROOT_DIR/sdk/ts" && npm run typecheck && npm test && npm run build)
go test -race ./sdk/go/...
go build -o "$ROOT_DIR/.run/go-sdk-chat" ./sdk/go/examples/chat

STARTED_CLUSTER=0
if ! curl -fsS "$API_URL/healthz" >/dev/null 2>&1; then
  echo "=== [M9] Starting live cluster via dev-m1.sh ==="
  ./scripts/dev-m1.sh up
  STARTED_CLUSTER=1
fi

cleanup() {
  if [[ "$STARTED_CLUSTER" == "1" ]]; then
    ./scripts/dev-m1.sh down >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# Pre-register both accounts so lookups succeed regardless of startup order
curl -fsS -X POST "$API_URL/api/v1/auth/register" \
  -H 'Content-Type: application/json' \
  -d "{\"username\":\"$TS_USER\",\"password\":\"$IM_PASS\",\"nickname\":\"TS SDK Peer\"}" >/dev/null
curl -fsS -X POST "$API_URL/api/v1/auth/register" \
  -H 'Content-Type: application/json' \
  -d "{\"username\":\"$GO_USER\",\"password\":\"$IM_PASS\",\"nickname\":\"Go SDK Peer\"}" >/dev/null

echo "=== [M9] Phase 1: Live TS SDK (gw-1) <-> Go SDK (gw-2) bidirectional chat + read receipt ==="
"$ROOT_DIR/.run/go-sdk-chat" \
  -api "$API_URL" -ws "$GW2_WS" \
  -user "$GO_USER" -pass "$IM_PASS" -peer "$TS_USER" \
  -send "hello-from-go-sdk" -expect 1 -timeout 20 &
GO_PID=$!

sleep 0.6

API_BASE_URL="$API_URL" WS_URL="$GW1_WS" \
  TS_USER="$TS_USER" GO_USER="$GO_USER" IM_PASS="$IM_PASS" MODE="phase1" \
  node "$ROOT_DIR/sdk/ts/examples/interop-peer.mjs"

wait "$GO_PID"

echo "=== [M9] Phase 2: TS SDK offline while Go SDK sends 2 messages, then TS SDK syncAll() catch-up ==="
"$ROOT_DIR/.run/go-sdk-chat" \
  -api "$API_URL" -ws "$GW2_WS" \
  -user "$GO_USER" -pass "$IM_PASS" -peer "$TS_USER" \
  -send "offline-from-go-1" -timeout 15
"$ROOT_DIR/.run/go-sdk-chat" \
  -api "$API_URL" -ws "$GW2_WS" \
  -user "$GO_USER" -pass "$IM_PASS" -peer "$TS_USER" \
  -send "offline-from-go-2" -timeout 15

API_BASE_URL="$API_URL" WS_URL="$GW1_WS" \
  TS_USER="$TS_USER" GO_USER="$GO_USER" IM_PASS="$IM_PASS" MODE="phase2-catchup" \
  node "$ROOT_DIR/sdk/ts/examples/interop-peer.mjs"

echo "=== [M9] Cross-SDK Interoperability PASSED (TS gw-1 <-> Go gw-2 + offline catch-up) ==="
