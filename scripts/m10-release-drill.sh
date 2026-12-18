#!/usr/bin/env bash
set -euo pipefail

# M10 Production Release Drills:
#   1. Static SECURITY.md & Helm compliance check
#   2. Versioned migration fresh deploy + idempotent re-run + status verification
#   3. Fresh TLS 1.3 / WSS cluster deploy (HTTPS api-gateway + WSS gw-1/gw-2 + HTTPS ops-admin via *_FILE secret)
#   4. Canary upgrade (v1.0.0 -> v1.0.1-canary) + zero-loss graceful drain rollback
#   5. Full PostgreSQL + MongoDB backup and isolated disaster recovery verification

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

COMPOSE_INFRA="docker compose -f deployments/compose/docker-compose.infra.yml"
DRILL_DIR="$(mktemp -d /tmp/im-ddd-m10-drill.XXXXXX)"
RUN_TAG="m10_$(date +%s)"
PASS="Passw0rd!"
PIDS=()

now_ms() {
  python3 -c 'import time; print(int(time.time()*1000))'
}

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  sleep 0.4
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
  done
  ./scripts/dev-m1.sh down >/dev/null 2>&1 || true
  # Clean up temporary DR & fresh-deploy databases
  for db in m10_fresh_im_identity m10_fresh_im_relation m10_fresh_im_group m10_fresh_im_conversation m10_fresh_im_media im_identity_m10_dr; do
    $COMPOSE_INFRA exec -T postgres psql -U im_user -d postgres -c "DROP DATABASE IF EXISTS \"${db}\" WITH (FORCE);" >/dev/null 2>&1 || true
  done
  $COMPOSE_INFRA exec -T mongodb mongosh --quiet --eval '
    db.getSiblingDB("im_message_m10_fresh").dropDatabase();
    db.getSiblingDB("im_message_m10_dr").dropDatabase();
  ' >/dev/null 2>&1 || true
  rm -rf "$DRILL_DIR"
}
trap cleanup EXIT

echo "============================================================"
echo "  M10 Drill 0: SECURITY.md & Helm Hardening Audit"
echo "============================================================"
./scripts/security-check.sh

echo ""
echo "============================================================"
echo "  M10 Drill 1: Versioned Migrations (Fresh Deploy & Idempotent Re-run)"
echo "============================================================"
T0=$(now_ms)
./scripts/migrate.sh --db-prefix m10_fresh_ --mongo-db im_message_m10_fresh
T1=$(now_ms)
FRESH_MIGRATE_MS=$((T1 - T0))
echo "[M10] Fresh versioned migration (5 PG DBs + MongoDB) completed in ${FRESH_MIGRATE_MS} ms"

echo "--> Re-running migrations to verify idempotent skip + SHA-256 checksum check:"
RERUN_OUT="$(./scripts/migrate.sh --db-prefix m10_fresh_ --mongo-db im_message_m10_fresh)"
echo "$RERUN_OUT" | grep -E '\[skip\]|\[OK\]'
if echo "$RERUN_OUT" | grep -q '\[apply\]'; then
  echo "[FAIL] Re-run unexpectedly re-applied migrations!" >&2
  exit 1
fi
echo "[PASS] Idempotent re-run skipped all already-applied versions with matching checksums"

# Ensure default databases also have schema_migrations recorded
./scripts/migrate.sh >/dev/null

echo ""
echo "============================================================"
echo "  M10 Drill 2: Fresh TLS 1.3 / WSS Deploy & End-to-End Verification"
echo "============================================================"
# Generate temporary Root CA + server certificate with SAN for 127.0.0.1 and localhost (compatible with LibreSSL & OpenSSL)
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout "$DRILL_DIR/ca.key" -out "$DRILL_DIR/ca.crt" -days 1 \
  -subj "/CN=im-ddd-m10-drill-ca" 2>/dev/null

cat > "$DRILL_DIR/server.ext" <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
EOF

openssl req -newkey rsa:2048 -nodes \
  -keyout "$DRILL_DIR/server.key" -out "$DRILL_DIR/server.csr" \
  -subj "/CN=localhost" 2>/dev/null

openssl x509 -req -in "$DRILL_DIR/server.csr" -CA "$DRILL_DIR/ca.crt" -CAkey "$DRILL_DIR/ca.key" \
  -CAcreateserial -out "$DRILL_DIR/server.crt" -days 1 -extfile "$DRILL_DIR/server.ext" 2>/dev/null

# Secret files for ops-admin (*_FILE secret injection)
printf "m10-operator-secret-token\n" > "$DRILL_DIR/ops_op_token"
printf "m10-viewer-secret-token\n" > "$DRILL_DIR/ops_view_token"
chmod 600 "$DRILL_DIR/ops_op_token" "$DRILL_DIR/ops_view_token"

# Build services & Go SDK CLI
go build -o "$ROOT_DIR/bin/ops-admin" ./services/ops-admin/cmd/server
go build -o "$DRILL_DIR/go-sdk-chat" ./sdk/go/examples/chat

# Start core backend cluster
./scripts/dev-m1.sh up

# Stop plaintext api-gateway / gateways so edge runs exclusively over TLS 1.3 / WSS
for p in api-gateway gateway-1 gateway-2; do
  if [[ -f ".run/pids/${p}.pid" ]]; then
    kill -TERM "$(cat ".run/pids/${p}.pid")" 2>/dev/null || true
  fi
done
sleep 1

# Launch TLS 1.3 edge instances (api-gateway HTTPS :18443, gw-tls-1 WSS :18881, gw-tls-2 WSS :18882, ops-admin HTTPS :18490)
TLS_CERT_FILE="$DRILL_DIR/server.crt" TLS_KEY_FILE="$DRILL_DIR/server.key" TLS_MIN_VERSION="1.3" \
  API_HTTP_ADDR=":18443" API_ADMIN_ADDR=":28080" \
  ./bin/api-gateway >"$DRILL_DIR/api-gateway-tls.log" 2>&1 &
PIDS+=($!)

TLS_CERT_FILE="$DRILL_DIR/server.crt" TLS_KEY_FILE="$DRILL_DIR/server.key" TLS_MIN_VERSION="1.3" \
  GATEWAY_ID="gw-tls-1" GATEWAY_RELEASE_VERSION="1.0.0" GATEWAY_CHAOS_ENABLED="false" \
  GATEWAY_WS_ADDR=":18881" GATEWAY_GRPC_ADDR=":19081" GATEWAY_ADMIN_ADDR=":28081" \
  GATEWAY_ADVERTISE_GRPC_ADDR="127.0.0.1:19081" GATEWAY_ADVERTISE_WS_ADDR="wss://127.0.0.1:18881/ws" \
  GATEWAY_SEND_BATCH_SIZE="32" GATEWAY_DRAIN_GRACE="300ms" \
  ./bin/gateway-svc >"$DRILL_DIR/gw-tls-1.log" 2>&1 &
PIDS+=($!)

TLS_CERT_FILE="$DRILL_DIR/server.crt" TLS_KEY_FILE="$DRILL_DIR/server.key" TLS_MIN_VERSION="1.3" \
  GATEWAY_ID="gw-tls-2" GATEWAY_RELEASE_VERSION="1.0.0" GATEWAY_CHAOS_ENABLED="false" \
  GATEWAY_WS_ADDR=":18882" GATEWAY_GRPC_ADDR=":19082" GATEWAY_ADMIN_ADDR=":28082" \
  GATEWAY_ADVERTISE_GRPC_ADDR="127.0.0.1:19082" GATEWAY_ADVERTISE_WS_ADDR="wss://127.0.0.1:18882/ws" \
  GATEWAY_SEND_BATCH_SIZE="32" GATEWAY_DRAIN_GRACE="300ms" \
  ./bin/gateway-svc >"$DRILL_DIR/gw-tls-2.log" 2>&1 &
PIDS+=($!)

TLS_CERT_FILE="$DRILL_DIR/server.crt" TLS_KEY_FILE="$DRILL_DIR/server.key" TLS_MIN_VERSION="1.3" \
  OPS_ADMIN_ADDR=":18490" \
  OPS_ADMIN_TOKEN_FILE="$DRILL_DIR/ops_op_token" \
  OPS_VIEWER_TOKEN_FILE="$DRILL_DIR/ops_view_token" \
  OPS_AUDIT_LOG_PATH="$DRILL_DIR/ops-audit.jsonl" \
  OPS_GATEWAY_ADMIN_ADDRS="gw-tls-1=127.0.0.1:28081,gw-tls-2=127.0.0.1:28082" \
  ./bin/ops-admin >"$DRILL_DIR/ops-admin-tls.log" 2>&1 &
PIDS+=($!)

for pair in "28080:api-gateway-tls.log" "28081:gw-tls-1.log" "28082:gw-tls-2.log"; do
  port="${pair%%:*}"
  logf="${pair##*:}"
  ok=0
  for i in $(seq 1 40); do
    if curl -fsS "http://127.0.0.1:${port}/readyz" >/dev/null 2>&1; then ok=1; break; fi
    sleep 0.2
  done
  if [[ "$ok" != "1" ]]; then
    echo "[FAIL] Port ${port} never became ready. Log (${logf}):" >&2
    cat "$DRILL_DIR/$logf" >&2
    exit 1
  fi
done
ok=0
for i in $(seq 1 40); do
  if curl -fsS --cacert "$DRILL_DIR/ca.crt" "https://127.0.0.1:18490/healthz" >/dev/null 2>&1; then ok=1; break; fi
  sleep 0.2
done
if [[ "$ok" != "1" ]]; then
  echo "[FAIL] ops-admin HTTPS never became ready:" >&2
  cat "$DRILL_DIR/ops-admin-tls.log" >&2
  exit 1
fi

# Verify TLS 1.3 handshake + chaos hook disabled (404) + ops-admin HTTPS auth (401 / 403 / 200)
TLS_PROTO=$(curl -fsS --cacert "$DRILL_DIR/ca.crt" -w "%{ssl_verify_result}:%{http_code}" -o /dev/null "https://127.0.0.1:18443/healthz")
echo "[PASS] HTTPS api-gateway /healthz verified (ssl_verify:status = ${TLS_PROTO})"

CHAOS_STATUS=$(curl -sS --cacert "$DRILL_DIR/ca.crt" -o /dev/null -w "%{http_code}" "https://127.0.0.1:18881/debug/chaos/drop-seq")
if [[ "$CHAOS_STATUS" != "404" ]]; then
  echo "[FAIL] Expected chaos endpoint 404 when disabled, got $CHAOS_STATUS" >&2
  exit 1
fi
echo "[PASS] Chaos endpoint disabled in prod profile (HTTP 404)"

OPS_UNAUTH=$(curl -sS --cacert "$DRILL_DIR/ca.crt" -o /dev/null -w "%{http_code}" "https://127.0.0.1:18490/api/admin/overview")
OPS_VIEWER_AUDIT=$(curl -sS --cacert "$DRILL_DIR/ca.crt" -H "Authorization: Bearer m10-viewer-secret-token" -o /dev/null -w "%{http_code}" "https://127.0.0.1:18490/api/admin/audit")
OPS_OP_OK=$(curl -sS --cacert "$DRILL_DIR/ca.crt" -H "Authorization: Bearer m10-operator-secret-token" -o /dev/null -w "%{http_code}" "https://127.0.0.1:18490/api/admin/overview")
if [[ "$OPS_UNAUTH" != "401" || "$OPS_VIEWER_AUDIT" != "403" || "$OPS_OP_OK" != "200" ]]; then
  echo "[FAIL] ops-admin HTTPS auth check failed: unauth=$OPS_UNAUTH viewer_audit=$OPS_VIEWER_AUDIT op=$OPS_OP_OK" >&2
  exit 1
fi
echo "[PASS] HTTPS ops-admin (_FILE secrets) auth verified: unauth=401, viewer_audit=403, operator=200"

# Register 2 users over HTTPS and exchange encrypted WSS messages across gw-tls-1 <-> gw-tls-2
U1="${RUN_TAG}_alice"
U2="${RUN_TAG}_bob"
curl -fsS --cacert "$DRILL_DIR/ca.crt" -X POST "https://127.0.0.1:18443/api/v1/auth/register" \
  -H 'Content-Type: application/json' -d "{\"username\":\"$U1\",\"password\":\"$PASS\",\"nickname\":\"Alice\"}" >/dev/null
curl -fsS --cacert "$DRILL_DIR/ca.crt" -X POST "https://127.0.0.1:18443/api/v1/auth/register" \
  -H 'Content-Type: application/json' -d "{\"username\":\"$U2\",\"password\":\"$PASS\",\"nickname\":\"Bob\"}" >/dev/null

"$DRILL_DIR/go-sdk-chat" -ca "$DRILL_DIR/ca.crt" \
  -api "https://127.0.0.1:18443" -ws "wss://127.0.0.1:18881/ws" \
  -user "$U1" -pass "$PASS" -peer "$U2" -send "tls13-hello-from-gw1" -expect 1 -timeout 20 &
C1_PID=$!
sleep 0.5
"$DRILL_DIR/go-sdk-chat" -ca "$DRILL_DIR/ca.crt" \
  -api "https://127.0.0.1:18443" -ws "wss://127.0.0.1:18882/ws" \
  -user "$U2" -pass "$PASS" -peer "$U1" -send "tls13-reply-from-gw2" -expect 1 -timeout 20
wait "$C1_PID"
echo "[PASS] Bidirectional HTTPS + WSS (TLS 1.3) cross-gateway messaging succeeded"

echo ""
echo "============================================================"
echo "  M10 Drill 3: Canary Upgrade (v1.0.0 -> v1.0.1-canary) & Rollback"
echo "============================================================"
TLS_CERT_FILE="$DRILL_DIR/server.crt" TLS_KEY_FILE="$DRILL_DIR/server.key" TLS_MIN_VERSION="1.3" \
  GATEWAY_ID="gw-tls-canary" GATEWAY_RELEASE_VERSION="1.0.1-canary" GATEWAY_CHAOS_ENABLED="false" \
  GATEWAY_WS_ADDR=":18883" GATEWAY_GRPC_ADDR=":19083" GATEWAY_ADMIN_ADDR=":28083" \
  GATEWAY_ADVERTISE_GRPC_ADDR="127.0.0.1:19083" GATEWAY_ADVERTISE_WS_ADDR="wss://127.0.0.1:18883/ws" \
  GATEWAY_SEND_BATCH_SIZE="32" GATEWAY_DRAIN_GRACE="200ms" \
  ./bin/gateway-svc >"$DRILL_DIR/gw-tls-canary.log" 2>&1 &
CANARY_PID=$!
PIDS+=($CANARY_PID)

for i in $(seq 1 40); do
  if curl -fsS "http://127.0.0.1:28083/readyz" >/dev/null 2>&1; then break; fi
  sleep 0.2
done
sleep 0.5

GWS_JSON="$(curl -fsS --cacert "$DRILL_DIR/ca.crt" "https://127.0.0.1:18443/api/v1/gateways")"
echo "$GWS_JSON" | grep -q "gw-tls-canary" || { echo "[FAIL] Canary not discovered in /api/v1/gateways: $GWS_JSON" >&2; exit 1; }
echo "[PASS] Canary gw-tls-canary (v1.0.1-canary) discovered alongside stable v1.0.0 nodes"

# Cross-version live chat: stable v1.0.0 (gw-tls-1) <-> canary v1.0.1-canary (gw-tls-canary)
"$DRILL_DIR/go-sdk-chat" -ca "$DRILL_DIR/ca.crt" \
  -api "https://127.0.0.1:18443" -ws "wss://127.0.0.1:18881/ws" \
  -user "$U1" -pass "$PASS" -peer "$U2" -send "stable-to-canary" -expect 1 -timeout 20 &
S_PID=$!
sleep 0.4
"$DRILL_DIR/go-sdk-chat" -ca "$DRILL_DIR/ca.crt" \
  -api "https://127.0.0.1:18443" -ws "wss://127.0.0.1:18883/ws" \
  -user "$U2" -pass "$PASS" -peer "$U1" -send "canary-to-stable" -expect 1 -timeout 20
wait "$S_PID"
echo "[PASS] Mixed-version traffic (v1.0.0 <-> v1.0.1-canary) succeeded with zero errors"

# Rollback: gracefully drain canary and verify stable cluster continues uninterrupted
RB0=$(now_ms)
kill -TERM "$CANARY_PID"
wait "$CANARY_PID" || true
RB1=$(now_ms)
ROLLBACK_MS=$((RB1 - RB0))
grep -q "all connections drained cleanly" "$DRILL_DIR/gw-tls-canary.log" || {
  echo "[FAIL] Canary did not report clean drain" >&2
  cat "$DRILL_DIR/gw-tls-canary.log" >&2
  exit 1
}
echo "[PASS] Canary rollback drained cleanly in ${ROLLBACK_MS} ms (zero KICK_NOTIFY)"

# Verify post-rollback stable traffic
"$DRILL_DIR/go-sdk-chat" -ca "$DRILL_DIR/ca.crt" \
  -api "https://127.0.0.1:18443" -ws "wss://127.0.0.1:18881/ws" \
  -user "$U1" -pass "$PASS" -peer "$U2" -send "post-rollback-1" -expect 1 -timeout 20 &
P_PID=$!
sleep 0.4
"$DRILL_DIR/go-sdk-chat" -ca "$DRILL_DIR/ca.crt" \
  -api "https://127.0.0.1:18443" -ws "wss://127.0.0.1:18882/ws" \
  -user "$U2" -pass "$PASS" -peer "$U1" -send "post-rollback-2" -expect 1 -timeout 20
wait "$P_PID"
echo "[PASS] Post-rollback stable WSS traffic verified"

echo ""
echo "============================================================"
echo "  M10 Drill 4: PostgreSQL & MongoDB Backup + Disaster Recovery"
echo "============================================================"
# PostgreSQL backup + restore
PG_T0=$(now_ms)
$COMPOSE_INFRA exec -T postgres pg_dump -U im_user -d im_identity > "$DRILL_DIR/im_identity.sql"
$COMPOSE_INFRA exec -T postgres psql -U im_user -d postgres -c "DROP DATABASE IF EXISTS im_identity_m10_dr WITH (FORCE);" >/dev/null
$COMPOSE_INFRA exec -T postgres psql -U im_user -d postgres -c "CREATE DATABASE im_identity_m10_dr;" >/dev/null
$COMPOSE_INFRA exec -T postgres psql -v ON_ERROR_STOP=1 -U im_user -d im_identity_m10_dr < "$DRILL_DIR/im_identity.sql" >/dev/null
PG_T1=$(now_ms)
PG_DR_MS=$((PG_T1 - PG_T0))

PG_ORIG_CNT=$($COMPOSE_INFRA exec -T postgres psql -At -U im_user -d im_identity -c "SELECT count(*) FROM users;")
PG_REST_CNT=$($COMPOSE_INFRA exec -T postgres psql -At -U im_user -d im_identity_m10_dr -c "SELECT count(*) FROM users;")
PG_ORIG_MD5=$($COMPOSE_INFRA exec -T postgres psql -At -U im_user -d im_identity -c "SELECT md5(string_agg(user_id::text || ':' || username, ',' ORDER BY user_id)) FROM users;")
PG_REST_MD5=$($COMPOSE_INFRA exec -T postgres psql -At -U im_user -d im_identity_m10_dr -c "SELECT md5(string_agg(user_id::text || ':' || username, ',' ORDER BY user_id)) FROM users;")
if [[ "$PG_ORIG_CNT" != "$PG_REST_CNT" || "$PG_ORIG_MD5" != "$PG_REST_MD5" ]]; then
  echo "[FAIL] PG DR mismatch: cnt=$PG_ORIG_CNT/$PG_REST_CNT md5=$PG_ORIG_MD5/$PG_REST_MD5" >&2
  exit 1
fi
echo "[PASS] PostgreSQL backup+restore verified in ${PG_DR_MS} ms (users=${PG_ORIG_CNT}==${PG_REST_CNT}, md5=${PG_ORIG_MD5})"

# MongoDB backup + restore
MG_T0=$(now_ms)
$COMPOSE_INFRA exec -T mongodb mongodump --db im_message --archive > "$DRILL_DIR/im_message.archive" 2>/dev/null
$COMPOSE_INFRA exec -T mongodb mongorestore --archive --nsFrom='im_message.*' --nsTo='im_message_m10_dr.*' --drop < "$DRILL_DIR/im_message.archive" 2>/dev/null
MG_T1=$(now_ms)
MG_DR_MS=$((MG_T1 - MG_T0))

MG_CHECK=$($COMPOSE_INFRA exec -T mongodb mongosh --quiet --eval '
  const a = db.getSiblingDB("im_message").messages.countDocuments();
  const b = db.getSiblingDB("im_message_m10_dr").messages.countDocuments();
  print(a + ":" + b);
' | tr -d '\r\n')
MG_ORIG="${MG_CHECK%%:*}"
MG_REST="${MG_CHECK##*:}"
if [[ "$MG_ORIG" != "$MG_REST" || "$MG_ORIG" == "0" ]]; then
  echo "[FAIL] MongoDB DR mismatch: orig=${MG_ORIG} restored=${MG_REST}" >&2
  exit 1
fi
echo "[PASS] MongoDB backup+restore verified in ${MG_DR_MS} ms (messages=${MG_ORIG}==${MG_REST})"

echo ""
echo "============================================================"
echo "  ALL M10 PRODUCTION RELEASE DRILLS PASSED!"
echo "  - Fresh versioned migrate : ${FRESH_MIGRATE_MS} ms"
echo "  - Canary rollback drain   : ${ROLLBACK_MS} ms"
echo "  - PostgreSQL DR RTO       : ${PG_DR_MS} ms (${PG_ORIG_CNT} users)"
echo "  - MongoDB DR RTO          : ${MG_DR_MS} ms (${MG_ORIG} messages)"
echo "============================================================"
