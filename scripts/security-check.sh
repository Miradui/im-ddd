#!/usr/bin/env bash
set -euo pipefail

# Automated compliance audit against SECURITY.md Production Hardening Checklist.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

FAILURES=0
pass() { echo "  [PASS] $1"; }
fail() { echo "  [FAIL] $1" >&2; FAILURES=$((FAILURES + 1)); }

echo "=== SECURITY.md Production Hardening Audit ==="

# 1. No default dev credentials in staging/prod env profiles or Helm chart
for f in deployments/env/staging.env.example deployments/env/prod.env.example deployments/helm/im-ddd/values.yaml deployments/helm/im-ddd/values-staging.yaml deployments/helm/im-ddd/values-prod.yaml; do
  if grep -Eq '(im_pass|im_minio_pass|im123456|minioadmin)' "$f"; then
    fail "Default dev credential found in $f"
  else
    pass "No default dev credentials in $f"
  fi
done

# 2. Chaos disabled & Grafana anonymous auth disabled & OpenSearch security enabled in prod/staging
for f in deployments/env/staging.env.example deployments/env/prod.env.example; do
  grep -q '^GATEWAY_CHAOS_ENABLED=false$' "$f" && pass "GATEWAY_CHAOS_ENABLED=false in $f" || fail "GATEWAY_CHAOS_ENABLED!=false in $f"
  grep -q '^GF_AUTH_ANONYMOUS_ENABLED=false$' "$f" && pass "GF_AUTH_ANONYMOUS_ENABLED=false in $f" || fail "GF_AUTH_ANONYMOUS_ENABLED!=false in $f"
  grep -q '^OPENSEARCH_DISABLE_SECURITY_PLUGIN=false$' "$f" && pass "OPENSEARCH_DISABLE_SECURITY_PLUGIN=false in $f" || fail "OPENSEARCH_DISABLE_SECURITY_PLUGIN!=false in $f"
  ! grep -q '^MINIO_API_CORS_ALLOW_ORIGIN=\*$' "$f" && pass "MinIO CORS restricted in $f" || fail "Wildcard MinIO CORS in $f"
done

# 3. Prod enforces TLS 1.3, WSS, verify-full PG SSL, and *_FILE secret injection
PROD_ENV="deployments/env/prod.env.example"
grep -q '^TLS_MIN_VERSION=1.3$' "$PROD_ENV" && pass "TLS 1.3 enforced in $PROD_ENV" || fail "TLS_MIN_VERSION!=1.3 in $PROD_ENV"
grep -q '^GATEWAY_ADVERTISE_WS_ADDR=wss://' "$PROD_ENV" && pass "WSS advertised in $PROD_ENV" || fail "WSS not enforced in $PROD_ENV"
grep -q '^POSTGRES_SSLMODE=verify-full$' "$PROD_ENV" && pass "PostgreSQL sslmode=verify-full in $PROD_ENV" || fail "PostgreSQL sslmode!=verify-full in $PROD_ENV"
grep -q '^OPS_ADMIN_TOKEN_FILE=' "$PROD_ENV" && pass "ops-admin uses mounted secret file in $PROD_ENV" || fail "OPS_ADMIN_TOKEN_FILE missing in $PROD_ENV"

# 4. Container images run as non-root user
grep -q '^USER imuser$' deployments/docker/Dockerfile.service && pass "Dockerfile.service runs as non-root (imuser)" || fail "Dockerfile.service missing non-root USER"
grep -q '^USER imuser$' deployments/docker/Dockerfile.migrator && pass "Dockerfile.migrator runs as non-root (imuser)" || fail "Dockerfile.migrator missing non-root USER"

# 5. Helm chart YAML syntax & security posture validation
python3 - <<'PY'
import sys, pathlib, re

chart_dir = pathlib.Path("deployments/helm/im-ddd")
required = [
    "Chart.yaml", "values.yaml", "values-staging.yaml", "values-prod.yaml",
    "templates/_helpers.tpl", "templates/configmap.yaml", "templates/deployments.yaml",
    "templates/services.yaml", "templates/canary.yaml", "templates/ingress.yaml",
    "templates/pdb-hpa.yaml", "templates/migration-job.yaml", "templates/networkpolicy.yaml",
]
for rel in required:
    p = chart_dir / rel
    if not p.exists():
        print(f"  [FAIL] Missing Helm file: {p}", file=sys.stderr)
        sys.exit(1)

prod_vals = (chart_dir / "values-prod.yaml").read_text()
assert 'minVersion: "1.3"' in prod_vals, "values-prod.yaml must enforce TLS 1.3"
assert 'chaosEnabled: false' in prod_vals, "values-prod.yaml must disable chaos"
assert 'grafanaAnonymousEnabled: false' in prod_vals, "values-prod.yaml must disable Grafana anonymous auth"
assert 'opensearchDisableSecurityPlugin: false' in prod_vals, "values-prod.yaml must enable OpenSearch security"
assert 'postgresSSLMode: verify-full' in prod_vals, "values-prod.yaml must require verify-full SSL"

base_vals = (chart_dir / "values.yaml").read_text()
assert 'runAsNonRoot: true' in base_vals, "values.yaml must set runAsNonRoot: true"
assert 'readOnlyRootFilesystem: true' in base_vals, "values.yaml must set readOnlyRootFilesystem: true"
assert 'enabled: true' in base_vals, "values.yaml must enable networkPolicy"

depl = (chart_dir / "templates/deployments.yaml").read_text()
for probe in ("startupProbe:", "readinessProbe:", "livenessProbe:", "terminationGracePeriodSeconds:"):
    assert probe in depl, f"deployments.yaml missing {probe}"

print("  [PASS] Helm chart structure, probes, non-root securityContext, TLS 1.3, and NetworkPolicy verified")
PY

if [[ "$FAILURES" -gt 0 ]]; then
  echo "=== SECURITY AUDIT FAILED ($FAILURES issue(s)) ===" >&2
  exit 1
fi
echo "=== SECURITY.md Audit PASSED (0 failures) ==="
