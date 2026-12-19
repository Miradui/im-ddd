#!/usr/bin/env bash
set -euo pipefail

# Versioned database migration runner for PostgreSQL (per-bounded-context DBs) and MongoDB.
# Tracks applied versions & SHA-256 checksums in `schema_migrations` and verifies immutability.
#
# Modes:
#   MIGRATE_MODE=docker (default)  Executes psql/mongosh inside docker-compose.infra.yml containers.
#   MIGRATE_MODE=direct            Connects directly via local psql/mongosh (Kubernetes Job / CI).
#                                  Supports POSTGRES_PASSWORD_FILE and MONGO_URI_FILE secret mounts.
#
# Usage:
#   ./scripts/migrate.sh                   # Apply all pending migrations
#   ./scripts/migrate.sh --status          # Show applied migration versions across all DBs
#   ./scripts/migrate.sh --db-prefix foo_  # Apply into isolated prefixed PG DBs (fresh-deploy drill)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/deployments/compose/docker-compose.infra.yml"
PG_MIGRATIONS_DIR="${ROOT_DIR}/deployments/migrations/postgres"
MONGO_MIGRATIONS_DIR="${ROOT_DIR}/deployments/migrations/mongo"

MIGRATE_MODE="${MIGRATE_MODE:-docker}"
PG_HOST="${POSTGRES_HOST:-127.0.0.1}"
PG_PORT="${POSTGRES_PORT:-5432}"
PG_USER="${POSTGRES_USER:-im_user}"
PG_SSLMODE="${POSTGRES_SSLMODE:-disable}"
MONGO_DB_NAME="${MONGO_DB:-im_message}"
MODE="apply"
DB_PREFIX=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --status)
      MODE="status"
      shift
      ;;
    --db-prefix)
      DB_PREFIX="${2:-}"
      shift 2
      ;;
    --mongo-db)
      MONGO_DB_NAME="${2:-im_message}"
      shift 2
      ;;
    --direct)
      MIGRATE_MODE="direct"
      shift
      ;;
    *)
      echo "[ERROR] Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

# Resolve mounted secret files in direct mode (standard Kubernetes Secret pattern)
if [[ -n "${POSTGRES_PASSWORD_FILE:-}" && -r "${POSTGRES_PASSWORD_FILE}" ]]; then
  export PGPASSWORD="$(tr -d '\r\n' < "${POSTGRES_PASSWORD_FILE}")"
elif [[ -n "${POSTGRES_PASSWORD:-}" ]]; then
  export PGPASSWORD="${POSTGRES_PASSWORD}"
fi
export PGSSLMODE="${PG_SSLMODE}"

if [[ -n "${MONGO_URI_FILE:-}" && -r "${MONGO_URI_FILE}" ]]; then
  MONGO_URI="$(tr -d '\r\n' < "${MONGO_URI_FILE}")"
else
  MONGO_URI="${MONGO_URI:-mongodb://127.0.0.1:27017/${MONGO_DB_NAME}?replicaSet=rs0&directConnection=true}"
fi

PG_DATABASES=(
  "im_identity"
  "im_relation"
  "im_group"
  "im_conversation"
  "im_media"
)

dc() {
  docker compose -f "${COMPOSE_FILE}" "$@"
}

run_pg_isready() {
  if [[ "${MIGRATE_MODE}" == "direct" ]]; then
    pg_isready -h "${PG_HOST}" -p "${PG_PORT}" -U "${PG_USER}" -d postgres
  else
    dc exec -T postgres pg_isready -U "${PG_USER}" -d postgres
  fi
}

run_psql() {
  if [[ "${MIGRATE_MODE}" == "direct" ]]; then
    psql -h "${PG_HOST}" -p "${PG_PORT}" -U "${PG_USER}" "$@"
  else
    dc exec -T postgres psql -U "${PG_USER}" "$@"
  fi
}

run_mongosh() {
  if [[ "${MIGRATE_MODE}" == "direct" ]]; then
    mongosh "${MONGO_URI}" --quiet "$@"
  else
    dc exec -T mongodb mongosh --quiet "$@"
  fi
}

sha256_file() {
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    sha256sum "$1" | awk '{print $1}'
  fi
}

wait_for_postgres() {
  echo "==> Waiting for PostgreSQL to be ready (mode=${MIGRATE_MODE})..."
  local retries=30
  for ((i = 1; i <= retries; i++)); do
    if run_pg_isready >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "[ERROR] PostgreSQL is not ready." >&2
  return 1
}

wait_for_mongo_primary() {
  echo "==> Waiting for MongoDB replica set (rs0) PRIMARY (mode=${MIGRATE_MODE})..."
  local retries=40
  for ((i = 1; i <= retries; i++)); do
    if run_mongosh --eval "
      try {
        const s = rs.status();
        if (s.ok === 1 && s.myState === 1) quit(0);
        quit(1);
      } catch (e) {
        if ('${MIGRATE_MODE}' === 'docker' && (e.codeName === 'NotYetInitialized' || e.code === 94)) {
          rs.initiate({_id: 'rs0', members: [{_id: 0, host: '127.0.0.1:27017'}]});
        }
        quit(1);
      }
    " >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "[ERROR] MongoDB replica set rs0 did not become PRIMARY." >&2
  return 1
}

ensure_pg_schema_migrations() {
  local target_db="$1"
  run_psql -v ON_ERROR_STOP=1 -q -d "${target_db}" -c "
    CREATE TABLE IF NOT EXISTS schema_migrations (
      version    TEXT PRIMARY KEY,
      checksum   TEXT NOT NULL,
      applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  "
}

run_postgres_migrations() {
  if [[ -z "${DB_PREFIX}" ]]; then
    echo "==> Ensuring PostgreSQL databases exist..."
    run_psql -v ON_ERROR_STOP=1 -d postgres < "${PG_MIGRATIONS_DIR}/000_create_databases.sql"
  else
    echo "==> Ensuring isolated PostgreSQL databases exist (prefix=${DB_PREFIX})..."
    for db in "${PG_DATABASES[@]}"; do
      local target_db="${DB_PREFIX}${db}"
      local exists
      exists="$(run_psql -At -d postgres -c "SELECT 1 FROM pg_database WHERE datname = '${target_db}';")"
      if [[ "${exists}" != "1" ]]; then
        run_psql -v ON_ERROR_STOP=1 -q -d postgres -c "CREATE DATABASE \"${target_db}\";"
      fi
    done
  fi

  for db in "${PG_DATABASES[@]}"; do
    local target_db="${DB_PREFIX}${db}"
    local db_dir="${PG_MIGRATIONS_DIR}/${db}"
    if [[ ! -d "${db_dir}" ]]; then
      echo "[WARN] Migration directory not found: ${db_dir}" >&2
      continue
    fi

    ensure_pg_schema_migrations "${target_db}"
    echo "==> PostgreSQL versioned migrations for database: ${target_db}"
    shopt -s nullglob
    local sql_files=("${db_dir}"/*.sql)
    shopt -u nullglob

    for sql_file in "${sql_files[@]}"; do
      local version checksum recorded
      version="$(basename "${sql_file}")"
      checksum="$(sha256_file "${sql_file}")"
      recorded="$(run_psql -At -d "${target_db}" -c \
        "SELECT checksum FROM schema_migrations WHERE version = '${version}';")"

      if [[ -n "${recorded}" ]]; then
        if [[ "${recorded}" != "${checksum}" ]]; then
          echo "[ERROR] Checksum mismatch for ${target_db}/${version}: recorded=${recorded} current=${checksum}" >&2
          return 1
        fi
        echo "    [skip]  ${version} (already applied, checksum verified)"
        continue
      fi

      echo "    [apply] ${version}"
      run_psql -v ON_ERROR_STOP=1 -d "${target_db}" < "${sql_file}"
      run_psql -v ON_ERROR_STOP=1 -q -d "${target_db}" -c \
        "INSERT INTO schema_migrations (version, checksum) VALUES ('${version}', '${checksum}');"
    done
  done
}

run_mongo_migrations() {
  echo "==> MongoDB versioned migrations for database: ${MONGO_DB_NAME}"
  shopt -s nullglob
  local js_files=("${MONGO_MIGRATIONS_DIR}"/*.js)
  shopt -u nullglob

  for js_file in "${js_files[@]}"; do
    local version checksum recorded
    version="$(basename "${js_file}")"
    checksum="$(sha256_file "${js_file}")"
    recorded="$(run_mongosh --eval "
      const doc = db.getSiblingDB('${MONGO_DB_NAME}').schema_migrations.findOne({_id: '${version}'});
      print(doc ? doc.checksum : '');
    " | tr -d '\r\n')"

    if [[ -n "${recorded}" ]]; then
      if [[ "${recorded}" != "${checksum}" ]]; then
        echo "[ERROR] Checksum mismatch for mongo ${MONGO_DB_NAME}/${version}: recorded=${recorded} current=${checksum}" >&2
        return 1
      fi
      echo "    [skip]  ${version} (already applied, checksum verified)"
      continue
    fi

    echo "    [apply] ${version}"
    if [[ "${MONGO_DB_NAME}" == "im_message" ]]; then
      run_mongosh < "${js_file}"
    else
      sed "s/im_message/${MONGO_DB_NAME}/g" "${js_file}" | run_mongosh
    fi
    run_mongosh --eval "
      db.getSiblingDB('${MONGO_DB_NAME}').schema_migrations.insertOne({
        _id: '${version}',
        checksum: '${checksum}',
        applied_at: new Date()
      });
    " >/dev/null
  done
}

show_status() {
  echo "================ Schema Migration Status ================"
  echo "[PostgreSQL]"
  for db in "${PG_DATABASES[@]}"; do
    local target_db="${DB_PREFIX}${db}"
    local versions
    versions="$(run_psql -At -d "${target_db}" -c \
      "SELECT COALESCE(string_agg(version || ' (' || left(checksum, 8) || ')', ', ' ORDER BY version), '<none>') FROM schema_migrations;" 2>/dev/null || echo "<not initialized>")"
    printf "  - %-28s: %s\n" "${target_db}" "${versions}"
  done
  echo "[MongoDB (${MONGO_DB_NAME})]"
  run_mongosh --eval "
    const rows = db.getSiblingDB('${MONGO_DB_NAME}').schema_migrations.find().sort({_id: 1}).toArray();
    if (rows.length === 0) { print('  - <none>'); }
    for (const r of rows) {
      print('  - ' + r._id + ' (' + String(r.checksum).slice(0, 8) + ') applied=' + r.applied_at.toISOString());
    }
  "
  echo "========================================================="
}

verify_migrations() {
  echo ""
  echo "================ Migration Verification ================"
  echo "[PostgreSQL] Tables per database:"
  for db in "${PG_DATABASES[@]}"; do
    local target_db="${DB_PREFIX}${db}"
    local tables
    tables="$(run_psql -At -d "${target_db}" -c \
      "SELECT string_agg(table_name, ', ' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'public';")"
    printf "  - %-24s: %s\n" "${target_db}" "${tables:-<none>}"
  done

  echo "[MongoDB] ${MONGO_DB_NAME} collections & indexes:"
  run_mongosh --eval "
    const imDb = db.getSiblingDB('${MONGO_DB_NAME}');
    const rsState = rs.status().myState;
    print('  - replicaSet rs0 : state=' + rsState + (rsState === 1 ? ' (PRIMARY)' : ''));
    for (const coll of ['messages', 'outbox_events', 'schema_migrations']) {
      const idxNames = imDb.getCollection(coll).getIndexes().map(i => i.name).join(', ');
      print('  - ' + coll.padEnd(18) + ' : ' + idxNames);
    }
  "
  echo "========================================================"
  show_status
  echo "[OK] All PostgreSQL and MongoDB versioned migrations completed successfully."
}

main() {
  wait_for_postgres
  wait_for_mongo_primary
  if [[ "${MODE}" == "status" ]]; then
    show_status
    return 0
  fi
  run_postgres_migrations
  run_mongo_migrations
  verify_migrations
}

main "$@"
