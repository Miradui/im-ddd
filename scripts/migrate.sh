#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${ROOT_DIR}/deployments/compose/docker-compose.infra.yml"
PG_MIGRATIONS_DIR="${ROOT_DIR}/deployments/migrations/postgres"
MONGO_MIGRATIONS_DIR="${ROOT_DIR}/deployments/migrations/mongo"

PG_USER="${POSTGRES_USER:-im_user}"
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

wait_for_postgres() {
  echo "==> Waiting for PostgreSQL to be ready..."
  local retries=30
  for ((i = 1; i <= retries; i++)); do
    if dc exec -T postgres pg_isready -U "${PG_USER}" -d postgres >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "[ERROR] PostgreSQL is not ready. Ensure infra is running via: make infra-up" >&2
  return 1
}

wait_for_mongo_primary() {
  echo "==> Waiting for MongoDB replica set (rs0) PRIMARY..."
  local retries=40
  for ((i = 1; i <= retries; i++)); do
    if dc exec -T mongodb mongosh --quiet --eval "
      try {
        const s = rs.status();
        if (s.ok === 1 && s.myState === 1) quit(0);
        quit(1);
      } catch (e) {
        if (e.codeName === 'NotYetInitialized' || e.code === 94) {
          rs.initiate({_id: 'rs0', members: [{_id: 0, host: '127.0.0.1:27017'}]});
        }
        quit(1);
      }
    " >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "[ERROR] MongoDB replica set rs0 did not become PRIMARY. Ensure infra is running via: make infra-up" >&2
  return 1
}

run_postgres_migrations() {
  echo "==> Ensuring PostgreSQL databases exist..."
  dc exec -T postgres psql -v ON_ERROR_STOP=1 -U "${PG_USER}" -d postgres < "${PG_MIGRATIONS_DIR}/000_create_databases.sql"

  for db in "${PG_DATABASES[@]}"; do
    local db_dir="${PG_MIGRATIONS_DIR}/${db}"
    if [[ ! -d "${db_dir}" ]]; then
      echo "[WARN] Migration directory not found: ${db_dir}" >&2
      continue
    fi

    echo "==> Applying PostgreSQL migrations for database: ${db}"
    shopt -s nullglob
    local sql_files=("${db_dir}"/*.sql)
    shopt -u nullglob

    for sql_file in "${sql_files[@]}"; do
      echo "    -> $(basename "${sql_file}")"
      dc exec -T postgres psql -v ON_ERROR_STOP=1 -U "${PG_USER}" -d "${db}" < "${sql_file}"
    done
  done
}

run_mongo_migrations() {
  echo "==> Applying MongoDB migrations for database: im_message"
  shopt -s nullglob
  local js_files=("${MONGO_MIGRATIONS_DIR}"/*.js)
  shopt -u nullglob

  for js_file in "${js_files[@]}"; do
    echo "    -> $(basename "${js_file}")"
    dc exec -T mongodb mongosh --quiet < "${js_file}"
  done
}

verify_migrations() {
  echo ""
  echo "================ Migration Verification ================"
  echo "[PostgreSQL] Tables per database:"
  for db in "${PG_DATABASES[@]}"; do
    local tables
    tables="$(dc exec -T postgres psql -At -U "${PG_USER}" -d "${db}" -c \
      "SELECT string_agg(table_name, ', ' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'public';")"
    printf "  - %-16s: %s\n" "${db}" "${tables:-<none>}"
  done

  echo "[MongoDB] im_message collections & indexes:"
  dc exec -T mongodb mongosh --quiet --eval '
    const imDb = db.getSiblingDB("im_message");
    const rsState = rs.status().myState;
    print("  - replicaSet rs0 : state=" + rsState + (rsState === 1 ? " (PRIMARY)" : ""));
    for (const coll of ["messages", "outbox_events"]) {
      const idxNames = imDb.getCollection(coll).getIndexes().map(i => i.name).join(", ");
      print("  - " + coll.padEnd(14) + " : " + idxNames);
    }
  '
  echo "========================================================"
  echo "[OK] All PostgreSQL and MongoDB migrations completed successfully."
}

main() {
  wait_for_postgres
  run_postgres_migrations
  wait_for_mongo_primary
  run_mongo_migrations
  verify_migrations
}

main "$@"
