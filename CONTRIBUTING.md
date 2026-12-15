# Contributing to im-ddd

Thank you for contributing to **im-ddd**! This guide summarizes the repository layout, architectural boundaries, Protobuf workflow, local verification commands, and commit conventions.

## Monorepo Layout

```text
im-ddd/
├── api/
│   ├── proto/          # Source-of-truth Protobuf contracts (managed by Buf)
│   └── gen/go/         # Generated Go Protobuf & gRPC bindings
├── pkg/                # Domain-agnostic shared infrastructure & archtest guard
├── services/           # 12 Go microservices (13 runtime processes incl. gw-1 & gw-2)
├── clients/cli-bench/  # Distributed benchmark, chaos drill & CLI chat client
├── clients/cli-dlq/    # Inspect a dead letter and replay it to one eligible projection
├── web/                # React 19 + TypeScript + Vite + Tailwind + Zustand + IndexedDB SPA
├── deployments/        # Dockerfiles, Compose stacks, DB migrations, Prometheus & Grafana
├── scripts/            # Migration runner & local 13-process orchestrator
└── tests/e2e/          # M1–M5 distributed end-to-end & SIGKILL failover tests
```

## Architecture Rules (Clean + Hexagonal DDD)

Every domain microservice under `services/<name>/internal/` must obey strict inward-only dependencies, enforced automatically by the AST guard in `pkg/archtest`:

```text
internal/adapter/inbound  ──┐
                            ├──▶ internal/usecase ──▶ internal/domain
internal/adapter/outbound ──┘
```

- **`internal/domain`**: Pure Go domain entities, value objects, domain services, and repository/event port interfaces. Must **never** import `internal/usecase`, `internal/adapter/**`, database/MQ/gRPC drivers (`pgx`, `mongo-driver`, `go-redis`, `franz-go`, `etcd`, `grpc`), or `pkg/storage`, `pkg/mq`, `pkg/discovery`.
- **`internal/usecase`**: Application orchestration and port interfaces. Depends only on `internal/domain` and standard/pure packages; must **never** import `internal/adapter/**` or concrete infrastructure drivers.
- **`internal/adapter/inbound` & `internal/adapter/outbound`**: Transport handlers (gRPC/HTTP/WS/Kafka consumers) and persistence/external adapters implementing domain/usecase ports.
- **Database-per-Service Isolation**: Services communicate strictly over gRPC or Kafka domain events—never across another service's PostgreSQL database or MongoDB collection.

Run the architecture guard anytime with:

```bash
make test-arch
```

## Protobuf & Code Generation Workflow

All gRPC service contracts and WebSocket binary frame schemas live in `api/proto/` and are managed with [Buf](https://buf.build/) (`buf.yaml`, `buf.gen.yaml`).

1. Edit `.proto` definitions under `api/proto/`.
2. Regenerate both Go (`api/gen/go/`) and TypeScript (`web/src/gen/`) code:
   ```bash
   make proto
   ```
   (`make proto` automatically installs pinned `buf`, `protoc-gen-go`, and `protoc-gen-go-grpc` into `.tools/bin`, and installs `protoc-gen-es` in `web/node_modules`.)
3. Commit both the `.proto` changes and generated outputs in the same PR.

## Local Development & Verification

### Prerequisites
- Go matching `go.mod`
- Node.js 22+ & npm (for `web/`)
- Docker & Docker Compose v2

### Quick Local Loop

```bash
# 1. Start infrastructure (Postgres, MongoDB RS, Redis, etcd, Kafka KRaft, MinIO)
make infra-up

# 2. Apply idempotent PG & MongoDB migrations
make migrate

# 3. Build & start all 13 local Go service processes
make m1-up

# Optional: start Prometheus (:9090), Grafana (:3000), and Jaeger (:16686)
make obs-up
# Optional: enable OTLP trace export to Jaeger
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 make m1-up
```

### Required Checks Before Opening a PR

```bash
# Full Go vet + race unit/arch tests + Web typecheck, Vitest & production build
make verify
```

For Web recovery changes, run the [browser regression suite](docs/architecture/09-web-recovery.md) against a test cluster with both gateways running. It creates test accounts and starts Vite on port 15173.

```bash
cd web
npm ci
npx playwright install chromium
npm run test:e2e
```

For cross-service flows, gateway routing, fanout, or recovery changes, also run the distributed suites from the repository root on a disposable cluster. The Go E2E suite kills a gateway process. The [Reliability workflow](.github/workflows/reliability.yml) provisions its own cluster on pushes to `main` and manual runs.

```bash
# Start fresh service processes after migrating the disposable cluster.
# Three members must retain the previous mode in both directions.
SEQ_ALLOCATOR_MODE=segment SEQ_SEGMENT_STEP=20 \
GROUP_READ_FANOUT_THRESHOLD=3 GROUP_WRITE_FANOUT_HYSTERESIS=3 \
GATEWAY_CHAOS_ENABLED=true GATEWAY_SEND_BATCH_SIZE=32 DELIVERY_PARTITION_WORKERS=4 make m1-up

# End-to-end M1–M5 suite, including two group fanout round trips
make e2e

# Disposable Kafka only: creates isolated topics and groups, requires >= 2 partitions.
M5_KAFKA_BROKER=127.0.0.1:19092 go test -race -tags=integration -count=1 -v -run '^TestKafka' ./pkg/mq/kafka

# Message relay: competing owners, partial ACKs, cancellation and lease expiry.
M5_MONGO_URI='mongodb://127.0.0.1:27017/?replicaSet=rs0&directConnection=true' \
M5_KAFKA_BROKER=127.0.0.1:19092 go test -race -tags=integration -count=1 -v -run '^TestMongoRelay' ./pkg/outbox

# 4-scenario distributed chaos drill (cross-gw, idempotency, drop-seq recovery, reconnect)
make chaos
```

The distributed suite uses `GATEWAY_SEND_BATCH_SIZE=32` and `DELIVERY_PARTITION_WORKERS=4`, matching Reliability CI. Check `send_batch_size` in `.run/logs/gateway-{1,2}.log` and `partition_workers` in `.run/logs/delivery-svc.log` after startup. Both default to `1`; changing them requires restarting the respective service. See the [send ACK benchmark](docs/architecture/13-send-ack-performance.md) and [delivery benchmark](docs/architecture/12-delivery-performance.md) for controlled comparisons, `SEQ_ALLOCATOR_MODE=tx`, and downstream concurrency tradeoffs.

The [Kafka recovery runbook](docs/architecture/10-kafka-recovery.md) covers offset commits, failure injection and safe per-group replay. A missing `M5_KAFKA_BROKER` skips the Kafka integration tests locally; Reliability CI requires all four scenarios and rejects skips.

## Commit & Pull Request Conventions

We follow [Conventional Commits](https://www.conventionalcommits.org/):

```text
<type>(<scope>): <imperative summary>
```

Common types: `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `ci`, `build`, `chore`.  
Examples:
- `feat(message): add leaf-segment sequence allocator`
- `fix(gateway): bound outbound write queue backpressure metric`
- `ci(github): add docker buildx smoke test workflow`

Please keep PRs focused, include unit/regression tests for behavior changes, and complete the checklist in `.github/PULL_REQUEST_TEMPLATE.md`.
