# Changelog

All notable changes to `im-ddd` are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-18 (M10 Production Release)

### Added
- **Environment Profiles & Secret Management**: Added `deployments/env/{dev,staging,prod}.env.example` and `pkg/config.ResolveSecret` (`*_FILE` mounted secret support) with unit tests.
- **Native TLS 1.2/1.3 & WSS**: Enabled hardened TLS termination on `api-gateway` (HTTPS), `gateway` (WSS `/ws` + `GATEWAY_RELEASE_VERSION` etcd metadata), and `ops-admin` (HTTPS); added custom CA `TLSConfig` support to `sdk/go/imclient`.
- **Versioned Migrations**: Upgraded `scripts/migrate.sh` with `schema_migrations` tracking and SHA-256 checksum verification across all 5 PostgreSQL databases and MongoDB, plus `--status` and isolated prefix drills.
- **Kubernetes / Helm Chart**: Added `deployments/helm/im-ddd/` covering all 13 services with startup/readiness/liveness probes, resource requests/limits, non-root `readOnlyRootFilesystem` security context, PDB, HPA, pre-upgrade migration Hook Job, TLS 1.3/WSS Ingress, canary Deployment, and NetworkPolicy isolating admin/metrics ports.
- **Security Audit & Release Drills**: Added `scripts/security-check.sh` (verifying `SECURITY.md` checklist) and `scripts/m10-release-drill.sh` (fresh versioned deploy, TLS 1.3/WSS E2E, canary upgrade + rollback, and PostgreSQL+MongoDB disaster recovery), documented with SLOs and protocol compatibility in `docs/architecture/17-production-release-and-slo.md`.

## [0.9.0] - 2026-12-18 (M9 Standalone SDKs & Multi-client)

### Added
- **Standalone TypeScript SDK (`sdk/ts`, `@im-ddd/sdk`)**: Zero-React/Zustand/Vite SDK with pluggable `IMStorageAdapter`, `SeqGapTracker`, idempotent `clientMsgId` retries, `1001 Going Away` gateway failover, SHA-256 media upload, forward-compatible Protobuf codec, and headless Node.js example.
- **Standalone Go SDK (`sdk/go/imclient`) & CLI Chat**: Symmetric Go client package and interactive/scripted CLI chat example (`sdk/go/examples/chat`).
- **Live Cross-SDK Interop**: Added `scripts/m9-sdk-interop.sh` verifying Node.js TS SDK (`gw-1`) ↔ Go SDK (`gw-2`) bidirectional messaging, `ext` metadata pass-through, `SEND_MSG_ACK` gap auto-repair, read receipts, and offline `syncAll()` catch-up.

## [0.8.0] - 2026-12-18 (M8 High Availability & Operations)

### Added
- **5-Phase Gateway Graceful Drain**: Replaced `KICK_NOTIFY` shutdown with `503` `/readyz` & `/ws` draining, etcd deregistration, grace flush window, paced RFC 6455 `1001 Going Away` waves, and `WaitDrained`.
- **Ops Maintenance CLI (`clients/cli-ops`)**: Dry-run-by-default `cleanup-outbox`, `cleanup-orphan-media`, and `rebuild-search` (with recalled tombstones).
- **Authorized Ops Console (`services/ops-admin`)**: Independent `operator`/`viewer` RBAC console with JSONL audit logs and metadata-only privacy policy (no message body exposure).
- **HA Drills (`scripts/m8-ha-drills.sh`)**: Verified multi-instance failover, gateway rolling restart, Redis/Kafka/MongoDB recovery, and PostgreSQL backup/restore.

## [0.7.0] - 2026-12-17 (M7 Web Daily Chat Experience)

### Added
- Daily chat workflows (`@tanstack/react-virtual` virtualized timeline, quote/reply + jump-to-original, single & merged forwarding, per-conversation drafts, image paste, reactions, XHR upload progress/retry, desktop notifications).
- Social & group UX (profile modal with remarks/groups, media gallery drawer, group announcements/nicknames/join approval/QR card, pinned messages, `@me` aggregation, small-group read details).
- Theme/i18n (`zh-CN`/`en-US`), global shortcuts, cache manager, normal vs DevTools mode toggle, and mobile responsive layout verified via 6/6 Chrome Playwright E2E.

## [0.6.0] - 2026-12-17 (M6 Performance & Capacity Engineering)

### Added
- End-to-end latency profiling, MongoDB segmented sequence allocator, gateway send batching (with 3 MiB budget), pipelined MongoDB Outbox Relay, partition-batched delivery (`-56.3%` delivery P99, `2.3x` throughput), lazy gateway dispatch loop (10,000 idle connections at `17.76 KiB/conn` Heap and `2.00 goroutines/conn`), and multi-scenario `cli-bench capacity` + soak harness.

## [0.1.0] - [0.5.0] (M1–M5 Core IM Platform)

### Added
- Distributed DDD IM microservices (`identity`, `gateway`, `api-gateway`, `message`, `conversation`, `presence`, `delivery`, `relation`, `group`, `media`, `search`, `push`), Outbox + Kafka reliable pipeline, hybrid write/read group fanout (`threshold=500`), Web IndexedDB persistence & gap repair, chaos & Reliability CI.
