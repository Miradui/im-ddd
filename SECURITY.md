# Security Policy

## Supported Versions

Security fixes are applied to the `main` branch and the latest tagged release:

| Version | Supported |
| --- | --- |
| `main` (active development) | Yes |
| Latest `0.x` release | Yes |
| Older snapshots | No |

## Reporting a Vulnerability

**Please do not report security vulnerabilities via public GitHub issues or pull requests.**

Instead, please report them privately using one of the following channels:
1. **GitHub Security Advisories** (preferred): Open a private vulnerability report via the repository's **Security -> Advisories -> Report a vulnerability** tab.
2. If private advisories are unavailable, contact the repository maintainers directly and include `[SECURITY]` in the subject.

Please include:
- A clear description of the vulnerability and affected component/service
- Reproduction steps or a minimal proof of concept
- Potential security impact (e.g., auth bypass, cross-tenant data leak, DoS)
- Suggested remediation or patch, if available

We aim to acknowledge reports within **72 hours** and provide a remediation plan or status update within **7 days**.

## Security Architecture Overview

`im-ddd` incorporates defense-in-depth controls across its microservices and Web client:

- **Ed25519 Offline JWT Authentication**: `identity-svc` signs access tokens with Ed25519 asymmetric keys. `api-gateway` and WebSocket `gateway` nodes verify JWTs locally against cached public keys, eliminating shared signing secrets and preventing forged token replay across services.
- **Database-per-Service Isolation**: Each bounded context owns its dedicated database (`im_identity`, `im_relation`, `im_group`, `im_conversation`, `im_media` in PostgreSQL; `im_message` in MongoDB), preventing lateral SQL/query access across domains.
- **Gateway Rate Limiting & Backpressure**: WebSocket gateway connections enforce per-connection token-bucket rate limiting (`GATEWAY_RATE_LIMIT_RPS`, `GATEWAY_RATE_LIMIT_BURST`, returning `429`) and bounded outbound frame buffers (256 frames) to mitigate slow-consumer memory exhaustion.
- **Server-Side ACL & Visibility Enforcement**:
  - Media messages undergo `VerifyMediaReady` ACL verification before persistence.
  - CQRS full-text search queries `conversation-svc` to restrict results strictly to conversations visible to the caller and sequences `>= min_visible_seq`.
  - Message recall enforces sender time-window and group admin/owner authorization checks.
- **XSS-Safe Search Highlighting**: Search match highlighting in the Web client avoids raw HTML injection and renders highlighted segments safely through structured React elements.

## Production Hardening Checklist

Default Docker Compose and local dev scripts (`deployments/compose/`, `scripts/dev-m1.sh`) are configured for local development convenience. Before deploying to production, ensure you:

- [ ] **Rotate all default credentials** (`POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, database DSNs, and signing keys) and inject secrets via a secret manager (Vault, KMS, Kubernetes Secrets).
- [ ] **Enable TLS / WSS everywhere**: Terminate TLS 1.3 at the edge/load balancer (`https://`, `wss://`) and enable TLS/mTLS for internal gRPC, PostgreSQL (`sslmode=verify-full`), MongoDB, Redis, Kafka, etcd, and MinIO traffic.
- [ ] **Disable anonymous observability access**: Turn off `GF_AUTH_ANONYMOUS_ENABLED` in Grafana, enforce authentication, and restrict Prometheus (`:9090`), Jaeger (`:16686`, `:4317`, `:4318`), and service admin/metrics ports (`:1808x`, `:1910x`) to private internal networks.
- [ ] **Disable chaos hooks**: Keep `GATEWAY_CHAOS_ENABLED=false` in all non-chaos environments.
- [ ] **Harden storage & search**: Restrict `MINIO_API_CORS_ALLOW_ORIGIN` to trusted origins and enable the OpenSearch security plugin (`DISABLE_SECURITY_PLUGIN=false`).
