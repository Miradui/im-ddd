## Summary

<!-- Briefly describe what this PR changes and why. -->

Closes #

## Type of Change

- [ ] `feat`: New feature
- [ ] `fix`: Bug fix
- [ ] `refactor`: Code restructuring without behavior change
- [ ] `perf`: Performance improvement
- [ ] `test`: Adding or updating tests
- [ ] `docs` / `ci` / `chore`: Documentation, CI, build, or tooling

## Architecture Guard & Quality Checklist

- [ ] **Clean + Hexagonal DDD boundaries preserved**: No infrastructure/driver/adapter imports in `internal/domain` or `internal/usecase`; `make test-arch` passes.
- [ ] **Database-per-Service isolation preserved**: No cross-service database access.
- [ ] **Protobuf contracts synced** (if `api/proto/**` changed): Ran `make proto` and committed generated Go & TypeScript files.
- [ ] **Go verification passed**: `go vet ./...` and `go test -race -count=1 ./...` pass.
- [ ] **Web verification passed** (if `web/**` changed): `cd web && npm run typecheck && npm run test && npm run build` pass.
- [ ] **Infra / Compose / Observability validated** (if `deployments/**` changed): `docker compose ... config` and JSON/YAML checks pass.
- [ ] **E2E / Chaos verified** (if cross-service messaging, routing, or recovery changed): `make e2e` / `make chaos`.

## Verification Evidence

<!-- Paste key command outputs or test results here. -->
