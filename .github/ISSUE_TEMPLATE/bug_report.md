---
name: Bug Report
about: Report a bug or unexpected behavior in im-ddd
title: "fix(<scope>): <short description>"
labels: ["bug"]
assignees: ""
---

## Summary

A clear and concise description of the bug.

## Affected Component(s)

- [ ] Go Microservice(s) (specify: `identity` / `message` / `conversation` / `gateway` / `delivery` / `presence` / `relation` / `group` / `media` / `search` / `push` / `api-gateway`)
- [ ] Shared Package (`pkg/...`)
- [ ] Protobuf / API Contract (`api/proto/...`)
- [ ] Web Client (`web/...`)
- [ ] CLI Bench / Chaos Tool (`clients/cli-bench`)
- [ ] Docker / Compose / Observability (`deployments/...`)

## Steps to Reproduce

1. Environment setup (`make infra-up`, `make m1-up`, or `make cluster-up`):
2. Actions or commands executed:
3. Observed result:

## Expected Behavior

What you expected to happen instead.

## Logs / Traces / Screenshots

Include relevant logs (`.run/logs/<service>.log` or `docker compose logs`), trace IDs, or screenshots.

## Environment

- OS & Architecture: (e.g., macOS arm64 / Ubuntu 24.04 amd64)
- Go version: (`go version`)
- Node version: (`node -v`)
- Docker / Compose version: (`docker compose version`)
- Commit SHA: (`git rev-parse --short HEAD`)
