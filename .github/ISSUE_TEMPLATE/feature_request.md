---
name: Feature Request
about: Propose a new feature, architectural enhancement, or developer experience improvement
title: "feat(<scope>): <short description>"
labels: ["enhancement"]
assignees: ""
---

## Problem / Motivation

Describe the user need, architectural limitation, or distributed-systems problem this feature addresses.

## Proposed Solution

Describe the desired behavior, API/Protobuf contract changes (if any), and bounded context(s) affected.

## Architectural Impact

- **Bounded Context(s) affected**:
- **Protobuf / Wire protocol changes required?**: Yes / No
- **Database schema or migration changes required?**: Yes / No
- **Clean + Hexagonal boundary considerations**:

## Alternatives Considered

Other approaches you considered and why this proposal is preferred.

## Acceptance Criteria

- [ ] Unit / race tests covering new behavior
- [ ] Architecture guard (`make test-arch`) remains green
- [ ] E2E / chaos verification (if applicable)
