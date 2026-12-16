# ADR-0013: Dependency Approval Policy

- **Approval Status:** Approved (F0 Governance)

## Context
Uncontrolled crate, npm package, or external service additions increase supply-chain risk, binary bloat, license uncertainty, and maintenance burden for a three-person team.

## Considered Alternatives
1. **Allow any developer/agent to add dependencies freely:** High supply-chain and stack-sprawl risk.
2. **Strict allowlist & approval gate:** Only approved stack dependencies; any new crate, npm package, or service requires explicit founder/user approval.

## Decision
**No new dependency** (Rust crate, npm package, external database/broker like Redis/Kafka, or paid service) may be added without explicit user/founder approval and lockfile review.

## Consequences
- Keeps `Cargo.lock` and `pnpm-lock.yaml` auditable and minimal.
- Slightly slower when evaluating new libraries, offset by lower long-term security and upgrade risk.
