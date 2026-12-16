# ADR-0007: Independent Fake Bank Simulator

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
V0 and V1 are sandbox-only. If the gateway simulated bank responses in-process using its own tables, reconciliation and fault-recovery tests would be circular.

## Considered Alternatives
1. **In-memory mock inside gateway:** Cannot test real network timeouts, process crashes, or independent bank statements.
2. **External third-party sandbox immediately:** Unavailable/unreliable for deterministic fault injection and CI.
3. **Independent `apps/fake-bank` service with its own PostgreSQL DB and signing keys:** Realistic external truth, independent virtual balances, and deterministic fault injection.

## Decision
Build `apps/fake-bank` as an **independent process** with its own PostgreSQL database, signing keys, and canonical statement exports. Dev fault-injection endpoints must never ship in live builds.

## Consequences
- Meaningful end-to-end two-leg reconciliation and `UNKNOWN`-outcome recovery testing.
- Additional simulator maintenance, but keeps V1 independent of external bank timelines.
