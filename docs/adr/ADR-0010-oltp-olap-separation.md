# ADR-0010: OLTP / OLAP Separation

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
Heavy analytical queries, cohort aggregations, and anomaly detection (V2) must not lock OLTP payment tables, exhaust database connections, or gain write paths into financial records.

## Considered Alternatives
1. **Run all V2 analytical queries directly on OLTP PostgreSQL:** Risks lock contention, connection exhaustion, and payment latency spikes.
2. **Dual-write from application to OLAP:** Risks divergence and distributed transaction bugs.
3. **Committed PostgreSQL export -> immutable Parquet/manifest -> read-only OLAP:** Strict isolation and rebuildability.

## Decision
Enforce strict **OLTP / OLAP separation**: PostgreSQL owns financial truth; V2 analytics runs in an isolated read-only process over committed exports and can be killed or rebuilt without affecting payments.

## Consequences
- Payment throughput and money invariants remain isolated from analytical load.
- Analytical views carry explicit `as_of` freshness and completeness metadata rather than claiming synchronous real-time truth.
