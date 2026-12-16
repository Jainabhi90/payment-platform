# ADR-0011: Apache DataFusion, Arrow, and Parquet for V2 Analytics

- **Approval Status:** Approved for V2 (PRD Revision 2.0; not installed in F0/V0/V1)

## Context
V2 introduces eight financial intelligence capabilities (`FI-01`..`FI-08`) requiring columnar analytical scans over millions of synthetic/historical payment facts.

## Considered Alternatives
1. **External cloud data warehouse (Snowflake/BigQuery):** Paid third-party dependency and data-residency complexity.
2. **ClickHouse / DuckDB:** Extra service or FFI boundary.
3. **Apache DataFusion + Arrow + Parquet in Rust:** Native Rust ecosystem, zero external service, columnar performance, and direct logical-plan security inspection.

## Decision
Use **Apache DataFusion**, **Apache Arrow**, and **Apache Parquet** in V2 (`apps/analytics-worker`), running in an isolated process from the same Cargo workspace.

## Consequences
- Unified Rust stack with per-request tenant-scoped sessions and logical-plan validation.
- Requires careful version pinning at V2 kickoff and benchmark validation (`G2-I5`) against PostgreSQL baselines.
