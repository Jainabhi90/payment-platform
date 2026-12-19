# Analytics Architecture (V2)

> **Status:** Draft Baseline (F0) — V2 scope (`M5-I`). Not installed or implemented in F0/V0/V1.

## 1. Core Principle: OLTP / OLAP Separation

PostgreSQL owns authoritative financial truth. **Apache Arrow**, **Apache Parquet**, and **Apache DataFusion** form a strictly derived, read-only V2 analytical layer ([ADR-0010](adr/ADR-0010-oltp-olap-separation.md), [ADR-0011](adr/ADR-0011-datafusion-arrow-parquet.md)).

- Analytics failure, lag, or saturation must **never** block or degrade OLTP payment processing.
- Analytics has **zero** write privileges on payment, evidence, ledger, or outbox tables.
- Recommendations (`FI-RTE-*`, `FI-REC-01`, `FI-ANM-01`) never automatically dispatch charges, freeze funds, or approve ledger adjustments.

## 2. Six-Stage Pipeline

1. **Commit:** Payment, evidence, journal, and outbox commit atomically in PostgreSQL.
2. **Incremental Export:** Durable export job using committed event claims and completeness watermarks (never a naive `max(id)` cursor).
3. **Parquet Staging:** Write immutable temporary Parquet files with exact integer/decimal types, UTC timestamps, `tenant_id`, and `mode`. Validate row counts, per-currency sums, and checksums.
4. **Publish:** Atomically publish manifest referencing validated files; advance checkpoint only after manifest is durable.
5. **DataFusion Query:** Build a **per-request** DataFusion session registering only authorised tenant/mode manifest tables. Inspect logical plans to block DDL/DML, arbitrary file/URL reads, external tables, and cross-tenant joins. Enforce time, memory, row, and byte caps.
6. **Delivery:** Return `query_id`, `snapshot_id`, `as_of`, `completeness`, and `definition_version`.

## 3. Planned Datasets

- `fact_payment_intent`, `fact_payment_attempt`, `fact_money_event`, `fact_refund`, `fact_settlement`, `fact_recon_case`
- `dim_provider_policy`, `dim_merchant`, `export_batches` / manifests

The [FI synthetic contracts](../apps/analytics-worker/FI.md#synthetic-finance-source-contracts) add test-mode analytical tables for allocated reconciliation comparisons, observed processing costs and settlement observations. Publication is an adapter responsibility.
