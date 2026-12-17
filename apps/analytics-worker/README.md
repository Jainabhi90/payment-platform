# V2 analytics query engine

This crate implements the query-side contract for the isolated analytics worker. It operates on committed snapshot bytes in memory. Storage lookup, extraction, durable publication, manifest authorization and request authentication are provided by the caller.

## Manifest handoff

- Resolve tenant and mode from authenticated request context. Load the published manifest for that scope and pass them separately to `query`. Never treat a manifest from request JSON as authoritative.
- Provide one non-nil snapshot UUID, UTC export watermark in epoch microseconds, completeness, and a positive definition version. Supply the request's query UUID separately.
- Export using the typed dataset schemas from this crate. Schema version 1 uses canonical UUID strings, scoped tenant and mode columns, UTC microsecond timestamps, and Decimal128 with scale zero for exact INR minor units. A money event can be signed. Other balances are nonnegative. Recon carries separate expected and observed totals.
- Use `encode_part` for uncompressed, immutable Parquet of up to 1,024 rows per row group. Publish its SHA-256, row count and exact per-column INR sums in the authorized manifest. Fetch only those byte objects, keyed by digest. An empty table may have an empty part list. Reject duplicated parts and do not publish partial file sets as complete.
- Register only the datasets selected and authorized for the request. The query engine rechecks file hashes, data scope, schemas and totals before reading any table. It accepts plain SELECT queries with filters, grouping, exact basic arithmetic, COUNT/SUM/MIN/MAX, equijoins, sorting and limits. It rejects external relations, statements that write or change session state, floating-point casts, table functions and unapproved queries.
- Output is bounded Arrow IPC plus query/snapshot metadata. Query limits account for input Arrow buffers, DataFusion's execution pool, stream size and output rows. Spill stays disabled. Keep process-level CPU and memory isolation in the worker deployment for allocations outside DataFusion's accounting.

## Dependency pins

DataFusion 55.3.0 uses Arrow and Parquet 59.3.3 under Rust 1.100.1. The DataFusion SQL feature and the Parquet Arrow bridge are enabled directly. DataFusion's default feature bundle and disk-backed Parquet scanning are disabled. The workspace lockfile also pins transitive dependencies. SHA-256 and immutable byte buffers reuse packages already present in the workspace lockfile.

## Export adapter mapping

The four current fact schemas match the fields of `ExportedFactRow` in export commit `31026a2`, with scoped columns first, canonical UUID text and UTC timestamp conversion. Keep the extractor's canonical-row checksum separate from the SHA-256 of the Parquet object. Pass the object digest, byte length and row count to the validated-file receipt. The `amount_minor` total maps to the INR currency sum for intent, money-event and refund batches. Attempt batches have no monetary total.

Use the published `as_of` watermark, not the DTO's `exported_at` publication time. A query snapshot must pin the authorized dataset set and present one effective revision per fact ID. The query loader rejects duplicate fact IDs across parts. The current exporter publishes individual incremental batch manifests, so the adapter must assemble a consistent snapshot before issuing a multi-dataset query.
