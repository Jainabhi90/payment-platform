# V2 analytics query engine

The worker runs read-only SQL over committed, tenant-scoped snapshot bytes. The export adapter handles extraction, manifest authorization, storage lookup and durable publication.

See [Financial intelligence](FI.md) for FI-01, FI-02, FI-04 and FI-05 definitions and benchmarks.

## Export adapter handoff

1. Resolve tenant and mode from authenticated request context. In a consistent export view, pin the authorized dataset set, one effective revision per fact ID and a common UTC watermark. Supply the snapshot UUID, watermark in Unix microseconds, completeness, and a positive definition version in the manifest. Provide the query UUID separately.
2. The schema version 1 shapes cover the four exported fact datasets in commit `31026a2`. They use canonical UUID text, UTC microsecond timestamps, positive revision numbers where applicable, and exact Decimal128(28,0) INR minor units. Money events can be signed. Attempt batches carry no monetary total. Intent, money-event and refund receipts map the INR currency sum to `amount_minor`.
3. Use `encode_part` to produce uncompressed, immutable Parquet. A part is limited to 65,536 rows, 32 MiB, and 1,024 rows per row group. Use a part list for larger tables and an empty part list for an authorized empty table. Publish the part's file SHA-256, byte length, row count and exact totals. Keep the canonical-row digest separate for export validation.
4. For published export receipts, use `PartManifest::from_export_receipt` to map the file checksum, size, rows and INR totals. Apply storage and size authorization before fetching bytes. `visit_part` validates a receipt against its bytes in batches. Commit results from the visitor only after it returns success. The query engine independently rechecks the manifest and every byte object supplied.
5. Use the published `as_of` boundary from the assembled snapshot. The export DTO's `exported_at` is publication time. An incremental batch marked complete does not establish dataset or snapshot completeness. The query engine rejects missing or extra byte objects, repeated parts, duplicate fact IDs, and rows newer than `as_of`. Only the adapter can establish the common watermark, latest-revision selection, and completeness across the source datasets.

## Execution limits

Each request gets its own DataFusion session with only the authorized in-memory tables. SQL and logical-plan checks restrict queries to read-only `SELECT` with exact arithmetic and approved aggregates. `SUM` accepts validated monetary columns. Aggregate queries reject join cardinality bounds that could overflow `COUNT` or exceed exact monetary accumulation. Parquet checks cover file and footer lengths, data ranges, encoding, schema, row counts, tenant and mode, and signed totals. Parquet scans and equijoin output use bounded batches. The query returns Arrow IPC with query ID, snapshot ID, as-of, completeness, and definition version.

Input bytes and rows, retained Arrow data, the DataFusion memory pool, and IPC rows and bytes have budgets. Disk spilling is disabled. Timeouts and dropped requests stop blocking loading and planning at their next checkpoint. The worker deployment also needs CPU and memory isolation for library allocations outside DataFusion's pool and work already running inside a decoder or planner call.

## Dependencies and advisories

DataFusion 55.3.0 uses Arrow and Parquet 59.3.3 under Rust 1.100.1. DataFusion enables the SQL feature and Parquet enables the Arrow bridge. The lockfile pins the transitives. Direct `bytes` 1.12.2 supplies immutable shared buffers and Parquet's `ChunkReader` implementation without copying each part. Direct `sha2` 0.11.3 computes the file digest validated against the trusted receipt. Both reuse versions already locked in the workspace.

The locked dependency audit found zero known vulnerabilities and these informational maintenance advisories.

| Package | Advisory | Why it is present |
| --- | --- | --- |
| `chrono` 0.4.46 | [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543.html) | Arrow and DataFusion timestamp handling |
| `chrono-tz` 0.10.4 | [RUSTSEC-2026-0555](https://rustsec.org/advisories/RUSTSEC-2026-0555.html) | Arrow timezone support required by DataFusion |
| `humantime` 2.4.0 | [RUSTSEC-2026-0542](https://rustsec.org/advisories/RUSTSEC-2026-0542.html) | DataFusion's required `object_store` dependency |

These versions are retained for the pinned engine. Recheck the advisories when upgrading DataFusion and Arrow.

## Synthetic baseline

```sh
cargo run --locked --release -p analytics-worker --example synthetic_baseline -- 100000 1000000
```

The harness generates four providers in a single test tenant, with parts of 10,000 rows. It measures one fixture generation and verified Parquet encoding run and three independent queries per size. Query time includes in-memory receipt and Parquet validation, SQL planning, grouped COUNT/SUM, and Arrow IPC creation. Every run asserts the exact signed sums, row counts and metadata. The harness sets explicit synthetic input limits above the production defaults. The timing excludes PostgreSQL and storage network I/O.

Measured on ARM64 macOS with Rust 1.100.1 in the release profile.

| Rows | Parquet bytes | Generate and encode | Query samples | Median query | Rows per second |
| ---: | ---: | ---: | --- | ---: | ---: |
| 100,000 | 25,856,090 | 114 ms | 44, 46, 61 ms | 46 ms | 2.14M |
| 1,000,000 | 258,560,900 | 948 ms | 443, 476, 502 ms | 476 ms | 2.10M |

## Remaining scalability limitations

- Snapshot assembly currently loads verified parts for a tenant's requested datasets into bounded in-memory Arrow buffers (`SnapshotAssemblyLimits`: default `100,000` input rows, `16 MiB` input bytes, `64 MiB` assembly memory, `256` parts) and executes DataFusion queries on a single node without disk spilling.
- Parquet parts are staged on local POSIX storage (`file://` with symlink/traversal checks and directory `fsync`); distributed object storage (S3) and external catalog compaction are deferred.
- `fact_settlement` and `fact_recon_case` remain gated (`Completeness::Partial` when requested) until settlement and reconciliation tables land.
