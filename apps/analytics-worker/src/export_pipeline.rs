//! Complete PostgreSQL -> Arrow -> Parquet -> DataFusion export and snapshot pipeline (A-V2-M3A).

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::Write as _;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use arrow::array::{Array, Decimal128Array, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::compute::{concat_batches, take};
use arrow::datatypes::UInt32Type;
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use database::{
    AnalyticsExportRepository, AuthorizedDatasetSnapshot, ExportDataset, ExportedFactRow,
    ExtractBatchConfig, OrderLifecycleRecord, PublishedManifest, ValidatedFileReceiptInput,
};
use domain::{TenantContext, Uuid};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sha2::{Digest, Sha256};

use crate::{
    AnalyticsError as E, Completeness, Dataset, DatasetManifest, EncodedPart, Limits,
    MAX_PART_BYTES, MAX_PART_ROWS, QueryResult, SCHEMA_VERSION, SnapshotManifest, encode_part,
    query, schema, validate_batch,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotAssemblyLimits {
    pub max_input_rows: usize,
    pub max_input_bytes: usize,
    pub max_assembly_bytes: usize,
    pub max_parts: usize,
}

impl Default for SnapshotAssemblyLimits {
    fn default() -> Self {
        let defaults = Limits::default();
        Self {
            max_input_rows: defaults.input_rows,
            max_input_bytes: defaults.input_bytes,
            max_assembly_bytes: defaults.memory_bytes,
            max_parts: 256,
        }
    }
}

pub fn to_arrow_dataset(dataset: ExportDataset) -> Result<Dataset, E> {
    match dataset {
        ExportDataset::FactPaymentIntent => Ok(Dataset::PaymentIntents),
        ExportDataset::FactPaymentAttempt => Ok(Dataset::PaymentAttempts),
        ExportDataset::FactMoneyEvent => Ok(Dataset::MoneyEvents),
        ExportDataset::FactRefund => Ok(Dataset::Refunds),
        ExportDataset::FactSettlement | ExportDataset::FactReconCase => Err(E::Manifest),
    }
}

/// Converts committed PostgreSQL fact rows into a schema-validated Arrow `RecordBatch`.
pub fn build_record_batch(
    scope: TenantContext,
    dataset: ExportDataset,
    rows: &[ExportedFactRow],
) -> Result<RecordBatch, E> {
    let arrow_ds = to_arrow_dataset(dataset)?;
    let target_schema = schema(arrow_ds);
    let tenant_str = scope.tenant_id().to_string();
    let mode_str = scope.mode().as_str().to_owned();

    match dataset {
        ExportDataset::FactPaymentIntent => {
            let mut tenants = Vec::with_capacity(rows.len());
            let mut modes = Vec::with_capacity(rows.len());
            let mut intent_ids = Vec::with_capacity(rows.len());
            let mut order_ids = Vec::with_capacity(rows.len());
            let mut statuses = Vec::with_capacity(rows.len());
            let mut amount_minors = Vec::with_capacity(rows.len());
            let mut currencies = Vec::with_capacity(rows.len());
            let mut refunded_minors = Vec::with_capacity(rows.len());
            let mut reserved_refund_minors = Vec::with_capacity(rows.len());
            let mut versions = Vec::with_capacity(rows.len());
            let mut updated_ats = Vec::with_capacity(rows.len());

            for row in rows {
                let ExportedFactRow::PaymentIntent {
                    intent_id,
                    order_id,
                    tenant_id,
                    mode,
                    status,
                    amount_minor,
                    currency,
                    refunded_minor,
                    reserved_refund_minor,
                    version,
                    updated_at,
                } = row
                else {
                    return Err(E::Schema);
                };
                if tenant_id.to_string() != tenant_str || mode != &mode_str {
                    return Err(E::Scope);
                }
                tenants.push(tenant_str.clone());
                modes.push(mode_str.clone());
                intent_ids.push(intent_id.to_string());
                order_ids.push(order_id.to_string());
                statuses.push(status.clone());
                amount_minors.push(i128::from(*amount_minor));
                currencies.push(currency.clone());
                refunded_minors.push(i128::from(*refunded_minor));
                reserved_refund_minors.push(i128::from(*reserved_refund_minor));
                versions.push(*version);
                updated_ats.push(parse_pg_timestamp_micros(updated_at)?);
            }

            let amt_arr = Decimal128Array::from(amount_minors)
                .with_precision_and_scale(28, 0)
                .map_err(|_| E::Data)?;
            let ref_arr = Decimal128Array::from(refunded_minors)
                .with_precision_and_scale(28, 0)
                .map_err(|_| E::Data)?;
            let res_arr = Decimal128Array::from(reserved_refund_minors)
                .with_precision_and_scale(28, 0)
                .map_err(|_| E::Data)?;
            let ts_arr = TimestampMicrosecondArray::from(updated_ats).with_timezone("UTC");

            RecordBatch::try_new(
                target_schema,
                vec![
                    Arc::new(StringArray::from(tenants)),
                    Arc::new(StringArray::from(modes)),
                    Arc::new(StringArray::from(intent_ids)),
                    Arc::new(StringArray::from(order_ids)),
                    Arc::new(StringArray::from(statuses)),
                    Arc::new(amt_arr),
                    Arc::new(StringArray::from(currencies)),
                    Arc::new(ref_arr),
                    Arc::new(res_arr),
                    Arc::new(Int64Array::from(versions)),
                    Arc::new(ts_arr),
                ],
            )
            .map_err(|_| E::Schema)
        }
        ExportDataset::FactPaymentAttempt => {
            let mut tenants = Vec::with_capacity(rows.len());
            let mut modes = Vec::with_capacity(rows.len());
            let mut attempt_ids = Vec::with_capacity(rows.len());
            let mut intent_ids = Vec::with_capacity(rows.len());
            let mut operation_ids = Vec::with_capacity(rows.len());
            let mut rails = Vec::with_capacity(rows.len());
            let mut provider_keys = Vec::with_capacity(rows.len());
            let mut account_refs = Vec::with_capacity(rows.len());
            let mut statuses = Vec::with_capacity(rows.len());
            let mut versions = Vec::with_capacity(rows.len());
            let mut updated_ats = Vec::with_capacity(rows.len());

            for row in rows {
                let ExportedFactRow::PaymentAttempt {
                    attempt_id,
                    intent_id,
                    operation_id,
                    tenant_id,
                    mode,
                    rail,
                    provider_key,
                    account_ref,
                    status,
                    version,
                    updated_at,
                } = row
                else {
                    return Err(E::Schema);
                };
                if tenant_id.to_string() != tenant_str || mode != &mode_str {
                    return Err(E::Scope);
                }
                tenants.push(tenant_str.clone());
                modes.push(mode_str.clone());
                attempt_ids.push(attempt_id.to_string());
                intent_ids.push(intent_id.to_string());
                operation_ids.push(operation_id.to_string());
                rails.push(rail.clone());
                provider_keys.push(provider_key.clone());
                account_refs.push(account_ref.clone());
                statuses.push(status.clone());
                versions.push(*version);
                updated_ats.push(parse_pg_timestamp_micros(updated_at)?);
            }

            let ts_arr = TimestampMicrosecondArray::from(updated_ats).with_timezone("UTC");
            RecordBatch::try_new(
                target_schema,
                vec![
                    Arc::new(StringArray::from(tenants)),
                    Arc::new(StringArray::from(modes)),
                    Arc::new(StringArray::from(attempt_ids)),
                    Arc::new(StringArray::from(intent_ids)),
                    Arc::new(StringArray::from(operation_ids)),
                    Arc::new(StringArray::from(rails)),
                    Arc::new(StringArray::from(provider_keys)),
                    Arc::new(StringArray::from(account_refs)),
                    Arc::new(StringArray::from(statuses)),
                    Arc::new(Int64Array::from(versions)),
                    Arc::new(ts_arr),
                ],
            )
            .map_err(|_| E::Schema)
        }
        ExportDataset::FactMoneyEvent => {
            let mut tenants = Vec::with_capacity(rows.len());
            let mut modes = Vec::with_capacity(rows.len());
            let mut event_ids = Vec::with_capacity(rows.len());
            let mut kinds = Vec::with_capacity(rows.len());
            let mut intent_ids = Vec::with_capacity(rows.len());
            let mut operation_ids = Vec::with_capacity(rows.len());
            let mut provider_keys = Vec::with_capacity(rows.len());
            let mut account_refs = Vec::with_capacity(rows.len());
            let mut amount_minors = Vec::with_capacity(rows.len());
            let mut currencies = Vec::with_capacity(rows.len());
            let mut claimed_ats = Vec::with_capacity(rows.len());

            for row in rows {
                let ExportedFactRow::MoneyEvent {
                    event_id,
                    tenant_id,
                    mode,
                    kind,
                    intent_id,
                    operation_id,
                    provider_key,
                    account_ref,
                    amount_minor,
                    currency,
                    claimed_at,
                } = row
                else {
                    return Err(E::Schema);
                };
                if tenant_id.to_string() != tenant_str || mode != &mode_str {
                    return Err(E::Scope);
                }
                tenants.push(tenant_str.clone());
                modes.push(mode_str.clone());
                event_ids.push(event_id.to_string());
                kinds.push(kind.clone());
                intent_ids.push(intent_id.to_string());
                operation_ids.push(operation_id.to_string());
                provider_keys.push(provider_key.clone());
                account_refs.push(account_ref.clone());
                amount_minors.push(i128::from(*amount_minor));
                currencies.push(currency.clone());
                claimed_ats.push(parse_pg_timestamp_micros(claimed_at)?);
            }

            let amt_arr = Decimal128Array::from(amount_minors)
                .with_precision_and_scale(28, 0)
                .map_err(|_| E::Data)?;
            let ts_arr = TimestampMicrosecondArray::from(claimed_ats).with_timezone("UTC");
            RecordBatch::try_new(
                target_schema,
                vec![
                    Arc::new(StringArray::from(tenants)),
                    Arc::new(StringArray::from(modes)),
                    Arc::new(StringArray::from(event_ids)),
                    Arc::new(StringArray::from(kinds)),
                    Arc::new(StringArray::from(intent_ids)),
                    Arc::new(StringArray::from(operation_ids)),
                    Arc::new(StringArray::from(provider_keys)),
                    Arc::new(StringArray::from(account_refs)),
                    Arc::new(amt_arr),
                    Arc::new(StringArray::from(currencies)),
                    Arc::new(ts_arr),
                ],
            )
            .map_err(|_| E::Schema)
        }
        ExportDataset::FactRefund => {
            let mut tenants = Vec::with_capacity(rows.len());
            let mut modes = Vec::with_capacity(rows.len());
            let mut refund_ids = Vec::with_capacity(rows.len());
            let mut intent_ids = Vec::with_capacity(rows.len());
            let mut attempt_ids = Vec::with_capacity(rows.len());
            let mut operation_ids = Vec::with_capacity(rows.len());
            let mut provider_keys = Vec::with_capacity(rows.len());
            let mut account_refs = Vec::with_capacity(rows.len());
            let mut amount_minors = Vec::with_capacity(rows.len());
            let mut currencies = Vec::with_capacity(rows.len());
            let mut statuses = Vec::with_capacity(rows.len());
            let mut versions = Vec::with_capacity(rows.len());
            let mut updated_ats = Vec::with_capacity(rows.len());

            for row in rows {
                let ExportedFactRow::Refund {
                    refund_id,
                    intent_id,
                    attempt_id,
                    operation_id,
                    tenant_id,
                    mode,
                    provider_key,
                    account_ref,
                    amount_minor,
                    currency,
                    status,
                    version,
                    updated_at,
                } = row
                else {
                    return Err(E::Schema);
                };
                if tenant_id.to_string() != tenant_str || mode != &mode_str {
                    return Err(E::Scope);
                }
                tenants.push(tenant_str.clone());
                modes.push(mode_str.clone());
                refund_ids.push(refund_id.to_string());
                intent_ids.push(intent_id.to_string());
                attempt_ids.push(attempt_id.to_string());
                operation_ids.push(operation_id.to_string());
                provider_keys.push(provider_key.clone());
                account_refs.push(account_ref.clone());
                amount_minors.push(i128::from(*amount_minor));
                currencies.push(currency.clone());
                statuses.push(status.clone());
                versions.push(*version);
                updated_ats.push(parse_pg_timestamp_micros(updated_at)?);
            }

            let amt_arr = Decimal128Array::from(amount_minors)
                .with_precision_and_scale(28, 0)
                .map_err(|_| E::Data)?;
            let ts_arr = TimestampMicrosecondArray::from(updated_ats).with_timezone("UTC");
            RecordBatch::try_new(
                target_schema,
                vec![
                    Arc::new(StringArray::from(tenants)),
                    Arc::new(StringArray::from(modes)),
                    Arc::new(StringArray::from(refund_ids)),
                    Arc::new(StringArray::from(intent_ids)),
                    Arc::new(StringArray::from(attempt_ids)),
                    Arc::new(StringArray::from(operation_ids)),
                    Arc::new(StringArray::from(provider_keys)),
                    Arc::new(StringArray::from(account_refs)),
                    Arc::new(amt_arr),
                    Arc::new(StringArray::from(currencies)),
                    Arc::new(StringArray::from(statuses)),
                    Arc::new(Int64Array::from(versions)),
                    Arc::new(ts_arr),
                ],
            )
            .map_err(|_| E::Schema)
        }
        ExportDataset::FactSettlement | ExportDataset::FactReconCase => Err(E::Manifest),
    }
}

/// Executes one bounded PostgreSQL -> Arrow -> Parquet -> crash-safe sync -> receipt -> manifest publish cycle.
pub async fn export_next_batch_to_parquet(
    repo: &AnalyticsExportRepository,
    ctx: TenantContext,
    dataset: ExportDataset,
    cfg: &ExtractBatchConfig,
    storage_dir: &Path,
) -> Result<Option<PublishedManifest>, E> {
    if cfg.max_rows <= 0 || usize::try_from(cfg.max_rows).map_or(true, |r| r > MAX_PART_ROWS) {
        return Err(E::InputLimit);
    }

    let Some(batch) = repo
        .extract_and_stage_batch(&ctx, dataset, cfg)
        .await
        .map_err(|_| E::Data)?
    else {
        return Ok(None);
    };

    let arrow_ds = to_arrow_dataset(dataset)?;
    let record_batch = build_record_batch(ctx, dataset, &batch.rows)?;
    let encoded = encode_part(ctx, arrow_ds, &[record_batch])?;

    let part_path = part_file_path(storage_dir, &ctx, arrow_ds, batch.batch_id);
    let parent = part_path.parent().ok_or(E::Parquet)?;
    fs::create_dir_all(parent).map_err(|_| E::Parquet)?;
    let tmp_path = part_path.with_extension("parquet.tmp");
    {
        let mut f = File::create(&tmp_path).map_err(|_| E::Parquet)?;
        f.write_all(encoded.bytes()).map_err(|_| E::Parquet)?;
        f.sync_all().map_err(|_| E::Parquet)?;
    }
    fs::rename(&tmp_path, &part_path).map_err(|_| E::Parquet)?;
    // Sync directory entry for crash-safe durable rename.
    File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| E::Parquet)?;

    // Read back from durable storage and verify SHA-256 before recording receipt.
    let read_back = fs::read(&part_path).map_err(|_| E::Parquet)?;
    let actual_sha: [u8; 32] = Sha256::digest(&read_back).into();
    if actual_sha != encoded.manifest().sha256 {
        return Err(E::Parquet);
    }

    let receipt_input = ValidatedFileReceiptInput {
        batch_id: batch.batch_id,
        file_uri: format!("file://{}", part_path.display()),
        file_sha256: hex_encode(&actual_sha),
        file_size_bytes: i64::try_from(read_back.len()).map_err(|_| E::InputLimit)?,
        row_count: batch.row_count,
        currency_sums: batch.currency_sums.clone(),
        canonical_rows_sha256: batch.checksum_sha256.clone(),
    };

    repo.record_validated_file_receipt_fenced(&ctx, &receipt_input, batch.lease_generation)
        .await
        .map_err(|_| E::Manifest)?;

    let published = repo
        .publish_export_manifest_fenced(&ctx, batch.batch_id, batch.lease_generation)
        .await
        .map_err(|_| E::Manifest)?;

    Ok(Some(published))
}

/// Assembles a consistent, authorized `SnapshotManifest` + verified Parquet bytes map
/// using default assembly budgets.
pub async fn assemble_authorized_snapshot(
    repo: &AnalyticsExportRepository,
    ctx: TenantContext,
    snapshot_id: Uuid,
    requested: &[ExportDataset],
    storage_dir: &Path,
) -> Result<(SnapshotManifest, BTreeMap<[u8; 32], Bytes>), E> {
    assemble_authorized_snapshot_with_limits(
        repo,
        ctx,
        snapshot_id,
        requested,
        storage_dir,
        SnapshotAssemblyLimits::default(),
    )
    .await
}

/// Assembles a consistent, authorized `SnapshotManifest` pinned to a single `REPEATABLE READ`
/// database view, with budgeted revision selection, conflict rejection, path safety, and
/// bounded multipart Parquet output.
pub async fn assemble_authorized_snapshot_with_limits(
    repo: &AnalyticsExportRepository,
    ctx: TenantContext,
    snapshot_id: Uuid,
    requested: &[ExportDataset],
    storage_dir: &Path,
    limits: SnapshotAssemblyLimits,
) -> Result<(SnapshotManifest, BTreeMap<[u8; 32], Bytes>), E> {
    let canonical_storage = fs::canonicalize(storage_dir).map_err(|_| E::Manifest)?;
    let db_snapshots = repo
        .read_authorized_snapshot(&ctx, requested)
        .await
        .map_err(|_| E::Data)?;
    assemble_from_db_snapshots(
        ctx,
        snapshot_id,
        requested.len(),
        db_snapshots,
        &canonical_storage,
        limits,
    )
}

/// Assembles a consistent `SnapshotManifest` AND snapshot-bound supplementary evidence
/// (`attempt_latencies_ms`, `orders`) from ONE single `REPEATABLE READ` PostgreSQL view.
pub async fn assemble_authorized_snapshot_with_evidence(
    repo: &AnalyticsExportRepository,
    ctx: TenantContext,
    snapshot_id: Uuid,
    requested: &[ExportDataset],
    storage_dir: &Path,
    limits: SnapshotAssemblyLimits,
) -> Result<
    (
        SnapshotManifest,
        BTreeMap<[u8; 32], Bytes>,
        BTreeMap<sqlx::types::Uuid, u32>,
        Vec<OrderLifecycleRecord>,
    ),
    E,
> {
    let canonical_storage = fs::canonicalize(storage_dir).map_err(|_| E::Manifest)?;
    let snap_ev = repo
        .read_authorized_snapshot_with_evidence(&ctx, requested)
        .await
        .map_err(|_| E::Data)?;
    let (manifest, parts) = assemble_from_db_snapshots(
        ctx,
        snapshot_id,
        requested.len(),
        snap_ev.datasets,
        &canonical_storage,
        limits,
    )?;
    Ok((
        manifest,
        parts,
        snap_ev.attempt_latencies_ms,
        snap_ev.orders,
    ))
}

fn assemble_from_db_snapshots(
    ctx: TenantContext,
    snapshot_id: Uuid,
    requested_count: usize,
    db_snapshots: Vec<AuthorizedDatasetSnapshot>,
    canonical_storage: &Path,
    limits: SnapshotAssemblyLimits,
) -> Result<(SnapshotManifest, BTreeMap<[u8; 32], Bytes>), E> {
    let mut all_complete = requested_count > 0;
    let mut max_as_of = 1_i64;
    let mut datasets = Vec::new();
    let mut parts_map: BTreeMap<[u8; 32], Bytes> = BTreeMap::new();
    let mut total_input_rows = 0usize;
    let mut total_input_bytes = 0usize;
    let mut assembly_memory_bytes = 0usize;
    let mut total_parts = 0usize;

    for ds_snap in db_snapshots {
        if !ds_snap.is_complete {
            all_complete = false;
        }
        max_as_of = max_as_of.max(ds_snap.checkpoint_watermark_micros.max(1));

        let Ok(arrow_ds) = to_arrow_dataset(ds_snap.dataset) else {
            all_complete = false;
            continue;
        };

        if ds_snap.published_parts.is_empty() {
            continue;
        }

        let mut part_batches = Vec::new();
        for rec in &ds_snap.published_parts {
            max_as_of = max_as_of.max(rec.as_of_epoch_micros.max(1));
            let (safe_path, pre_read_len) =
                validate_safe_storage_file(&rec.file_uri, canonical_storage)?;
            if pre_read_len > MAX_PART_BYTES {
                return Err(E::InputLimit);
            }
            total_input_bytes = total_input_bytes
                .checked_add(pre_read_len)
                .ok_or(E::InputLimit)?;
            if total_input_bytes > limits.max_input_bytes {
                return Err(E::InputLimit);
            }
            let file_bytes = Bytes::from(fs::read(&safe_path).map_err(|_| E::Parquet)?);
            if file_bytes.len() != pre_read_len {
                return Err(E::Manifest);
            }

            let actual_sha: [u8; 32] = Sha256::digest(&file_bytes).into();
            if hex_encode(&actual_sha) != rec.file_sha256 {
                return Err(E::Manifest);
            }

            let builder = ParquetRecordBatchReaderBuilder::try_new(file_bytes.clone())
                .map_err(|_| E::Parquet)?;
            let declared_schema = builder.schema().clone();
            if declared_schema != schema(arrow_ds) {
                return Err(E::Schema);
            }
            if usize::try_from(builder.metadata().file_metadata().num_rows()).ok()
                != usize::try_from(rec.row_count).ok()
            {
                return Err(E::Manifest);
            }
            let reader = builder.build().map_err(|_| E::Parquet)?;
            for batch in reader {
                let batch = batch
                    .map_err(|_| E::Parquet)?
                    .with_schema(declared_schema.clone())
                    .map_err(|_| E::Schema)?;
                validate_batch(ctx, arrow_ds, &batch)?;
                total_input_rows = total_input_rows
                    .checked_add(batch.num_rows())
                    .ok_or(E::InputLimit)?;
                if total_input_rows > limits.max_input_rows {
                    return Err(E::InputLimit);
                }
                assembly_memory_bytes = assembly_memory_bytes
                    .checked_add(batch.get_array_memory_size())
                    .ok_or(E::MemoryLimit)?;
                if assembly_memory_bytes > limits.max_assembly_bytes {
                    return Err(E::MemoryLimit);
                }
                part_batches.push(batch);
            }
        }

        let compacted_parts = compact_latest_revisions_multipart(ctx, arrow_ds, &part_batches)?;
        let mut part_manifests = Vec::with_capacity(compacted_parts.len());
        for encoded in compacted_parts {
            if encoded.manifest().row_count == 0 {
                continue;
            }
            total_parts = total_parts.checked_add(1).ok_or(E::InputLimit)?;
            if total_parts > limits.max_parts {
                return Err(E::InputLimit);
            }
            let sha = encoded.manifest().sha256;
            part_manifests.push(encoded.manifest().clone());
            parts_map.insert(sha, encoded.bytes().clone());
        }

        if !part_manifests.is_empty() {
            datasets.push(DatasetManifest {
                dataset: arrow_ds,
                schema_version: SCHEMA_VERSION,
                parts: part_manifests,
            });
        }
    }

    let completeness = if all_complete {
        Completeness::Complete
    } else {
        Completeness::Partial
    };

    Ok((
        SnapshotManifest {
            scope: ctx,
            snapshot_id,
            as_of: max_as_of,
            completeness,
            definition_version: SCHEMA_VERSION,
            datasets,
        },
        parts_map,
    ))
}

pub struct SnapshotRequest<'a> {
    pub snapshot_id: Uuid,
    pub requested: &'a [ExportDataset],
    pub storage_dir: &'a Path,
}

/// Convenience end-to-end query entrypoint: assembles authorized snapshot and runs DataFusion SQL.
pub async fn query_authorized_snapshot(
    repo: &AnalyticsExportRepository,
    ctx: TenantContext,
    req: SnapshotRequest<'_>,
    query_id: Uuid,
    sql: &str,
    limits: Limits,
) -> Result<QueryResult, E> {
    let assembly_limits = SnapshotAssemblyLimits {
        max_input_rows: limits.input_rows,
        max_input_bytes: limits.input_bytes,
        max_assembly_bytes: limits.memory_bytes,
        max_parts: 256,
    };
    let (manifest, parts) = assemble_authorized_snapshot_with_limits(
        repo,
        ctx,
        req.snapshot_id,
        req.requested,
        req.storage_dir,
        assembly_limits,
    )
    .await?;
    query(ctx, query_id, sql, &manifest, &parts, limits).await
}

/// Budgeted revision selection across batches with conflicting duplicate rejection
/// and bounded multipart Parquet output (`<= MAX_PART_ROWS` and `<= MAX_PART_BYTES` per part).
pub fn compact_latest_revisions_multipart(
    scope: TenantContext,
    dataset: Dataset,
    batches: &[RecordBatch],
) -> Result<Vec<EncodedPart>, E> {
    let target_schema = schema(dataset);
    if batches.is_empty() {
        return Ok(Vec::new());
    }

    let id_col_name = match dataset {
        Dataset::PaymentIntents => "intent_id",
        Dataset::PaymentAttempts => "attempt_id",
        Dataset::MoneyEvents => "event_id",
        Dataset::Refunds => "refund_id",
        _ => return Err(E::Schema),
    };
    let has_version = target_schema.index_of("version").is_ok();
    let id_idx = target_schema.index_of(id_col_name).map_err(|_| E::Schema)?;
    let ver_idx = if has_version {
        Some(target_schema.index_of("version").map_err(|_| E::Schema)?)
    } else {
        None
    };

    // Track (version, batch_idx, row_idx, content_sha256) per entity_id.
    // Also detect conflicting duplicate (entity_id, version) with different row content.
    let mut latest: HashMap<String, (i64, usize, usize, [u8; 32])> = HashMap::new();
    let mut seen_revisions: HashMap<(String, i64), [u8; 32]> = HashMap::new();

    for (batch_idx, batch) in batches.iter().enumerate() {
        if batch.schema() != target_schema {
            return Err(E::Schema);
        }
        let id_arr = batch
            .column(id_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or(E::Schema)?;
        let ver_arr = match ver_idx {
            Some(vi) => Some(
                batch
                    .column(vi)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or(E::Schema)?,
            ),
            None => None,
        };

        for row_idx in 0..batch.num_rows() {
            let entity_id = id_arr.value(row_idx).to_owned();
            let ver = ver_arr.map_or(1, |v| v.value(row_idx));
            let fp = row_fingerprint(batch, row_idx)?;

            if let Some(prev_fp) = seen_revisions.get(&(entity_id.clone(), ver)) {
                if prev_fp != &fp {
                    return Err(E::Data);
                }
            } else {
                seen_revisions.insert((entity_id.clone(), ver), fp);
            }

            match latest.get(&entity_id) {
                Some(&(best_ver, _, _, _)) if best_ver >= ver => {}
                _ => {
                    latest.insert(entity_id, (ver, batch_idx, row_idx, fp));
                }
            }
        }
    }

    if latest.is_empty() {
        return Ok(Vec::new());
    }
    drop(seen_revisions);

    // Order selected rows deterministically by (batch_idx, row_idx).
    let mut selected: Vec<(usize, usize)> = latest
        .into_values()
        .map(|(_, b_idx, r_idx, _)| (b_idx, r_idx))
        .collect();
    selected.sort_unstable();

    // Emit bounded Parquet parts (<= MAX_PART_ROWS rows and <= MAX_PART_BYTES per part).
    let mut out_parts = Vec::new();
    let mut chunk_start = 0usize;
    while chunk_start < selected.len() {
        let chunk_end = (chunk_start + MAX_PART_ROWS).min(selected.len());
        let slice = &selected[chunk_start..chunk_end];

        let mut sub_batches = Vec::new();
        let mut i = 0usize;
        while i < slice.len() {
            let batch_idx = slice[i].0;
            let mut j = i;
            let mut indices = Vec::new();
            while j < slice.len() && slice[j].0 == batch_idx {
                indices.push(u32::try_from(slice[j].1).map_err(|_| E::InputLimit)?);
                j += 1;
            }
            let idx_array = arrow::array::PrimitiveArray::<UInt32Type>::from(indices);
            let cols = batches[batch_idx]
                .columns()
                .iter()
                .map(|col| take(col.as_ref(), &idx_array, None))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| E::Data)?;
            sub_batches
                .push(RecordBatch::try_new(target_schema.clone(), cols).map_err(|_| E::Schema)?);
            i = j;
        }

        let chunk_batch = concat_batches(&target_schema, &sub_batches).map_err(|_| E::Data)?;
        let encoded = encode_part(scope, dataset, &[chunk_batch])?;
        if encoded.bytes().len() > MAX_PART_BYTES {
            return Err(E::InputLimit);
        }
        out_parts.push(encoded);
        chunk_start = chunk_end;
    }

    Ok(out_parts)
}

fn validate_safe_storage_file(
    file_uri: &str,
    canonical_storage: &Path,
) -> Result<(PathBuf, usize), E> {
    let raw_str = file_uri.strip_prefix("file://").ok_or(E::Manifest)?;
    let raw_path = Path::new(raw_str);
    if raw_path
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return Err(E::Scope);
    }
    let meta = fs::symlink_metadata(raw_path).map_err(|_| E::Manifest)?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(E::Scope);
    }
    let file_len = usize::try_from(meta.len()).map_err(|_| E::InputLimit)?;
    let canonical_file = fs::canonicalize(raw_path).map_err(|_| E::Manifest)?;
    if !canonical_file.starts_with(canonical_storage) {
        return Err(E::Scope);
    }
    Ok((canonical_file, file_len))
}

fn row_fingerprint(batch: &RecordBatch, row_idx: usize) -> Result<[u8; 32], E> {
    let mut hasher = Sha256::new();
    for col in batch.columns() {
        if col.is_null(row_idx) {
            hasher.update(b"\x00");
        } else if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
            hasher.update(b"\x01");
            hasher.update(arr.value(row_idx).as_bytes());
        } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
            hasher.update(b"\x02");
            hasher.update(arr.value(row_idx).to_le_bytes());
        } else if let Some(arr) = col.as_any().downcast_ref::<Decimal128Array>() {
            hasher.update(b"\x03");
            hasher.update(arr.value(row_idx).to_le_bytes());
        } else if let Some(arr) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
            hasher.update(b"\x04");
            hasher.update(arr.value(row_idx).to_le_bytes());
        } else {
            return Err(E::Schema);
        }
        hasher.update(b"|");
    }
    Ok(hasher.finalize().into())
}

fn part_file_path(
    storage_dir: &Path,
    ctx: &TenantContext,
    dataset: Dataset,
    batch_id: sqlx::types::Uuid,
) -> PathBuf {
    storage_dir
        .join(ctx.tenant_id().to_string())
        .join(ctx.mode().as_str())
        .join(dataset.name())
        .join(format!("{batch_id}.parquet"))
}

fn hex_encode(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Parses PostgreSQL `timestamptz::text` (e.g. `2026-12-17 18:22:07.123456+00`)
/// or RFC3339 into UTC microseconds since Unix epoch.
fn parse_pg_timestamp_micros(raw: &str) -> Result<i64, E> {
    let s = raw.trim();
    if s.len() < 19 {
        return Err(E::Data);
    }
    let year: i64 = s[0..4].parse().map_err(|_| E::Data)?;
    let month: u32 = s[5..7].parse().map_err(|_| E::Data)?;
    let day: u32 = s[8..10].parse().map_err(|_| E::Data)?;
    let hour: i64 = s[11..13].parse().map_err(|_| E::Data)?;
    let minute: i64 = s[14..16].parse().map_err(|_| E::Data)?;
    let second: i64 = s[17..19].parse().map_err(|_| E::Data)?;

    let rest = &s[19..];
    let (frac_micros, tz_part) = if let Some(after_dot) = rest.strip_prefix('.') {
        let end = after_dot
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(after_dot.len());
        let frac_str = &after_dot[..end];
        let mut padded = [b'0'; 6];
        for (i, b) in frac_str.bytes().take(6).enumerate() {
            padded[i] = b;
        }
        let micros: i64 = std::str::from_utf8(&padded)
            .map_err(|_| E::Data)?
            .parse()
            .map_err(|_| E::Data)?;
        (micros, &after_dot[end..])
    } else {
        (0_i64, rest)
    };

    let tz_offset_secs: i64 = if tz_part.is_empty() || tz_part == "Z" || tz_part == "z" {
        0
    } else if let Some(sign) = tz_part.chars().next() {
        let mult = match sign {
            '+' => 1_i64,
            '-' => -1_i64,
            _ => return Err(E::Data),
        };
        let digits = &tz_part[1..];
        let (hh, mm) = if let Some((h, m)) = digits.split_once(':') {
            (
                h.parse::<i64>().map_err(|_| E::Data)?,
                m.parse::<i64>().map_err(|_| E::Data)?,
            )
        } else if digits.len() >= 2 {
            let h = digits[0..2].parse::<i64>().map_err(|_| E::Data)?;
            let m = if digits.len() >= 4 {
                digits[2..4].parse::<i64>().map_err(|_| E::Data)?
            } else {
                0
            };
            (h, m)
        } else {
            return Err(E::Data);
        };
        mult * (hh * 3600 + mm * 60)
    } else {
        0
    };

    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3600 + minute * 60 + second - tz_offset_secs;
    Ok(secs * 1_000_000 + frac_micros)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = y - i64::from(m <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = i64::from(m);
    let d = i64::from(d);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
