//! Committed PostgreSQL analytical export foundation (A-V2-M1A / A-V2-M2A).
//!
//! Strictly read-only on OLTP tables (`orders`, `payment_intents`, `payment_attempts`,
//! `evidence_claims`, `refunds`, `refund_evidence_claims`).
//! Uses durable unexported-event discovery (`NOT EXISTS` on `app.export_event_claims`),
//! bounded batch extraction, lease fencing, durable validated file receipts,
//! canonical row checksums, and monotonic checkpoints.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;

use contracts::ExportManifestDto;
use domain::TenantContext;
use sqlx::types::Uuid;
use sqlx::{PgPool, Postgres, Row, Transaction};

use crate::{DbError, begin_scoped_tx, parse_uuid};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExportDataset {
    FactPaymentIntent,
    FactPaymentAttempt,
    FactMoneyEvent,
    FactRefund,
    FactSettlement,
    FactReconCase,
}

impl ExportDataset {
    pub fn as_str(self) -> Result<&'static str, DbError> {
        match self {
            Self::FactPaymentIntent => Ok("fact_payment_intent"),
            Self::FactPaymentAttempt => Ok("fact_payment_attempt"),
            Self::FactMoneyEvent => Ok("fact_money_event"),
            Self::FactRefund => Ok("fact_refund"),
            Self::FactSettlement | Self::FactReconCase => Err(DbError::InvalidState(
                "dataset gated: settlement and reconciliation tables are unavailable in this milestone".to_owned(),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractBatchConfig {
    pub max_rows: i64,
    pub lease_owner: String,
    pub lease_seconds: i64,
}

impl Default for ExtractBatchConfig {
    fn default() -> Self {
        Self {
            max_rows: 1_000,
            lease_owner: "analytics-exporter".to_owned(),
            lease_seconds: 300,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExportedFactRow {
    PaymentIntent {
        intent_id: Uuid,
        order_id: Uuid,
        tenant_id: Uuid,
        mode: String,
        status: String,
        amount_minor: i64,
        currency: String,
        refunded_minor: i64,
        reserved_refund_minor: i64,
        version: i64,
        updated_at: String,
    },
    PaymentAttempt {
        attempt_id: Uuid,
        intent_id: Uuid,
        operation_id: Uuid,
        tenant_id: Uuid,
        mode: String,
        rail: String,
        provider_key: String,
        account_ref: String,
        status: String,
        version: i64,
        updated_at: String,
    },
    MoneyEvent {
        event_id: Uuid,
        tenant_id: Uuid,
        mode: String,
        kind: String,
        intent_id: Uuid,
        operation_id: Uuid,
        provider_key: String,
        account_ref: String,
        amount_minor: i64,
        currency: String,
        claimed_at: String,
    },
    Refund {
        refund_id: Uuid,
        intent_id: Uuid,
        attempt_id: Uuid,
        operation_id: Uuid,
        tenant_id: Uuid,
        mode: String,
        provider_key: String,
        account_ref: String,
        amount_minor: i64,
        currency: String,
        status: String,
        version: i64,
        updated_at: String,
    },
}

impl ExportedFactRow {
    fn fact_identity(&self) -> (Uuid, i64) {
        match self {
            Self::PaymentIntent {
                intent_id, version, ..
            } => (*intent_id, *version),
            Self::PaymentAttempt {
                attempt_id,
                version,
                ..
            } => (*attempt_id, *version),
            Self::MoneyEvent { event_id, .. } => (*event_id, 1),
            Self::Refund {
                refund_id, version, ..
            } => (*refund_id, *version),
        }
    }

    fn canonical_line(&self) -> String {
        match self {
            Self::PaymentIntent {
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
            } => format!(
                "fact_payment_intent|{tenant_id}|{mode}|{intent_id}|{order_id}|{status}|{amount_minor}|{currency}|{refunded_minor}|{reserved_refund_minor}|{version}|{updated_at}"
            ),
            Self::PaymentAttempt {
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
            } => format!(
                "fact_payment_attempt|{tenant_id}|{mode}|{attempt_id}|{intent_id}|{operation_id}|{rail}|{provider_key}|{account_ref}|{status}|{version}|{updated_at}"
            ),
            Self::MoneyEvent {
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
            } => format!(
                "fact_money_event|{tenant_id}|{mode}|{event_id}|{kind}|{intent_id}|{operation_id}|{provider_key}|{account_ref}|{amount_minor}|{currency}|{claimed_at}"
            ),
            Self::Refund {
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
            } => format!(
                "fact_refund|{tenant_id}|{mode}|{refund_id}|{intent_id}|{attempt_id}|{operation_id}|{provider_key}|{account_ref}|{amount_minor}|{currency}|{status}|{version}|{updated_at}"
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedFactBatch {
    pub batch_id: Uuid,
    pub dataset: ExportDataset,
    pub batch_seq: i64,
    pub lease_generation: i64,
    pub row_count: i64,
    pub currency_sums: BTreeMap<String, i128>,
    pub currency_sums_json: String,
    pub checksum_sha256: String,
    pub rows: Vec<ExportedFactRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedPartRecord {
    pub batch_id: Uuid,
    pub manifest_id: Uuid,
    pub file_uri: String,
    pub file_sha256: String,
    pub row_count: i64,
    pub currency_sums_json: String,
    pub canonical_rows_sha256: String,
    pub as_of_epoch_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedFileReceiptInput {
    pub batch_id: Uuid,
    pub file_uri: String,
    pub file_sha256: String,
    pub file_size_bytes: i64,
    pub row_count: i64,
    pub currency_sums: BTreeMap<String, i128>,
    pub canonical_rows_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedFileReceipt {
    pub receipt_id: Uuid,
    pub batch_id: Uuid,
    pub dataset: String,
    pub file_uri: String,
    pub file_sha256: String,
    pub file_size_bytes: i64,
    pub row_count: i64,
    pub currency_sums_json: String,
    pub canonical_rows_sha256: String,
    pub validated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderLifecycleRecord {
    pub order_id: Uuid,
    pub status: String,
    pub created_at_micros: i64,
    pub expires_at_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedDatasetSnapshot {
    pub dataset: ExportDataset,
    pub is_complete: bool,
    pub published_parts: Vec<PublishedPartRecord>,
    pub checkpoint_watermark_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedSnapshotWithEvidence {
    pub datasets: Vec<AuthorizedDatasetSnapshot>,
    pub attempt_latencies_ms: BTreeMap<Uuid, u32>,
    pub orders: Vec<OrderLifecycleRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedManifest {
    pub manifest: ExportManifestDto,
    pub batch_id: Uuid,
    pub dataset: String,
    pub completeness: String,
    pub currency_sums_json: String,
    pub file_uri: String,
    pub file_sha256: String,
}

#[derive(Clone)]
pub struct AnalyticsExportRepository {
    pool: PgPool,
}

impl AnalyticsExportRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Discovers committed unexported facts using durable `app.export_event_claims`
    /// (`NOT EXISTS`), claims disjoint `(fact_id, fact_version)` rows safely under
    /// concurrency, and stages a bounded `STAGED` batch with canonical row checksums.
    pub async fn extract_and_stage_batch(
        &self,
        ctx: &TenantContext,
        dataset: ExportDataset,
        cfg: &ExtractBatchConfig,
    ) -> Result<Option<ExportedFactBatch>, DbError> {
        let dataset_str = dataset.as_str()?;
        if cfg.max_rows <= 0 || cfg.max_rows > 100_000 {
            return Err(DbError::InvalidState(
                "max_rows must be between 1 and 100000".to_owned(),
            ));
        }
        if cfg.lease_seconds <= 0 || cfg.lease_owner.trim().is_empty() {
            return Err(DbError::InvalidState(
                "lease_owner and positive lease_seconds are required".to_owned(),
            ));
        }

        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        sqlx::query(
            "INSERT INTO app.export_checkpoints (tenant_id, mode, dataset)
             VALUES ($1, $2::app.environment_mode, $3)
             ON CONFLICT (tenant_id, mode, dataset) DO NOTHING",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(dataset_str)
        .execute(&mut *tx)
        .await?;

        let candidates = match dataset {
            ExportDataset::FactPaymentIntent => {
                fetch_unexported_payment_intents(&mut tx, tenant_uuid, mode_str, cfg.max_rows)
                    .await?
            }
            ExportDataset::FactPaymentAttempt => {
                fetch_unexported_payment_attempts(&mut tx, tenant_uuid, mode_str, cfg.max_rows)
                    .await?
            }
            ExportDataset::FactMoneyEvent => {
                fetch_unexported_money_events(&mut tx, tenant_uuid, mode_str, cfg.max_rows).await?
            }
            ExportDataset::FactRefund => {
                fetch_unexported_refunds(&mut tx, tenant_uuid, mode_str, cfg.max_rows).await?
            }
            ExportDataset::FactSettlement | ExportDataset::FactReconCase => {
                return Err(DbError::InvalidState(
                    "dataset gated: settlement and reconciliation tables are unavailable"
                        .to_owned(),
                ));
            }
        };

        if candidates.is_empty() {
            tx.commit().await?;
            return Ok(None);
        }

        let max_ts = candidates
            .iter()
            .map(|r| r.0.as_str())
            .max()
            .unwrap_or("1970-01-01T00:00:00Z")
            .to_owned();
        let min_ts = candidates
            .iter()
            .map(|r| r.0.as_str())
            .min()
            .unwrap_or("1970-01-01T00:00:00Z")
            .to_owned();
        let min_id = candidates
            .iter()
            .map(|r| r.1)
            .min()
            .unwrap_or_else(Uuid::nil);
        let max_id = candidates
            .iter()
            .map(|r| r.1)
            .max()
            .unwrap_or_else(Uuid::nil);

        let next_seq: i64 = sqlx::query_scalar("SELECT nextval('app.export_batch_seq')")
            .fetch_one(&mut *tx)
            .await?;

        let batch_id: Uuid = sqlx::query_scalar(
            "INSERT INTO app.export_batches (
               tenant_id, mode, dataset,
               window_start_at, window_start_id,
               window_end_at, window_end_id,
               status, lease_owner, lease_expires_at, batch_seq
             )
             VALUES (
               $1, $2::app.environment_mode, $3,
               $4::timestamptz, $5, $6::timestamptz, $7,
               'CLAIMED', $8, now() + make_interval(secs => $9::int), $10
             )
             RETURNING id",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(dataset_str)
        .bind(&min_ts)
        .bind(min_id)
        .bind(&max_ts)
        .bind(max_id)
        .bind(&cfg.lease_owner)
        .bind(cfg.lease_seconds as i32)
        .bind(next_seq)
        .fetch_one(&mut *tx)
        .await?;

        let mut claimed_keys = HashSet::new();
        for (_, fact_id, fact_version, _) in &candidates {
            let claimed: Option<Uuid> = sqlx::query_scalar(
                "INSERT INTO app.export_event_claims (
                   tenant_id, mode, dataset, fact_id, fact_version, batch_id
                 )
                 VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6)
                 ON CONFLICT (tenant_id, mode, dataset, fact_id, fact_version) DO NOTHING
                 RETURNING fact_id",
            )
            .bind(tenant_uuid)
            .bind(mode_str)
            .bind(dataset_str)
            .bind(fact_id)
            .bind(fact_version)
            .bind(batch_id)
            .fetch_optional(&mut *tx)
            .await?;

            if claimed.is_some() {
                claimed_keys.insert((*fact_id, *fact_version));
            }
        }

        let mut rows: Vec<ExportedFactRow> = candidates
            .into_iter()
            .filter_map(|(_, fid, fver, row)| {
                if claimed_keys.contains(&(fid, fver)) {
                    Some(row)
                } else {
                    None
                }
            })
            .collect();

        if rows.is_empty() {
            sqlx::query(
                "UPDATE app.export_batches SET status = 'FAILED'
                 WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
            )
            .bind(batch_id)
            .bind(tenant_uuid)
            .bind(mode_str)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(None);
        }

        rows.sort_by_key(ExportedFactRow::fact_identity);

        let mut currency_sums: BTreeMap<String, i128> = BTreeMap::new();
        let mut canonical_payload = String::new();
        for row in &rows {
            match row {
                ExportedFactRow::PaymentIntent {
                    amount_minor,
                    currency,
                    ..
                }
                | ExportedFactRow::MoneyEvent {
                    amount_minor,
                    currency,
                    ..
                }
                | ExportedFactRow::Refund {
                    amount_minor,
                    currency,
                    ..
                } => {
                    let entry = currency_sums.entry(currency.clone()).or_insert(0);
                    *entry = entry
                        .checked_add(i128::from(*amount_minor))
                        .ok_or_else(|| DbError::InvalidState("currency sum overflow".to_owned()))?;
                }
                ExportedFactRow::PaymentAttempt { .. } => {}
            }
            let _ = writeln!(canonical_payload, "{}", row.canonical_line());
        }

        let currency_sums_json = serialize_currency_sums(&currency_sums);
        let row_count = i64::try_from(rows.len())
            .map_err(|_| DbError::InvalidState("row count overflow".to_owned()))?;

        let checksum_sha256: String =
            sqlx::query_scalar("SELECT encode(sha256(convert_to($1, 'UTF8')), 'hex')")
                .bind(&canonical_payload)
                .fetch_one(&mut *tx)
                .await?;

        sqlx::query(
            "UPDATE app.export_batches
             SET status = 'STAGED',
                 row_count = $1,
                 currency_sums_json = $2,
                 checksum_sha256 = $3
             WHERE id = $4 AND tenant_id = $5 AND mode = $6::app.environment_mode",
        )
        .bind(row_count)
        .bind(&currency_sums_json)
        .bind(&checksum_sha256)
        .bind(batch_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok(Some(ExportedFactBatch {
            batch_id,
            dataset,
            batch_seq: next_seq,
            lease_generation: 1,
            row_count,
            currency_sums,
            currency_sums_json,
            checksum_sha256,
            rows,
        }))
    }

    async fn record_validated_file_receipt_inner(
        &self,
        ctx: &TenantContext,
        input: &ValidatedFileReceiptInput,
        expected_lease_generation: i64,
    ) -> Result<ValidatedFileReceipt, DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        if input.file_uri.trim().is_empty()
            || input.file_sha256.len() != 64
            || !input.file_sha256.bytes().all(|b| b.is_ascii_hexdigit())
            || input.canonical_rows_sha256.len() != 64
            || !input
                .canonical_rows_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
            || input.file_size_bytes < 0
        {
            return Err(DbError::InvalidState(
                "invalid file receipt metadata".to_owned(),
            ));
        }
        let expected_sums_json = serialize_currency_sums(&input.currency_sums);

        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let batch = sqlx::query(
            "SELECT dataset, status, row_count, currency_sums_json, checksum_sha256, lease_generation
             FROM app.export_batches
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode
             FOR UPDATE",
        )
        .bind(input.batch_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| DbError::InvalidState("export batch not found".to_owned()))?;

        let actual_gen: i64 = batch.get("lease_generation");
        if actual_gen != expected_lease_generation {
            return Err(DbError::InvalidState(format!(
                "stale lease generation: expected {expected_lease_generation}, actual {actual_gen}"
            )));
        }

        let dataset: String = batch.get("dataset");
        let status: String = batch.get("status");
        let batch_rows: i64 = batch.get("row_count");
        let batch_sums: String = batch.get("currency_sums_json");
        let batch_checksum: String = batch.get("checksum_sha256");

        if status == "VALIDATED" || status == "PUBLISHED" {
            let existing = sqlx::query(
                "SELECT id, file_uri, file_sha256, file_size_bytes, row_count,
                        currency_sums_json, canonical_rows_sha256, validated_at::text
                 FROM app.export_file_receipts
                 WHERE batch_id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
            )
            .bind(input.batch_id)
            .bind(tenant_uuid)
            .bind(mode_str)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| {
                DbError::InvalidState("batch marked validated without file receipt".to_owned())
            })?;

            let existing_file_sha: String = existing.get("file_sha256");
            let existing_canonical: String = existing.get("canonical_rows_sha256");
            let existing_rows: i64 = existing.get("row_count");
            if existing_file_sha != input.file_sha256
                || existing_canonical != input.canonical_rows_sha256
                || existing_rows != input.row_count
            {
                return Err(DbError::InvalidState(
                    "conflicting file receipt for already validated batch".to_owned(),
                ));
            }
            tx.commit().await?;
            return Ok(ValidatedFileReceipt {
                receipt_id: existing.get("id"),
                batch_id: input.batch_id,
                dataset,
                file_uri: existing.get("file_uri"),
                file_sha256: existing_file_sha,
                file_size_bytes: existing.get("file_size_bytes"),
                row_count: existing_rows,
                currency_sums_json: existing.get("currency_sums_json"),
                canonical_rows_sha256: existing_canonical,
                validated_at: existing.get("validated_at"),
            });
        }

        if status != "STAGED" {
            return Err(DbError::InvalidState(format!(
                "cannot record file receipt for batch in status {status}"
            )));
        }

        if input.row_count != batch_rows
            || expected_sums_json != batch_sums
            || input.canonical_rows_sha256 != batch_checksum
        {
            return Err(DbError::InvalidState(
                "file receipt validation failed: row count, currency sums, or canonical checksum mismatch".to_owned(),
            ));
        }

        let rec = sqlx::query(
            "INSERT INTO app.export_file_receipts (
               tenant_id, mode, batch_id, dataset, file_uri, file_sha256,
               file_size_bytes, row_count, currency_sums_json, canonical_rows_sha256
             )
             VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6, $7, $8, $9, $10)
             RETURNING id, validated_at::text",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(input.batch_id)
        .bind(&dataset)
        .bind(&input.file_uri)
        .bind(&input.file_sha256)
        .bind(input.file_size_bytes)
        .bind(input.row_count)
        .bind(&expected_sums_json)
        .bind(&input.canonical_rows_sha256)
        .fetch_one(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE app.export_batches SET status = 'VALIDATED'
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
        )
        .bind(input.batch_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok(ValidatedFileReceipt {
            receipt_id: rec.get("id"),
            batch_id: input.batch_id,
            dataset,
            file_uri: input.file_uri.clone(),
            file_sha256: input.file_sha256.clone(),
            file_size_bytes: input.file_size_bytes,
            row_count: input.row_count,
            currency_sums_json: expected_sums_json,
            canonical_rows_sha256: input.canonical_rows_sha256.clone(),
            validated_at: rec.get("validated_at"),
        })
    }

    async fn publish_export_manifest_inner(
        &self,
        ctx: &TenantContext,
        batch_id: Uuid,
        expected_lease_generation: i64,
    ) -> Result<PublishedManifest, DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let batch = sqlx::query(
            "SELECT dataset, status, window_end_at::text AS window_end_at, window_end_id,
                    row_count, currency_sums_json, checksum_sha256, batch_seq, lease_generation
             FROM app.export_batches
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode
             FOR UPDATE",
        )
        .bind(batch_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| DbError::InvalidState("export batch not found".to_owned()))?;

        let actual_gen: i64 = batch.get("lease_generation");
        if actual_gen != expected_lease_generation {
            return Err(DbError::InvalidState(format!(
                "stale lease generation: expected {expected_lease_generation}, actual {actual_gen}"
            )));
        }

        let dataset: String = batch.get("dataset");
        let status: String = batch.get("status");
        let window_end_at: String = batch.get("window_end_at");
        let window_end_id: Uuid = batch.get("window_end_id");
        let row_count: i64 = batch.get("row_count");
        let currency_sums_json: String = batch.get("currency_sums_json");
        let checksum_sha256: String = batch.get("checksum_sha256");
        let batch_seq: i64 = batch.get("batch_seq");

        let receipt = sqlx::query(
            "SELECT file_uri, file_sha256, row_count, currency_sums_json, canonical_rows_sha256
             FROM app.export_file_receipts
             WHERE batch_id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
        )
        .bind(batch_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            DbError::InvalidState("validated file receipt required before publication".to_owned())
        })?;

        let file_uri: String = receipt.get("file_uri");
        let file_sha256: String = receipt.get("file_sha256");
        let receipt_rows: i64 = receipt.get("row_count");
        let receipt_sums: String = receipt.get("currency_sums_json");
        let receipt_checksum: String = receipt.get("canonical_rows_sha256");

        if receipt_rows != row_count
            || receipt_sums != currency_sums_json
            || receipt_checksum != checksum_sha256
        {
            return Err(DbError::InvalidState(
                "file receipt does not match export batch".to_owned(),
            ));
        }

        if status == "PUBLISHED" {
            let existing = sqlx::query(
                "SELECT id, schema_version, published_at::text, completeness
                 FROM app.export_manifests
                 WHERE batch_id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
            )
            .bind(batch_id)
            .bind(tenant_uuid)
            .bind(mode_str)
            .fetch_one(&mut *tx)
            .await?;

            tx.commit().await?;
            return Ok(PublishedManifest {
                manifest: ExportManifestDto {
                    manifest_id: existing.get::<Uuid, _>("id").to_string(),
                    tenant_id: ctx.tenant_id().to_string(),
                    mode: ctx.mode().into(),
                    schema_version: existing.get("schema_version"),
                    exported_at: existing.get("published_at"),
                    row_count: u64::try_from(row_count).unwrap_or(0),
                    sha256: file_sha256,
                },
                batch_id,
                dataset,
                completeness: existing.get("completeness"),
                currency_sums_json,
                file_uri,
                file_sha256: receipt.get("file_sha256"),
            });
        }

        if status != "VALIDATED" {
            return Err(DbError::InvalidState(format!(
                "batch must be VALIDATED before publishing, found {status}"
            )));
        }

        // Revision-aware guard: ensure no higher fact_version for any claim in this batch was already published.
        let stale_conflict: bool = sqlx::query_scalar(
            "SELECT EXISTS (
               SELECT 1
               FROM app.export_event_claims mine
               JOIN app.export_event_claims newer
                 ON newer.tenant_id = mine.tenant_id
                AND newer.mode = mine.mode
                AND newer.dataset = mine.dataset
                AND newer.fact_id = mine.fact_id
                AND newer.fact_version > mine.fact_version
               JOIN app.export_batches b
                 ON b.id = newer.batch_id
                AND b.tenant_id = newer.tenant_id
                AND b.mode = newer.mode
               WHERE mine.batch_id = $1
                 AND mine.tenant_id = $2
                 AND mine.mode = $3::app.environment_mode
                 AND b.status = 'PUBLISHED'
             )",
        )
        .bind(batch_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_one(&mut *tx)
        .await?;

        if stale_conflict {
            return Err(DbError::InvalidState(
                "stale revision conflict: newer fact version already published".to_owned(),
            ));
        }

        let manifest_row = sqlx::query(
            "INSERT INTO app.export_manifests (
               tenant_id, mode, dataset, batch_id, schema_version, as_of,
               completeness, row_count, currency_sums_json, sha256
             )
             VALUES (
               $1, $2::app.environment_mode, $3, $4, '1',
               GREATEST(clock_timestamp(), $5::timestamptz + interval '1 microsecond'),
               'COMPLETE', $6, $7, $8
             )
             RETURNING id, published_at::text",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(&dataset)
        .bind(batch_id)
        .bind(&window_end_at)
        .bind(row_count)
        .bind(&currency_sums_json)
        .bind(&file_sha256)
        .fetch_one(&mut *tx)
        .await?;

        let manifest_id: Uuid = manifest_row.get("id");
        let published_at: String = manifest_row.get("published_at");

        sqlx::query(
            "UPDATE app.export_batches
             SET status = 'PUBLISHED', manifest_id = $1
             WHERE id = $2 AND tenant_id = $3 AND mode = $4::app.environment_mode",
        )
        .bind(manifest_id)
        .bind(batch_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .execute(&mut *tx)
        .await?;

        // Advance checkpoint monotonically only after manifest is durable.
        sqlx::query(
            "UPDATE app.export_checkpoints
             SET watermark_at = GREATEST(watermark_at, $1::timestamptz),
                 watermark_id = CASE
                   WHEN $1::timestamptz > watermark_at THEN $2
                   WHEN $1::timestamptz = watermark_at AND $2 > watermark_id THEN $2
                   ELSE watermark_id
                 END,
                 last_manifest_id = $3,
                 last_published_seq = GREATEST(last_published_seq + 1, $4),
                 published_batch_count = published_batch_count + 1
             WHERE tenant_id = $5 AND mode = $6::app.environment_mode AND dataset = $7",
        )
        .bind(&window_end_at)
        .bind(window_end_id)
        .bind(manifest_id)
        .bind(batch_seq)
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(&dataset)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        Ok(PublishedManifest {
            manifest: ExportManifestDto {
                manifest_id: manifest_id.to_string(),
                tenant_id: ctx.tenant_id().to_string(),
                mode: ctx.mode().into(),
                schema_version: "1".to_owned(),
                exported_at: published_at,
                row_count: u64::try_from(row_count).unwrap_or(0),
                sha256: file_sha256.clone(),
            },
            batch_id,
            dataset,
            completeness: "COMPLETE".to_owned(),
            currency_sums_json,
            file_uri,
            file_sha256,
        })
    }

    /// Crash recovery for interrupted `CLAIMED`/`STAGED` batches that lack a validated
    /// file receipt. Releases their event claims so committed rows can be re-extracted.
    pub async fn recover_interrupted_exports(
        &self,
        ctx: &TenantContext,
        dataset: ExportDataset,
    ) -> Result<u64, DbError> {
        let dataset_str = dataset.as_str()?;
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let interrupted: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM app.export_batches
             WHERE tenant_id = $1 AND mode = $2::app.environment_mode AND dataset = $3
               AND status IN ('CLAIMED', 'STAGED')
             FOR UPDATE",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(dataset_str)
        .fetch_all(&mut *tx)
        .await?;

        let count = u64::try_from(interrupted.len()).unwrap_or(0);
        for batch_id in interrupted {
            sqlx::query(
                "DELETE FROM app.export_event_claims
                 WHERE batch_id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
            )
            .bind(batch_id)
            .bind(tenant_uuid)
            .bind(mode_str)
            .execute(&mut *tx)
            .await?;

            sqlx::query(
                "UPDATE app.export_batches
                 SET status = 'FAILED', lease_generation = lease_generation + 1
                 WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
            )
            .bind(batch_id)
            .bind(tenant_uuid)
            .bind(mode_str)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(count)
    }

    /// Bumps lease_generation on an active batch (simulating lease takeover / fencing).
    pub async fn bump_lease_generation(
        &self,
        ctx: &TenantContext,
        batch_id: Uuid,
        new_owner: &str,
    ) -> Result<i64, DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let lease_gen: i64 = sqlx::query_scalar(
            "UPDATE app.export_batches
             SET lease_generation = lease_generation + 1, lease_owner = $1
             WHERE id = $2 AND tenant_id = $3 AND mode = $4::app.environment_mode
             RETURNING lease_generation",
        )
        .bind(new_owner)
        .bind(batch_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(lease_gen)
    }

    /// Fenced variant of `record_validated_file_receipt` enforcing `lease_generation` atomically
    /// inside the same `FOR UPDATE` transaction.
    pub async fn record_validated_file_receipt_fenced(
        &self,
        ctx: &TenantContext,
        input: &ValidatedFileReceiptInput,
        expected_lease_generation: i64,
    ) -> Result<ValidatedFileReceipt, DbError> {
        self.record_validated_file_receipt_inner(ctx, input, expected_lease_generation)
            .await
    }

    /// Fenced variant of `publish_export_manifest` enforcing `lease_generation` atomically
    /// inside the same `FOR UPDATE` transaction.
    pub async fn publish_export_manifest_fenced(
        &self,
        ctx: &TenantContext,
        batch_id: Uuid,
        expected_lease_generation: i64,
    ) -> Result<PublishedManifest, DbError> {
        self.publish_export_manifest_inner(ctx, batch_id, expected_lease_generation)
            .await
    }

    /// Reads a consistent authorized snapshot view for all requested datasets inside a single
    /// `REPEATABLE READ` PostgreSQL transaction so completeness, watermarks, and published parts
    /// are pinned to the exact same database snapshot under concurrent commits and exports.
    pub async fn read_authorized_snapshot(
        &self,
        ctx: &TenantContext,
        datasets: &[ExportDataset],
    ) -> Result<Vec<AuthorizedDatasetSnapshot>, DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(mode_str)
            .execute(&mut *tx)
            .await?;

        let mut out = Vec::with_capacity(datasets.len());
        for &dataset in datasets {
            let Ok(dataset_str) = dataset.as_str() else {
                out.push(AuthorizedDatasetSnapshot {
                    dataset,
                    is_complete: false,
                    published_parts: Vec::new(),
                    checkpoint_watermark_micros: 0,
                });
                continue;
            };

            let published_parts =
                list_published_parts_in_tx(&mut tx, tenant_uuid, mode_str, dataset_str).await?;
            let is_complete =
                is_dataset_complete_in_tx(&mut tx, tenant_uuid, mode_str, dataset, dataset_str)
                    .await?;
            let checkpoint_watermark_micros: i64 = sqlx::query_scalar(
                "SELECT COALESCE(
                   (SELECT (EXTRACT(EPOCH FROM watermark_at) * 1000000)::bigint
                    FROM app.export_checkpoints
                    WHERE tenant_id = $1 AND mode = $2::app.environment_mode AND dataset = $3),
                   0
                 )",
            )
            .bind(tenant_uuid)
            .bind(mode_str)
            .bind(dataset_str)
            .fetch_one(&mut *tx)
            .await?;

            out.push(AuthorizedDatasetSnapshot {
                dataset,
                is_complete,
                published_parts,
                checkpoint_watermark_micros,
            });
        }

        tx.commit().await?;
        Ok(out)
    }

    /// Lists all published Parquet part records for a dataset in deterministic batch_seq order.
    pub async fn list_published_parts(
        &self,
        ctx: &TenantContext,
        dataset: ExportDataset,
    ) -> Result<Vec<PublishedPartRecord>, DbError> {
        let dataset_str = dataset.as_str()?;
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let parts = list_published_parts_in_tx(&mut tx, tenant_uuid, mode_str, dataset_str).await?;
        tx.commit().await?;
        Ok(parts)
    }

    /// Returns true ONLY when zero unexported committed facts and zero non-published batches remain.
    pub async fn is_dataset_complete(
        &self,
        ctx: &TenantContext,
        dataset: ExportDataset,
    ) -> Result<bool, DbError> {
        let dataset_str = match dataset.as_str() {
            Ok(s) => s,
            Err(_) => return Ok(false),
        };
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let complete =
            is_dataset_complete_in_tx(&mut tx, tenant_uuid, mode_str, dataset, dataset_str).await?;
        tx.commit().await?;
        Ok(complete)
    }

    /// Reads snapshot-bound attempt latencies (from `app.payment_transitions` DISPATCHED -> SUCCEEDED/FAILED)
    /// and order lifecycle windows (from `app.orders`) as of `as_of_micros` in a single `REPEATABLE READ` view.
    /// Never fabricates missing transitions or consent.
    pub async fn read_snapshot_intelligence_evidence(
        &self,
        ctx: &TenantContext,
        as_of_micros: i64,
    ) -> Result<(BTreeMap<Uuid, u32>, Vec<OrderLifecycleRecord>), DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(mode_str)
            .execute(&mut *tx)
            .await?;

        let latency_rows = sqlx::query(
            "SELECT d.entity_id AS attempt_id,
                    FLOOR(EXTRACT(EPOCH FROM (t.occurred_at - d.occurred_at)) * 1000)::bigint AS latency_ms
             FROM app.payment_transitions d
             JOIN app.payment_transitions t
               ON t.tenant_id = d.tenant_id
              AND t.mode = d.mode
              AND t.entity_type = 'attempt'
              AND t.entity_id = d.entity_id
              AND t.to_state IN ('SUCCEEDED', 'FAILED')
             WHERE d.tenant_id = $1
               AND d.mode = $2::app.environment_mode
               AND d.entity_type = 'attempt'
               AND d.to_state = 'DISPATCHED'
               AND d.occurred_at <= (timestamptz 'epoch' + ($3::bigint * interval '1 microsecond'))
               AND t.occurred_at <= (timestamptz 'epoch' + ($3::bigint * interval '1 microsecond'))
               AND t.occurred_at >= d.occurred_at",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(as_of_micros)
        .fetch_all(&mut *tx)
        .await?;

        let mut latencies = BTreeMap::new();
        for r in latency_rows {
            let attempt_id: Uuid = r.get("attempt_id");
            let ms: i64 = r.get("latency_ms");
            if let Ok(ms_u32) = u32::try_from(ms.max(0)) {
                latencies.insert(attempt_id, ms_u32);
            }
        }

        let order_rows = sqlx::query(
            "SELECT id, status,
                    FLOOR(EXTRACT(EPOCH FROM created_at) * 1000000)::bigint AS created_micros,
                    FLOOR(EXTRACT(EPOCH FROM expires_at) * 1000000)::bigint AS expires_micros
             FROM app.orders
             WHERE tenant_id = $1
               AND mode = $2::app.environment_mode
               AND created_at <= (timestamptz 'epoch' + ($3::bigint * interval '1 microsecond'))
             ORDER BY created_at ASC, id ASC",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(as_of_micros)
        .fetch_all(&mut *tx)
        .await?;

        let orders = order_rows
            .into_iter()
            .map(|r| OrderLifecycleRecord {
                order_id: r.get("id"),
                status: r.get("status"),
                created_at_micros: r.get("created_micros"),
                expires_at_micros: r.get("expires_micros"),
            })
            .collect();

        tx.commit().await?;
        Ok((latencies, orders))
    }

    /// Reads the authorized snapshot (`datasets`, `published_parts`, `is_complete`, `watermark`)
    /// AND snapshot-bound supplementary evidence (`attempt_latencies_ms`, `orders`) in ONE single
    /// `REPEATABLE READ READ ONLY` PostgreSQL transaction.
    pub async fn read_authorized_snapshot_with_evidence(
        &self,
        ctx: &TenantContext,
        datasets: &[ExportDataset],
    ) -> Result<AuthorizedSnapshotWithEvidence, DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mode_str = ctx.mode().as_str();
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(mode_str)
            .execute(&mut *tx)
            .await?;

        let mut ds_out = Vec::with_capacity(datasets.len());
        let mut max_as_of = 1_i64;
        for &dataset in datasets {
            let Ok(dataset_str) = dataset.as_str() else {
                ds_out.push(AuthorizedDatasetSnapshot {
                    dataset,
                    is_complete: false,
                    published_parts: Vec::new(),
                    checkpoint_watermark_micros: 0,
                });
                continue;
            };

            let published_parts =
                list_published_parts_in_tx(&mut tx, tenant_uuid, mode_str, dataset_str).await?;
            let is_complete =
                is_dataset_complete_in_tx(&mut tx, tenant_uuid, mode_str, dataset, dataset_str)
                    .await?;
            let checkpoint_watermark_micros: i64 = sqlx::query_scalar(
                "SELECT COALESCE(
                   (SELECT (EXTRACT(EPOCH FROM watermark_at) * 1000000)::bigint
                    FROM app.export_checkpoints
                    WHERE tenant_id = $1 AND mode = $2::app.environment_mode AND dataset = $3),
                   0
                 )",
            )
            .bind(tenant_uuid)
            .bind(mode_str)
            .bind(dataset_str)
            .fetch_one(&mut *tx)
            .await?;

            max_as_of = max_as_of.max(checkpoint_watermark_micros);
            for p in &published_parts {
                max_as_of = max_as_of.max(p.as_of_epoch_micros);
            }

            ds_out.push(AuthorizedDatasetSnapshot {
                dataset,
                is_complete,
                published_parts,
                checkpoint_watermark_micros,
            });
        }

        let latency_rows = sqlx::query(
            "SELECT d.entity_id AS attempt_id,
                    FLOOR(EXTRACT(EPOCH FROM (t.occurred_at - d.occurred_at)) * 1000)::bigint AS latency_ms
             FROM app.payment_transitions d
             JOIN app.payment_transitions t
               ON t.tenant_id = d.tenant_id
              AND t.mode = d.mode
              AND t.entity_type = 'attempt'
              AND t.entity_id = d.entity_id
              AND t.to_state IN ('SUCCEEDED', 'FAILED')
             WHERE d.tenant_id = $1
               AND d.mode = $2::app.environment_mode
               AND d.entity_type = 'attempt'
               AND d.to_state = 'DISPATCHED'
               AND d.occurred_at <= (timestamptz 'epoch' + ($3::bigint * interval '1 microsecond'))
               AND t.occurred_at <= (timestamptz 'epoch' + ($3::bigint * interval '1 microsecond'))
               AND t.occurred_at >= d.occurred_at",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(max_as_of)
        .fetch_all(&mut *tx)
        .await?;

        let mut attempt_latencies_ms = BTreeMap::new();
        for r in latency_rows {
            let attempt_id: Uuid = r.get("attempt_id");
            let ms: i64 = r.get("latency_ms");
            if let Ok(ms_u32) = u32::try_from(ms.max(0)) {
                attempt_latencies_ms.insert(attempt_id, ms_u32);
            }
        }

        let order_rows = sqlx::query(
            "SELECT id, status,
                    FLOOR(EXTRACT(EPOCH FROM created_at) * 1000000)::bigint AS created_micros,
                    FLOOR(EXTRACT(EPOCH FROM expires_at) * 1000000)::bigint AS expires_micros
             FROM app.orders
             WHERE tenant_id = $1
               AND mode = $2::app.environment_mode
               AND created_at <= (timestamptz 'epoch' + ($3::bigint * interval '1 microsecond'))
             ORDER BY created_at ASC, id ASC",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(max_as_of)
        .fetch_all(&mut *tx)
        .await?;

        let orders = order_rows
            .into_iter()
            .map(|r| OrderLifecycleRecord {
                order_id: r.get("id"),
                status: r.get("status"),
                created_at_micros: r.get("created_micros"),
                expires_at_micros: r.get("expires_micros"),
            })
            .collect();

        tx.commit().await?;
        Ok(AuthorizedSnapshotWithEvidence {
            datasets: ds_out,
            attempt_latencies_ms,
            orders,
        })
    }
}

async fn list_published_parts_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode_str: &str,
    dataset_str: &str,
) -> Result<Vec<PublishedPartRecord>, DbError> {
    let rows = sqlx::query(
        "SELECT m.id AS manifest_id, m.batch_id, r.file_uri, r.file_sha256,
                r.row_count, r.currency_sums_json, r.canonical_rows_sha256,
                (EXTRACT(EPOCH FROM m.as_of) * 1000000)::bigint AS as_of_micros
         FROM app.export_manifests m
         JOIN app.export_file_receipts r
           ON r.batch_id = m.batch_id AND r.tenant_id = m.tenant_id AND r.mode = m.mode
         JOIN app.export_batches b
           ON b.id = m.batch_id AND b.tenant_id = m.tenant_id AND b.mode = m.mode
         WHERE m.tenant_id = $1 AND m.mode = $2::app.environment_mode AND m.dataset = $3
           AND b.status = 'PUBLISHED'
         ORDER BY b.batch_seq ASC, m.published_at ASC",
    )
    .bind(tenant_uuid)
    .bind(mode_str)
    .bind(dataset_str)
    .fetch_all(&mut **tx)
    .await?;

    Ok(rows
        .into_iter()
        .map(|r| PublishedPartRecord {
            batch_id: r.get("batch_id"),
            manifest_id: r.get("manifest_id"),
            file_uri: r.get("file_uri"),
            file_sha256: r.get("file_sha256"),
            row_count: r.get("row_count"),
            currency_sums_json: r.get("currency_sums_json"),
            canonical_rows_sha256: r.get("canonical_rows_sha256"),
            as_of_epoch_micros: r.get("as_of_micros"),
        })
        .collect())
}

async fn is_dataset_complete_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode_str: &str,
    dataset: ExportDataset,
    dataset_str: &str,
) -> Result<bool, DbError> {
    let has_inflight: bool = sqlx::query_scalar(
        "SELECT EXISTS (
           SELECT 1 FROM app.export_batches
           WHERE tenant_id = $1 AND mode = $2::app.environment_mode AND dataset = $3
             AND status IN ('CLAIMED', 'STAGED', 'VALIDATED')
         )",
    )
    .bind(tenant_uuid)
    .bind(mode_str)
    .bind(dataset_str)
    .fetch_one(&mut **tx)
    .await?;

    if has_inflight {
        return Ok(false);
    }

    let remaining = match dataset {
        ExportDataset::FactPaymentIntent => {
            fetch_unexported_payment_intents(tx, tenant_uuid, mode_str, 1).await?
        }
        ExportDataset::FactPaymentAttempt => {
            fetch_unexported_payment_attempts(tx, tenant_uuid, mode_str, 1).await?
        }
        ExportDataset::FactMoneyEvent => {
            fetch_unexported_money_events(tx, tenant_uuid, mode_str, 1).await?
        }
        ExportDataset::FactRefund => fetch_unexported_refunds(tx, tenant_uuid, mode_str, 1).await?,
        ExportDataset::FactSettlement | ExportDataset::FactReconCase => {
            return Ok(false);
        }
    };
    Ok(remaining.is_empty())
}

type FactCandidate = (String, Uuid, i64, ExportedFactRow);

async fn fetch_unexported_payment_intents(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    mode: &str,
    limit: i64,
) -> Result<Vec<FactCandidate>, DbError> {
    let rows = sqlx::query(
        "SELECT pi.id, pi.order_id, pi.tenant_id, pi.mode::text AS mode, pi.status::text AS status,
                pi.amount_minor, pi.currency::text AS currency, pi.refunded_minor,
                pi.reserved_refund_minor, pi.version, pi.updated_at::text AS updated_at
         FROM app.payment_intents pi
         WHERE pi.tenant_id = $1 AND pi.mode = $2::app.environment_mode
           AND NOT EXISTS (
             SELECT 1 FROM app.export_event_claims c
             WHERE c.tenant_id = pi.tenant_id
               AND c.mode = pi.mode
               AND c.dataset = 'fact_payment_intent'
               AND c.fact_id = pi.id
               AND c.fact_version >= pi.version
           )
         ORDER BY pi.updated_at ASC, pi.id ASC
         LIMIT $3",
    )
    .bind(tenant_id)
    .bind(mode)
    .bind(limit)
    .fetch_all(&mut **tx)
    .await?;

    Ok(rows
        .into_iter()
        .map(|r| {
            let id: Uuid = r.get("id");
            let version: i64 = r.get("version");
            let updated_at: String = r.get("updated_at");
            (
                updated_at.clone(),
                id,
                version,
                ExportedFactRow::PaymentIntent {
                    intent_id: id,
                    order_id: r.get("order_id"),
                    tenant_id: r.get("tenant_id"),
                    mode: r.get("mode"),
                    status: r.get("status"),
                    amount_minor: r.get("amount_minor"),
                    currency: r.get("currency"),
                    refunded_minor: r.get("refunded_minor"),
                    reserved_refund_minor: r.get("reserved_refund_minor"),
                    version,
                    updated_at,
                },
            )
        })
        .collect())
}

async fn fetch_unexported_payment_attempts(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    mode: &str,
    limit: i64,
) -> Result<Vec<FactCandidate>, DbError> {
    let rows = sqlx::query(
        "SELECT pa.id, pa.intent_id, pa.operation_id, pa.tenant_id, pa.mode::text AS mode,
                pa.rail, pa.provider_key,
                COALESCE(ars.selected_account_ref, 'acct_01') AS account_ref,
                pa.status::text AS status, pa.version, pa.updated_at::text AS updated_at
         FROM app.payment_attempts pa
         LEFT JOIN app.attempt_route_snapshots ars
           ON ars.attempt_id = pa.id AND ars.tenant_id = pa.tenant_id AND ars.mode = pa.mode
         WHERE pa.tenant_id = $1 AND pa.mode = $2::app.environment_mode
           AND NOT EXISTS (
             SELECT 1 FROM app.export_event_claims c
             WHERE c.tenant_id = pa.tenant_id
               AND c.mode = pa.mode
               AND c.dataset = 'fact_payment_attempt'
               AND c.fact_id = pa.id
               AND c.fact_version >= pa.version
           )
         ORDER BY pa.updated_at ASC, pa.id ASC
         LIMIT $3",
    )
    .bind(tenant_id)
    .bind(mode)
    .bind(limit)
    .fetch_all(&mut **tx)
    .await?;

    Ok(rows
        .into_iter()
        .map(|r| {
            let id: Uuid = r.get("id");
            let version: i64 = r.get("version");
            let updated_at: String = r.get("updated_at");
            (
                updated_at.clone(),
                id,
                version,
                ExportedFactRow::PaymentAttempt {
                    attempt_id: id,
                    intent_id: r.get("intent_id"),
                    operation_id: r.get("operation_id"),
                    tenant_id: r.get("tenant_id"),
                    mode: r.get("mode"),
                    rail: r.get("rail"),
                    provider_key: r.get("provider_key"),
                    account_ref: r.get("account_ref"),
                    status: r.get("status"),
                    version,
                    updated_at,
                },
            )
        })
        .collect())
}

async fn fetch_unexported_money_events(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    mode: &str,
    limit: i64,
) -> Result<Vec<FactCandidate>, DbError> {
    let rows = sqlx::query(
        "SELECT ec.id, ec.tenant_id, ec.mode::text AS mode, ec.intent_id, ec.operation_id,
                ec.provider_key, ec.provider_account_ref AS account_ref, ec.amount_minor,
                ec.currency::text AS currency, ec.claimed_at::text AS claimed_at
         FROM app.evidence_claims ec
         WHERE ec.tenant_id = $1 AND ec.mode = $2::app.environment_mode
           AND NOT EXISTS (
             SELECT 1 FROM app.export_event_claims c
             WHERE c.tenant_id = ec.tenant_id
               AND c.mode = ec.mode
               AND c.dataset = 'fact_money_event'
               AND c.fact_id = ec.id
               AND c.fact_version >= 1
           )
         ORDER BY ec.claimed_at ASC, ec.id ASC
         LIMIT $3",
    )
    .bind(tenant_id)
    .bind(mode)
    .bind(limit)
    .fetch_all(&mut **tx)
    .await?;

    Ok(rows
        .into_iter()
        .map(|r| {
            let id: Uuid = r.get("id");
            let claimed_at: String = r.get("claimed_at");
            (
                claimed_at.clone(),
                id,
                1,
                ExportedFactRow::MoneyEvent {
                    event_id: id,
                    tenant_id: r.get("tenant_id"),
                    mode: r.get("mode"),
                    kind: "PAYMENT_CAPTURE_CONFIRMED".to_owned(),
                    intent_id: r.get("intent_id"),
                    operation_id: r.get("operation_id"),
                    provider_key: r.get("provider_key"),
                    account_ref: r.get("account_ref"),
                    amount_minor: r.get("amount_minor"),
                    currency: r.get("currency"),
                    claimed_at,
                },
            )
        })
        .collect())
}

async fn fetch_unexported_refunds(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    mode: &str,
    limit: i64,
) -> Result<Vec<FactCandidate>, DbError> {
    let rows = sqlx::query(
        "SELECT rf.id, rf.intent_id, rf.attempt_id, rf.operation_id, rf.tenant_id,
                rf.mode::text AS mode, rf.provider_key, rf.provider_account_ref AS account_ref, rf.amount_minor,
                rf.currency::text AS currency, rf.status::text AS status, rf.version,
                rf.updated_at::text AS updated_at
         FROM app.refunds rf
         WHERE rf.tenant_id = $1 AND rf.mode = $2::app.environment_mode
           AND NOT EXISTS (
             SELECT 1 FROM app.export_event_claims c
             WHERE c.tenant_id = rf.tenant_id
               AND c.mode = rf.mode
               AND c.dataset = 'fact_refund'
               AND c.fact_id = rf.id
               AND c.fact_version >= rf.version
           )
         ORDER BY rf.updated_at ASC, rf.id ASC
         LIMIT $3",
    )
    .bind(tenant_id)
    .bind(mode)
    .bind(limit)
    .fetch_all(&mut **tx)
    .await?;

    Ok(rows
        .into_iter()
        .map(|r| {
            let id: Uuid = r.get("id");
            let version: i64 = r.get("version");
            let updated_at: String = r.get("updated_at");
            (
                updated_at.clone(),
                id,
                version,
                ExportedFactRow::Refund {
                    refund_id: id,
                    intent_id: r.get("intent_id"),
                    attempt_id: r.get("attempt_id"),
                    operation_id: r.get("operation_id"),
                    tenant_id: r.get("tenant_id"),
                    mode: r.get("mode"),
                    provider_key: r.get("provider_key"),
                    account_ref: r.get("account_ref"),
                    amount_minor: r.get("amount_minor"),
                    currency: r.get("currency"),
                    status: r.get("status"),
                    version,
                    updated_at,
                },
            )
        })
        .collect())
}

fn serialize_currency_sums(sums: &BTreeMap<String, i128>) -> String {
    let mut out = String::from("{");
    for (idx, (currency, total)) in sums.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "\"{currency}\":{total}");
    }
    out.push('}');
    out
}
