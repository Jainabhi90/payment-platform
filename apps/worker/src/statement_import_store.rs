//! Durable `Test`-mode statement-import batch & row deduplication repository (`IMP-01` – `IMP-06`).
//!
//! Derives a deterministic **normalized-manifest fingerprint** (`request_hash`) from the
//! validated scope, format, counts, and ordered candidate fields (recomputing every row's
//! length-prefixed SHA-256 via `statement_import::compute_row_sha256`).
//!
//! Trust boundary: hashes are recomputed by this repository from caller-supplied candidate
//! fields (`normalized_manifest_hash`, not a raw-byte file hash), and direct scoped SQL inserts
//! are neither a trusted raw-file authority nor verified bank evidence (no DB-level hash
//! enforcement).

use std::collections::BTreeSet;

use database::DbError;
use domain::{Currency, EnvironmentMode, Money, TenantContext};
use sha2::{Digest, Sha256};
use sqlx::types::Uuid;
use sqlx::{Postgres, Row, Transaction};

use crate::statement_import::{
    MAX_IMPORT_BYTES, MAX_IMPORT_RECORDS, StatementFormat, StatementImportReport, StatementRowKind,
    compute_row_sha256, hash_len_prefixed, is_valid_rfc3339_timestamp,
};

pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 256;
pub const MAX_EXTERNAL_REF_BYTES: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistStatementRowInput {
    pub row_number: i32,
    pub external_ref: String,
    pub kind: StatementRowKind,
    pub amount: Money,
    pub occurred_at_rfc3339: String,
}

impl PersistStatementRowInput {
    pub fn from_report(report: &StatementImportReport) -> Result<Vec<Self>, DbError> {
        let mut out = Vec::with_capacity(report.accepted.len());
        for row in &report.accepted {
            let row_number = i32::try_from(row.row_number)
                .map_err(|_| DbError::InvalidState("row_number exceeds i32 range".to_owned()))?;
            out.push(Self {
                row_number,
                external_ref: row.external_ref.clone(),
                kind: row.kind,
                amount: row.amount,
                occurred_at_rfc3339: row.occurred_at_rfc3339.clone(),
            });
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementImportBatchRecord {
    pub id: Uuid,
    pub idempotency_key: String,
    pub normalized_manifest_hash: String,
    pub format: String,
    pub total_rows: i32,
    pub accepted_count: i32,
    pub duplicate_count: i32,
    pub quarantined_count: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordImportBatchResult {
    Recorded(StatementImportBatchRecord),
    Replayed(StatementImportBatchRecord),
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SqlxStatementImportRepository;

impl SqlxStatementImportRepository {
    pub const fn new() -> Self {
        Self
    }

    /// Transactionally records an immutable `Test`-mode statement-import batch and
    /// deduplicates candidate rows against previously committed `app.statement_import_rows`
    /// in the same `(tenant_id, 'test')` scope under `READ COMMITTED` isolation.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_import_batch_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        idempotency_key: &str,
        format: StatementFormat,
        total_rows: i32,
        candidate_rows: &[PersistStatementRowInput],
        in_batch_duplicates: i32,
        quarantined_count: i32,
    ) -> Result<RecordImportBatchResult, DbError> {
        if ctx.mode() != EnvironmentMode::Test {
            return Err(DbError::InvalidState(
                "statement import persistence is sandbox-only (EnvironmentMode::Test)".to_owned(),
            ));
        }
        if idempotency_key.trim().is_empty() || idempotency_key.len() > MAX_IDEMPOTENCY_KEY_BYTES {
            return Err(DbError::InvalidState(format!(
                "idempotency_key must be non-blank and <= {MAX_IDEMPOTENCY_KEY_BYTES} bytes"
            )));
        }
        let max_records_i32 = i32::try_from(MAX_IMPORT_RECORDS)
            .map_err(|_| DbError::InvalidState("MAX_IMPORT_RECORDS exceeds i32".to_owned()))?;
        if total_rows < 0
            || total_rows > max_records_i32
            || in_batch_duplicates < 0
            || in_batch_duplicates > max_records_i32
            || quarantined_count < 0
            || quarantined_count > max_records_i32
            || candidate_rows.len() > MAX_IMPORT_RECORDS
        {
            return Err(DbError::InvalidState(
                "statement import counts exceed bounded 10,000-record contract".to_owned(),
            ));
        }
        let candidate_len = i32::try_from(candidate_rows.len())
            .map_err(|_| DbError::InvalidState("candidate_rows exceeds i32".to_owned()))?;
        let computed_total = candidate_len
            .checked_add(in_batch_duplicates)
            .and_then(|v| v.checked_add(quarantined_count))
            .ok_or_else(|| DbError::InvalidState("statement import count overflow".to_owned()))?;
        if computed_total != total_rows {
            return Err(DbError::InvalidState(
                "statement import row counts do not sum to total_rows".to_owned(),
            ));
        }

        // Validate every candidate row and recompute canonical hashes BEFORE any DB work.
        let mut seen_row_nums = BTreeSet::new();
        let mut seen_row_hashes = BTreeSet::new();
        let mut verified_rows = Vec::with_capacity(candidate_rows.len());
        let mut aggregate_bytes: usize = 0;

        let format_str = match format {
            StatementFormat::Csv => "CSV",
            StatementFormat::JsonLines => "JSONL",
        };
        let mut manifest_hasher = Sha256::new();
        hash_len_prefixed(&mut manifest_hasher, ctx.tenant_id().to_string().as_bytes());
        hash_len_prefixed(&mut manifest_hasher, b"test");
        hash_len_prefixed(&mut manifest_hasher, format_str.as_bytes());
        hash_len_prefixed(&mut manifest_hasher, &total_rows.to_le_bytes());
        hash_len_prefixed(&mut manifest_hasher, &in_batch_duplicates.to_le_bytes());
        hash_len_prefixed(&mut manifest_hasher, &quarantined_count.to_le_bytes());

        for row in candidate_rows {
            if row.row_number < 1 {
                return Err(DbError::InvalidState(
                    "candidate row_number must be >= 1".to_owned(),
                ));
            }
            if !seen_row_nums.insert(row.row_number) {
                return Err(DbError::InvalidState(format!(
                    "duplicate candidate row_number {}",
                    row.row_number
                )));
            }
            let ext_ref = row.external_ref.trim();
            if ext_ref.is_empty() || ext_ref.len() > MAX_EXTERNAL_REF_BYTES {
                return Err(DbError::InvalidState(format!(
                    "candidate external_ref must be non-blank and <= {MAX_EXTERNAL_REF_BYTES} bytes"
                )));
            }
            if row.amount.currency() != Currency::Inr || row.amount.is_zero() {
                return Err(DbError::InvalidState(
                    "candidate amount must be strictly positive INR".to_owned(),
                ));
            }
            let occurred = row.occurred_at_rfc3339.trim();
            if !is_valid_rfc3339_timestamp(occurred) {
                return Err(DbError::InvalidState(
                    "candidate occurred_at_rfc3339 failed strict RFC 3339 validation".to_owned(),
                ));
            }
            let row_bytes = ext_ref
                .len()
                .checked_add(row.kind.as_str().len())
                .and_then(|v| v.checked_add(row.amount.to_digit_string().len()))
                .and_then(|v| v.checked_add(occurred.len()))
                .ok_or_else(|| DbError::InvalidState("candidate byte count overflow".to_owned()))?;
            aggregate_bytes = aggregate_bytes
                .checked_add(row_bytes)
                .filter(|&v| v <= MAX_IMPORT_BYTES)
                .ok_or_else(|| {
                    DbError::InvalidState(format!(
                        "statement import candidate aggregate bytes exceed {MAX_IMPORT_BYTES}-byte limit"
                    ))
                })?;
            let row_sha256 = compute_row_sha256(ctx, ext_ref, row.kind, row.amount, occurred);
            if !seen_row_hashes.insert(row_sha256) {
                return Err(DbError::InvalidState(
                    "duplicate candidate row content within candidate_rows".to_owned(),
                ));
            }

            hash_len_prefixed(&mut manifest_hasher, &row.row_number.to_le_bytes());
            hash_len_prefixed(&mut manifest_hasher, &row_sha256);
            verified_rows.push((
                row.row_number,
                ext_ref.to_owned(),
                row.kind,
                row.amount,
                occurred.to_owned(),
                row_sha256,
            ));
        }

        let manifest_bytes: [u8; 32] = manifest_hasher.finalize().into();
        let normalized_manifest_hash = encode_hex(&manifest_bytes);

        // Enforce READ COMMITTED fail-closed before acquiring advisory lock.
        let iso: String = sqlx::query_scalar("SELECT current_setting('transaction_isolation')")
            .fetch_one(&mut **tx)
            .await?;
        if iso != "read committed" {
            return Err(DbError::InvalidState(format!(
                "statement import persistence requires READ COMMITTED isolation (got '{iso}')"
            )));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended($1::text || ':statement_import', 0))",
        )
        .bind(tenant_uuid)
        .execute(&mut **tx)
        .await?;

        if let Some(existing) = sqlx::query(
            "SELECT id, idempotency_key, request_hash, format,
                    total_rows, accepted_count, duplicate_count, quarantined_count
             FROM app.statement_import_batches
             WHERE tenant_id = $1 AND mode = 'test' AND idempotency_key = $2",
        )
        .bind(tenant_uuid)
        .bind(idempotency_key)
        .fetch_optional(&mut **tx)
        .await?
        {
            let rec = decode_batch_row(&existing);
            if rec.normalized_manifest_hash != normalized_manifest_hash {
                return Err(DbError::IdempotencyConflict);
            }
            return Ok(RecordImportBatchResult::Replayed(rec));
        }

        // Partition candidate rows against previously committed row_sha256 hashes in DB.
        let mut seen_db_hashes: BTreeSet<[u8; 32]> = BTreeSet::new();
        if !verified_rows.is_empty() {
            let hashes: Vec<Vec<u8>> = verified_rows.iter().map(|r| r.5.to_vec()).collect();
            let existing_hashes: Vec<Vec<u8>> = sqlx::query_scalar(
                "SELECT row_sha256 FROM app.statement_import_rows
                 WHERE tenant_id = $1 AND mode = 'test' AND row_sha256 = ANY($2)",
            )
            .bind(tenant_uuid)
            .bind(&hashes)
            .fetch_all(&mut **tx)
            .await?;
            for h in existing_hashes {
                if let Ok(arr) = <[u8; 32]>::try_from(h.as_slice()) {
                    seen_db_hashes.insert(arr);
                }
            }
        }

        let mut new_rows = Vec::new();
        let mut db_dup_count: i32 = 0;
        for row in &verified_rows {
            if seen_db_hashes.contains(&row.5) {
                db_dup_count = db_dup_count
                    .checked_add(1)
                    .ok_or_else(|| DbError::InvalidState("duplicate count overflow".to_owned()))?;
            } else {
                new_rows.push(row);
            }
        }

        let accepted_count = i32::try_from(new_rows.len())
            .map_err(|_| DbError::InvalidState("accepted_count exceeds i32".to_owned()))?;
        let final_duplicate_count = in_batch_duplicates
            .checked_add(db_dup_count)
            .ok_or_else(|| DbError::InvalidState("duplicate_count overflow".to_owned()))?;

        let batch_row = sqlx::query(
            "INSERT INTO app.statement_import_batches
                (tenant_id, mode, idempotency_key, request_hash, format,
                 total_rows, accepted_count, duplicate_count, quarantined_count)
             VALUES ($1, 'test', $2, $3, $4, $5, $6, $7, $8)
             RETURNING id, idempotency_key, request_hash, format,
                       total_rows, accepted_count, duplicate_count, quarantined_count",
        )
        .bind(tenant_uuid)
        .bind(idempotency_key)
        .bind(&normalized_manifest_hash)
        .bind(format_str)
        .bind(total_rows)
        .bind(accepted_count)
        .bind(final_duplicate_count)
        .bind(quarantined_count)
        .fetch_one(&mut **tx)
        .await?;

        let batch = decode_batch_row(&batch_row);

        for (row_number, ext_ref, kind, amount, occurred, row_sha256) in new_rows {
            sqlx::query(
                "INSERT INTO app.statement_import_rows
                    (tenant_id, mode, batch_id, row_number, external_ref, kind,
                     amount_minor, currency, occurred_at_rfc3339, row_sha256)
                 VALUES ($1, 'test', $2, $3, $4, $5, $6, $7::app.currency_code, $8, $9)",
            )
            .bind(tenant_uuid)
            .bind(batch.id)
            .bind(row_number)
            .bind(ext_ref)
            .bind(kind.as_str())
            .bind(amount.amount_minor())
            .bind(amount.currency().to_string())
            .bind(occurred)
            .bind(row_sha256.as_slice())
            .execute(&mut **tx)
            .await?;
        }

        Ok(RecordImportBatchResult::Recorded(batch))
    }
}

fn decode_batch_row(row: &sqlx::postgres::PgRow) -> StatementImportBatchRecord {
    StatementImportBatchRecord {
        id: row.get("id"),
        idempotency_key: row.get("idempotency_key"),
        normalized_manifest_hash: row.get("request_hash"),
        format: row.get("format"),
        total_rows: row.get("total_rows"),
        accepted_count: row.get("accepted_count"),
        duplicate_count: row.get("duplicate_count"),
        quarantined_count: row.get("quarantined_count"),
    }
}

fn encode_hex(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 15)]));
    }
    out
}
