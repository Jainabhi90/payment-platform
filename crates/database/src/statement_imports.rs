//! SQLx repository for durable `Test`-mode statement-import batch & row deduplication
//! (`IMP-01` – `IMP-06`).

use std::collections::BTreeSet;

use domain::{EnvironmentMode, Money, TenantContext};
use sqlx::types::Uuid;
use sqlx::{Postgres, Row, Transaction};

use crate::DbError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportBatchFormat {
    Csv,
    JsonLines,
}

impl ImportBatchFormat {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "CSV",
            Self::JsonLines => "JSONL",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistStatementRowInput {
    pub row_number: i32,
    pub external_ref: String,
    pub kind: String,
    pub amount: Money,
    pub occurred_at_rfc3339: String,
    pub row_sha256: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementImportBatchRecord {
    pub id: Uuid,
    pub idempotency_key: String,
    pub request_hash: String,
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
    /// in the same `(tenant_id, 'test')` scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_import_batch_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        idempotency_key: &str,
        request_hash: &str,
        format: ImportBatchFormat,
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
        if idempotency_key.trim().is_empty() || request_hash.trim().is_empty() {
            return Err(DbError::InvalidState(
                "idempotency_key and request_hash must not be blank".to_owned(),
            ));
        }
        if total_rows < 0 || in_batch_duplicates < 0 || quarantined_count < 0 {
            return Err(DbError::InvalidState(
                "statement import counts must be non-negative".to_owned(),
            ));
        }
        let candidate_len = i32::try_from(candidate_rows.len())
            .map_err(|_| DbError::InvalidState("candidate_rows exceeds i32 range".to_owned()))?;
        if candidate_len + in_batch_duplicates + quarantined_count != total_rows {
            return Err(DbError::InvalidState(
                "statement import row counts do not sum to total_rows".to_owned(),
            ));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());

        // Serialize concurrent statement imports within the same tenant to keep
        // idempotency replay and cross-batch row_sha256 dedup race-free.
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
            if rec.request_hash != request_hash {
                return Err(DbError::IdempotencyConflict);
            }
            return Ok(RecordImportBatchResult::Replayed(rec));
        }

        // Partition candidate_rows against previously committed row_sha256 hashes in DB.
        let mut seen_db_hashes: BTreeSet<[u8; 32]> = BTreeSet::new();
        if !candidate_rows.is_empty() {
            let hashes: Vec<Vec<u8>> = candidate_rows
                .iter()
                .map(|r| r.row_sha256.to_vec())
                .collect();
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

        let mut new_rows: Vec<&PersistStatementRowInput> = Vec::new();
        let mut db_dup_count: i32 = 0;
        for row in candidate_rows {
            if seen_db_hashes.contains(&row.row_sha256) {
                db_dup_count += 1;
            } else {
                new_rows.push(row);
            }
        }

        let accepted_count = i32::try_from(new_rows.len())
            .map_err(|_| DbError::InvalidState("accepted_count exceeds i32".to_owned()))?;
        let final_duplicate_count = in_batch_duplicates + db_dup_count;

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
        .bind(request_hash)
        .bind(format.as_str())
        .bind(total_rows)
        .bind(accepted_count)
        .bind(final_duplicate_count)
        .bind(quarantined_count)
        .fetch_one(&mut **tx)
        .await?;

        let batch = decode_batch_row(&batch_row);

        for row in new_rows {
            sqlx::query(
                "INSERT INTO app.statement_import_rows
                    (tenant_id, mode, batch_id, row_number, external_ref, kind,
                     amount_minor, currency, occurred_at_rfc3339, row_sha256)
                 VALUES ($1, 'test', $2, $3, $4, $5, $6, $7::app.currency_code, $8, $9)",
            )
            .bind(tenant_uuid)
            .bind(batch.id)
            .bind(row.row_number)
            .bind(&row.external_ref)
            .bind(&row.kind)
            .bind(row.amount.amount_minor())
            .bind(row.amount.currency().to_string())
            .bind(&row.occurred_at_rfc3339)
            .bind(row.row_sha256.as_slice())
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
        request_hash: row.get("request_hash"),
        format: row.get("format"),
        total_rows: row.get("total_rows"),
        accepted_count: row.get("accepted_count"),
        duplicate_count: row.get("duplicate_count"),
        quarantined_count: row.get("quarantined_count"),
    }
}
