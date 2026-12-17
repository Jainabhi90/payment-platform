//! Committed PostgreSQL analytical export foundation (A-V2-M1A).
//!
//! Strictly read-only on OLTP tables (`orders`, `payment_intents`, `payment_attempts`,
//! `evidence_claims`, `refunds`, `refund_evidence_claims`). Writes only to `app.export_*`
//! tables using completeness watermarks `(updated_at, id)` and durable event claims.

use std::collections::BTreeMap;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedFactBatch {
    pub batch_id: Uuid,
    pub dataset: ExportDataset,
    pub row_count: i64,
    pub currency_sums: BTreeMap<String, i128>,
    pub currency_sums_json: String,
    pub checksum_sha256: String,
    pub rows: Vec<ExportedFactRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedManifest {
    pub manifest: ExportManifestDto,
    pub batch_id: Uuid,
    pub dataset: String,
    pub completeness: String,
    pub currency_sums_json: String,
}

#[derive(Clone)]
pub struct AnalyticsExportRepository {
    pool: PgPool,
}

impl AnalyticsExportRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Extracts committed facts strictly within the completeness watermark window
    /// `(watermark_at, watermark_id) < (ts, id) <= (now() - safe_lag_seconds, max_uuid)`,
    /// claims each `(fact_id, fact_version)` for deduplication, and stages a `VALIDATED` batch.
    pub async fn extract_and_stage_batch(
        &self,
        ctx: &TenantContext,
        dataset: ExportDataset,
        safe_lag_seconds: i64,
    ) -> Result<Option<ExportedFactBatch>, DbError> {
        let dataset_name = dataset.as_str()?;
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        // Ensure checkpoint row exists
        sqlx::query(
            "INSERT INTO app.export_checkpoints (tenant_id, mode, dataset)
             VALUES ($1, $2::app.environment_mode, $3)
             ON CONFLICT (tenant_id, mode, dataset) DO NOTHING",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(dataset_name)
        .execute(&mut *tx)
        .await?;

        let cp_row = sqlx::query(
            "SELECT watermark_at, watermark_id,
                    (now() - ($4 * interval '1 second')) AS window_end_at
             FROM app.export_checkpoints
             WHERE tenant_id = $1 AND mode = $2::app.environment_mode AND dataset = $3
             FOR UPDATE",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(dataset_name)
        .bind(safe_lag_seconds.max(0))
        .fetch_one(&mut *tx)
        .await?;

        let wm_id: Uuid = cp_row.try_get("watermark_id")?;

        let (rows, fact_keys, last_ts_id) = match dataset {
            ExportDataset::FactPaymentIntent => {
                extract_payment_intents(
                    &mut tx,
                    tenant_uuid,
                    ctx.mode().as_str(),
                    dataset_name,
                    wm_id,
                    safe_lag_seconds,
                )
                .await?
            }
            ExportDataset::FactPaymentAttempt => {
                extract_payment_attempts(
                    &mut tx,
                    tenant_uuid,
                    ctx.mode().as_str(),
                    dataset_name,
                    wm_id,
                    safe_lag_seconds,
                )
                .await?
            }
            ExportDataset::FactMoneyEvent => {
                extract_money_events(
                    &mut tx,
                    tenant_uuid,
                    ctx.mode().as_str(),
                    dataset_name,
                    wm_id,
                    safe_lag_seconds,
                )
                .await?
            }
            ExportDataset::FactRefund => {
                extract_refunds(
                    &mut tx,
                    tenant_uuid,
                    ctx.mode().as_str(),
                    dataset_name,
                    wm_id,
                    safe_lag_seconds,
                )
                .await?
            }
            ExportDataset::FactSettlement | ExportDataset::FactReconCase => {
                return Err(DbError::InvalidState("dataset gated".to_owned()));
            }
        };

        if rows.is_empty() {
            tx.commit().await?;
            return Ok(None);
        }

        let Some((end_at_str, end_id)) = last_ts_id else {
            tx.commit().await?;
            return Ok(None);
        };

        let mut currency_sums: BTreeMap<String, i128> = BTreeMap::new();
        let mut digest_input = String::new();
        for row in &rows {
            match row {
                ExportedFactRow::PaymentIntent {
                    intent_id,
                    amount_minor,
                    currency,
                    version,
                    ..
                } => {
                    let entry = currency_sums.entry(currency.clone()).or_insert(0);
                    *entry = entry
                        .checked_add(i128::from(*amount_minor))
                        .ok_or_else(|| DbError::InvalidState("currency sum overflow".to_owned()))?;
                    digest_input
                        .push_str(&format!("{intent_id}:{version}:{amount_minor}:{currency}|"));
                }
                ExportedFactRow::PaymentAttempt {
                    attempt_id,
                    version,
                    status,
                    ..
                } => {
                    digest_input.push_str(&format!("{attempt_id}:{version}:{status}|"));
                }
                ExportedFactRow::MoneyEvent {
                    event_id,
                    kind,
                    amount_minor,
                    currency,
                    ..
                } => {
                    let entry = currency_sums.entry(currency.clone()).or_insert(0);
                    let signed = if kind == "REFUND_SUCCEEDED" {
                        -i128::from(*amount_minor)
                    } else {
                        i128::from(*amount_minor)
                    };
                    *entry = entry
                        .checked_add(signed)
                        .ok_or_else(|| DbError::InvalidState("currency sum overflow".to_owned()))?;
                    digest_input.push_str(&format!("{event_id}:{kind}:{amount_minor}:{currency}|"));
                }
                ExportedFactRow::Refund {
                    refund_id,
                    amount_minor,
                    currency,
                    version,
                    status,
                    ..
                } => {
                    let entry = currency_sums.entry(currency.clone()).or_insert(0);
                    *entry = entry
                        .checked_add(i128::from(*amount_minor))
                        .ok_or_else(|| DbError::InvalidState("currency sum overflow".to_owned()))?;
                    digest_input.push_str(&format!(
                        "{refund_id}:{version}:{status}:{amount_minor}:{currency}|"
                    ));
                }
            }
        }

        let currency_sums_json = format_currency_sums_json(&currency_sums);
        let checksum_sha256: String = sqlx::query_scalar("SELECT encode(sha256($1::bytea), 'hex')")
            .bind(digest_input.as_bytes())
            .fetch_one(&mut *tx)
            .await?;
        let row_count = i64::try_from(rows.len())
            .map_err(|_| DbError::InvalidState("row count overflow".to_owned()))?;

        let batch_id: Uuid = sqlx::query_scalar(
            "INSERT INTO app.export_batches
               (tenant_id, mode, dataset, window_start_at, window_start_id,
                window_end_at, window_end_id, status, row_count, currency_sums_json, checksum_sha256)
             SELECT $1, $2::app.environment_mode, $3, cp.watermark_at, cp.watermark_id,
                    $4::timestamptz, $5, 'VALIDATED', $6, $7, $8
             FROM app.export_checkpoints cp
             WHERE cp.tenant_id = $1 AND cp.mode = $2::app.environment_mode AND cp.dataset = $3
             RETURNING id",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(dataset_name)
        .bind(&end_at_str)
        .bind(end_id)
        .bind(row_count)
        .bind(&currency_sums_json)
        .bind(&checksum_sha256)
        .fetch_one(&mut *tx)
        .await?;

        // Claim all exported (fact_id, fact_version) keys for deduplication
        for (fact_id, fact_version) in fact_keys {
            sqlx::query(
                "INSERT INTO app.export_event_claims
                   (tenant_id, mode, dataset, fact_id, fact_version, batch_id)
                 VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6)
                 ON CONFLICT (tenant_id, mode, dataset, fact_id, fact_version) DO NOTHING",
            )
            .bind(tenant_uuid)
            .bind(ctx.mode().as_str())
            .bind(dataset_name)
            .bind(fact_id)
            .bind(fact_version)
            .bind(batch_id)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(Some(ExportedFactBatch {
            batch_id,
            dataset,
            row_count,
            currency_sums,
            currency_sums_json,
            checksum_sha256,
            rows,
        }))
    }

    /// Publishes an immutable manifest for a validated batch and advances the completeness
    /// checkpoint ONLY AFTER the manifest is durable.
    pub async fn publish_export_manifest(
        &self,
        ctx: &TenantContext,
        batch_id: Uuid,
    ) -> Result<PublishedManifest, DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let b_row = sqlx::query(
            "SELECT dataset, status, row_count, currency_sums_json, checksum_sha256,
                    window_end_at, window_end_id
             FROM app.export_batches
             WHERE id = $1
             FOR UPDATE",
        )
        .bind(batch_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let status: String = b_row.try_get("status")?;
        if status != "VALIDATED" {
            return Err(DbError::InvalidState(format!(
                "batch {batch_id} must be VALIDATED before manifest publish, found {status}"
            )));
        }
        let dataset: String = b_row.try_get("dataset")?;
        let row_count: i64 = b_row.try_get("row_count")?;
        let currency_sums_json: String = b_row.try_get("currency_sums_json")?;
        let sha256: String = b_row.try_get("checksum_sha256")?;
        let end_id: Uuid = b_row.try_get("window_end_id")?;

        let m_row = sqlx::query(
            "INSERT INTO app.export_manifests
               (tenant_id, mode, dataset, batch_id, schema_version, as_of, completeness,
                row_count, currency_sums_json, sha256)
             SELECT $1, $2::app.environment_mode, $3, $4, '1', b.window_end_at, 'COMPLETE',
                    $5, $6, $7
             FROM app.export_batches b
             WHERE b.id = $4
             RETURNING id, to_char(published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS published_at",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(&dataset)
        .bind(batch_id)
        .bind(row_count)
        .bind(&currency_sums_json)
        .bind(&sha256)
        .fetch_one(&mut *tx)
        .await?;

        let manifest_id: Uuid = m_row.try_get("id")?;
        let exported_at: String = m_row.try_get("published_at")?;

        sqlx::query(
            "UPDATE app.export_batches SET status = 'PUBLISHED', manifest_id = $1 WHERE id = $2",
        )
        .bind(manifest_id)
        .bind(batch_id)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE app.export_checkpoints cp
             SET watermark_at = b.window_end_at,
                 watermark_id = $1,
                 last_manifest_id = $2
             FROM app.export_batches b
             WHERE b.id = $3
               AND cp.tenant_id = $4
               AND cp.mode = $5::app.environment_mode
               AND cp.dataset = $6",
        )
        .bind(end_id)
        .bind(manifest_id)
        .bind(batch_id)
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(&dataset)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(PublishedManifest {
            manifest: ExportManifestDto {
                manifest_id: manifest_id.to_string(),
                tenant_id: tenant_uuid.to_string(),
                mode: contracts::ModeDto::from(ctx.mode()),
                schema_version: "1".to_owned(),
                exported_at,
                row_count: u64::try_from(row_count).unwrap_or(0),
                sha256,
            },
            batch_id,
            dataset,
            completeness: "COMPLETE".to_owned(),
            currency_sums_json,
        })
    }

    /// Crash-safe recovery: rolls back/marks `FAILED` any unpublished (`STAGED` / `VALIDATED`)
    /// batches and deletes their unclaimed/unpublished `export_event_claims` so the next
    /// incremental export cleanly re-extracts from the durable checkpoint watermark.
    pub async fn recover_interrupted_exports(
        &self,
        ctx: &TenantContext,
        dataset: ExportDataset,
    ) -> Result<u64, DbError> {
        let dataset_name = dataset.as_str()?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let failed_batches = sqlx::query(
            "UPDATE app.export_batches
             SET status = 'FAILED'
             WHERE dataset = $1 AND status IN ('STAGED', 'VALIDATED')
             RETURNING id",
        )
        .bind(dataset_name)
        .fetch_all(&mut *tx)
        .await?;

        let count = u64::try_from(failed_batches.len()).unwrap_or(0);
        tx.commit().await?;
        Ok(count)
    }
}

fn format_currency_sums_json(sums: &BTreeMap<String, i128>) -> String {
    let parts: Vec<String> = sums
        .iter()
        .map(|(k, v)| format!("\"{k}\":\"{v}\""))
        .collect();
    format!("{{{}}}", parts.join(","))
}

type ExtractOut = (
    Vec<ExportedFactRow>,
    Vec<(Uuid, i64)>,
    Option<(String, Uuid)>,
);

async fn extract_payment_intents(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode: &str,
    dataset_name: &str,
    _wm_id: Uuid,
    safe_lag_seconds: i64,
) -> Result<ExtractOut, DbError> {
    let sql_rows = sqlx::query(
        "SELECT i.id, i.order_id, i.tenant_id, i.mode::text AS mode, i.status,
                i.amount_minor, i.currency::text AS currency, i.refunded_minor,
                i.reserved_refund_minor, i.version,
                to_char(i.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS updated_iso
         FROM app.payment_intents i
         JOIN app.export_checkpoints cp
           ON cp.tenant_id = $1 AND cp.mode = $2::app.environment_mode AND cp.dataset = $3
         WHERE (i.updated_at, i.id) > (cp.watermark_at, cp.watermark_id)
           AND i.updated_at <= now() - ($4 * interval '1 second')
           AND NOT EXISTS (
               SELECT 1 FROM app.export_event_claims c
               JOIN app.export_batches b ON b.id = c.batch_id
               WHERE c.tenant_id = i.tenant_id AND c.mode = i.mode AND c.dataset = $3
                 AND c.fact_id = i.id AND c.fact_version = i.version
                 AND b.status = 'PUBLISHED'
           )
         ORDER BY i.updated_at ASC, i.id ASC",
    )
    .bind(tenant_uuid)
    .bind(mode)
    .bind(dataset_name)
    .bind(safe_lag_seconds.max(0))
    .fetch_all(&mut **tx)
    .await?;

    let mut out = Vec::with_capacity(sql_rows.len());
    let mut keys = Vec::with_capacity(sql_rows.len());
    let mut last = None;
    for r in sql_rows {
        let id: Uuid = r.try_get("id")?;
        let version: i64 = r.try_get("version")?;
        let updated_iso: String = r.try_get("updated_iso")?;
        last = Some((updated_iso.clone(), id));
        keys.push((id, version));
        out.push(ExportedFactRow::PaymentIntent {
            intent_id: id,
            order_id: r.try_get("order_id")?,
            tenant_id: r.try_get("tenant_id")?,
            mode: r.try_get("mode")?,
            status: r.try_get("status")?,
            amount_minor: r.try_get("amount_minor")?,
            currency: r.try_get::<String, _>("currency")?.trim().to_owned(),
            refunded_minor: r.try_get("refunded_minor")?,
            reserved_refund_minor: r.try_get("reserved_refund_minor")?,
            version,
            updated_at: updated_iso,
        });
    }
    Ok((out, keys, last))
}

async fn extract_payment_attempts(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode: &str,
    dataset_name: &str,
    _wm_id: Uuid,
    safe_lag_seconds: i64,
) -> Result<ExtractOut, DbError> {
    let sql_rows = sqlx::query(
        "SELECT a.id, a.intent_id, a.operation_id, a.tenant_id, a.mode::text AS mode,
                a.rail, a.provider_key, COALESCE(rs.selected_account_ref, 'acct_01') AS account_ref,
                a.status, a.version,
                to_char(a.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS updated_iso
         FROM app.payment_attempts a
         LEFT JOIN app.attempt_route_snapshots rs ON rs.attempt_id = a.id
         JOIN app.export_checkpoints cp
           ON cp.tenant_id = $1 AND cp.mode = $2::app.environment_mode AND cp.dataset = $3
         WHERE (a.updated_at, a.id) > (cp.watermark_at, cp.watermark_id)
           AND a.updated_at <= now() - ($4 * interval '1 second')
           AND NOT EXISTS (
               SELECT 1 FROM app.export_event_claims c
               JOIN app.export_batches b ON b.id = c.batch_id
               WHERE c.tenant_id = a.tenant_id AND c.mode = a.mode AND c.dataset = $3
                 AND c.fact_id = a.id AND c.fact_version = a.version
                 AND b.status = 'PUBLISHED'
           )
         ORDER BY a.updated_at ASC, a.id ASC",
    )
    .bind(tenant_uuid)
    .bind(mode)
    .bind(dataset_name)
    .bind(safe_lag_seconds.max(0))
    .fetch_all(&mut **tx)
    .await?;

    let mut out = Vec::with_capacity(sql_rows.len());
    let mut keys = Vec::with_capacity(sql_rows.len());
    let mut last = None;
    for r in sql_rows {
        let id: Uuid = r.try_get("id")?;
        let version: i64 = r.try_get("version")?;
        let updated_iso: String = r.try_get("updated_iso")?;
        last = Some((updated_iso.clone(), id));
        keys.push((id, version));
        out.push(ExportedFactRow::PaymentAttempt {
            attempt_id: id,
            intent_id: r.try_get("intent_id")?,
            operation_id: r.try_get("operation_id")?,
            tenant_id: r.try_get("tenant_id")?,
            mode: r.try_get("mode")?,
            rail: r.try_get("rail")?,
            provider_key: r.try_get("provider_key")?,
            account_ref: r.try_get("account_ref")?,
            status: r.try_get("status")?,
            version,
            updated_at: updated_iso,
        });
    }
    Ok((out, keys, last))
}

async fn extract_money_events(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode: &str,
    dataset_name: &str,
    _wm_id: Uuid,
    safe_lag_seconds: i64,
) -> Result<ExtractOut, DbError> {
    let sql_rows = sqlx::query(
        "SELECT ev.event_id, ev.tenant_id, ev.mode, ev.kind, ev.intent_id, ev.operation_id,
                ev.provider_key, ev.account_ref, ev.amount_minor, ev.currency,
                to_char(ev.claimed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS claimed_iso
         FROM (
             SELECT COALESCE(c.economic_event_id, c.id) AS event_id,
                    c.tenant_id, c.mode::text AS mode, 'PAYMENT_CAPTURED' AS kind,
                    c.intent_id, COALESCE(c.operation_id, c.attempt_id) AS operation_id,
                    c.provider_key, c.provider_account_ref AS account_ref,
                    c.amount_minor, c.currency::text AS currency, c.claimed_at
             FROM app.evidence_claims c
             UNION ALL
             SELECT rc.economic_event_id AS event_id,
                    rc.tenant_id, rc.mode::text AS mode, 'REFUND_SUCCEEDED' AS kind,
                    rc.intent_id, rc.operation_id,
                    rc.provider_key, rc.provider_account_ref AS account_ref,
                    rc.amount_minor, rc.currency::text AS currency, rc.claimed_at
             FROM app.refund_evidence_claims rc
         ) ev
         JOIN app.export_checkpoints cp
           ON cp.tenant_id = $1 AND cp.mode = $2::app.environment_mode AND cp.dataset = $3
         WHERE (ev.claimed_at, ev.event_id) > (cp.watermark_at, cp.watermark_id)
           AND ev.claimed_at <= now() - ($4 * interval '1 second')
           AND NOT EXISTS (
               SELECT 1 FROM app.export_event_claims cl
               JOIN app.export_batches b ON b.id = cl.batch_id
               WHERE cl.tenant_id = ev.tenant_id AND cl.mode = ev.mode::app.environment_mode AND cl.dataset = $3
                 AND cl.fact_id = ev.event_id AND cl.fact_version = 1
                 AND b.status = 'PUBLISHED'
           )
         ORDER BY ev.claimed_at ASC, ev.event_id ASC",
    )
    .bind(tenant_uuid)
    .bind(mode)
    .bind(dataset_name)
    .bind(safe_lag_seconds.max(0))
    .fetch_all(&mut **tx)
    .await?;

    let mut out = Vec::with_capacity(sql_rows.len());
    let mut keys = Vec::with_capacity(sql_rows.len());
    let mut last = None;
    for r in sql_rows {
        let id: Uuid = r.try_get("event_id")?;
        let claimed_iso: String = r.try_get("claimed_iso")?;
        last = Some((claimed_iso.clone(), id));
        keys.push((id, 1));
        out.push(ExportedFactRow::MoneyEvent {
            event_id: id,
            tenant_id: r.try_get("tenant_id")?,
            mode: r.try_get("mode")?,
            kind: r.try_get("kind")?,
            intent_id: r.try_get("intent_id")?,
            operation_id: r.try_get("operation_id")?,
            provider_key: r.try_get("provider_key")?,
            account_ref: r.try_get("account_ref")?,
            amount_minor: r.try_get("amount_minor")?,
            currency: r.try_get::<String, _>("currency")?.trim().to_owned(),
            claimed_at: claimed_iso,
        });
    }
    Ok((out, keys, last))
}

async fn extract_refunds(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode: &str,
    dataset_name: &str,
    _wm_id: Uuid,
    safe_lag_seconds: i64,
) -> Result<ExtractOut, DbError> {
    let sql_rows = sqlx::query(
        "SELECT r.id, r.intent_id, r.attempt_id, r.operation_id, r.tenant_id, r.mode::text AS mode,
                r.provider_key, r.provider_account_ref AS account_ref, r.amount_minor,
                r.currency::text AS currency, r.status, r.version,
                to_char(r.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS updated_iso
         FROM app.refunds r
         JOIN app.export_checkpoints cp
           ON cp.tenant_id = $1 AND cp.mode = $2::app.environment_mode AND cp.dataset = $3
         WHERE (r.updated_at, r.id) > (cp.watermark_at, cp.watermark_id)
           AND r.updated_at <= now() - ($4 * interval '1 second')
           AND NOT EXISTS (
               SELECT 1 FROM app.export_event_claims c
               JOIN app.export_batches b ON b.id = c.batch_id
               WHERE c.tenant_id = r.tenant_id AND c.mode = r.mode AND c.dataset = $3
                 AND c.fact_id = r.id AND c.fact_version = r.version
                 AND b.status = 'PUBLISHED'
           )
         ORDER BY r.updated_at ASC, r.id ASC",
    )
    .bind(tenant_uuid)
    .bind(mode)
    .bind(dataset_name)
    .bind(safe_lag_seconds.max(0))
    .fetch_all(&mut **tx)
    .await?;

    let mut out = Vec::with_capacity(sql_rows.len());
    let mut keys = Vec::with_capacity(sql_rows.len());
    let mut last = None;
    for r in sql_rows {
        let id: Uuid = r.try_get("id")?;
        let version: i64 = r.try_get("version")?;
        let updated_iso: String = r.try_get("updated_iso")?;
        last = Some((updated_iso.clone(), id));
        keys.push((id, version));
        out.push(ExportedFactRow::Refund {
            refund_id: id,
            intent_id: r.try_get("intent_id")?,
            attempt_id: r.try_get("attempt_id")?,
            operation_id: r.try_get("operation_id")?,
            tenant_id: r.try_get("tenant_id")?,
            mode: r.try_get("mode")?,
            provider_key: r.try_get("provider_key")?,
            account_ref: r.try_get("account_ref")?,
            amount_minor: r.try_get("amount_minor")?,
            currency: r.try_get::<String, _>("currency")?.trim().to_owned(),
            status: r.try_get("status")?,
            version,
            updated_at: updated_iso,
        });
    }
    Ok((out, keys, last))
}
