//! V1 refund persistence, atomic refundable balance reservations, multi-sandbox-provider
//! configuration, and fenced refund job execution (A-V1-M1A).

use contracts::{
    EventType, RefundEventData, RefundResponse, serialize_refund_event_json, serialize_refund_json,
};
use domain::{
    Currency, EconomicEventId, EconomicEventIdentity, EconomicEventKind, JournalEntryInput, Money,
    NormalizedEvidence, NormalizedOutcome, RefundStatus, TenantContext,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Row, Transaction};

use crate::{
    DbError, IdempotentResult, OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort,
    begin_scoped_tx, complete_idempotency, encode_hex_32, parse_uuid, record_transition,
    reserve_or_get_idempotency,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxProviderConfig {
    pub provider_key: String,
    pub account_ref: String,
    pub enabled: bool,
    pub priority: i32,
    pub health: String,
    pub fee_minor: i64,
    pub supports_refunds: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedRefundJob {
    pub id: Uuid,
    pub refund_id: Uuid,
    pub intent_id: Uuid,
    pub attempt_id: Uuid,
    pub operation_id: Uuid,
    pub provider_key: String,
    pub provider_account_ref: String,
    pub provider_payment_ref: String,
    pub amount_minor: i64,
    pub job_kind: String,
    pub attempt_count: i32,
    pub max_attempts: i32,
    pub lease_token: i64,
    pub lease_owner: String,
    pub send_started: bool,
}

fn refund_status_str(s: RefundStatus) -> &'static str {
    match s {
        RefundStatus::Requested => "REQUESTED",
        RefundStatus::Submitting => "SUBMITTING",
        RefundStatus::Pending => "PENDING",
        RefundStatus::Unknown => "UNKNOWN",
        RefundStatus::Succeeded => "SUCCEEDED",
        RefundStatus::Failed => "FAILED",
        RefundStatus::Rejected => "REJECTED",
    }
}

impl PaymentRepository {
    /// Registers or updates a sandbox provider configuration for `(tenant_id, mode)`.
    pub async fn upsert_sandbox_provider(
        &self,
        ctx: &TenantContext,
        cfg: &SandboxProviderConfig,
    ) -> Result<(), DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        sqlx::query(
            "INSERT INTO app.sandbox_providers
               (tenant_id, mode, provider_key, account_ref, enabled, priority, health, fee_minor, supports_refunds)
             VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (tenant_id, mode, provider_key, account_ref)
             DO UPDATE SET
               enabled = EXCLUDED.enabled,
               priority = EXCLUDED.priority,
               health = EXCLUDED.health,
               fee_minor = EXCLUDED.fee_minor,
               supports_refunds = EXCLUDED.supports_refunds",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(&cfg.provider_key)
        .bind(&cfg.account_ref)
        .bind(cfg.enabled)
        .bind(cfg.priority)
        .bind(&cfg.health)
        .bind(cfg.fee_minor)
        .bind(cfg.supports_refunds)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Lists configured sandbox providers for `(tenant_id, mode)` in deterministic ranking order.
    pub async fn list_sandbox_providers(
        &self,
        ctx: &TenantContext,
    ) -> Result<Vec<SandboxProviderConfig>, DbError> {
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let rows = sqlx::query(
            "SELECT provider_key, account_ref, enabled, priority, health, fee_minor, supports_refunds
             FROM app.sandbox_providers
             ORDER BY (CASE WHEN health = 'HEALTHY' THEN 0 ELSE 1 END),
                      priority ASC, fee_minor ASC, provider_key ASC, account_ref ASC",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;

        Ok(rows
            .into_iter()
            .map(|r| SandboxProviderConfig {
                provider_key: r.get("provider_key"),
                account_ref: r.get("account_ref"),
                enabled: r.get("enabled"),
                priority: r.get("priority"),
                health: r.get("health"),
                fee_minor: r.get("fee_minor"),
                supports_refunds: r.get("supports_refunds"),
            })
            .collect())
    }

    /// Stable economic identity lookup for a refund credit by `(provider_key, account_ref, mode, provider_refund_id)`.
    pub async fn lookup_refund_credit_claim(
        &self,
        ctx: &TenantContext,
        provider_key: &str,
        account_ref: &str,
        provider_refund_id: &str,
    ) -> Result<Option<(Uuid, EconomicEventIdentity)>, DbError> {
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let row = sqlx::query(
            "SELECT refund_id, economic_event_id, template_version
             FROM app.refund_evidence_claims
             WHERE provider_key = $1
               AND provider_account_ref = $2
               AND mode = $3::app.environment_mode
               AND provider_refund_id = $4",
        )
        .bind(provider_key)
        .bind(account_ref)
        .bind(ctx.mode().as_str())
        .bind(provider_refund_id)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;

        Ok(row.map(|r| {
            let refund_id: Uuid = r.get("refund_id");
            let event_uuid: Uuid = r.get("economic_event_id");
            let template_version: i32 = r.get("template_version");
            (
                refund_id,
                EconomicEventIdentity {
                    event_id: EconomicEventId::from_bytes(*event_uuid.as_bytes()),
                    tenant_id: ctx.tenant_id(),
                    mode: ctx.mode(),
                    kind: EconomicEventKind::RefundSucceeded,
                    template_version: u32::try_from(template_version).unwrap_or(1),
                },
            )
        }))
    }

    /// Creates an idempotent V1 refund, atomically reserving refundable balance on `payment_intents`
    /// and enforcing `max_concurrent_refunds`.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_refund(
        &self,
        ctx: &TenantContext,
        intent_id_str: &str,
        idempotency_key: &str,
        request_hash: &str,
        amount: Money,
        reason: &str,
        max_concurrent_refunds: i64,
    ) -> Result<IdempotentResult, DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let intent_uuid = parse_uuid(intent_id_str)?;
        let route = format!("POST:/v1/payments/{intent_uuid}/refunds");
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        if let Some(existing_json) = reserve_or_get_idempotency(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            &route,
            idempotency_key,
            request_hash,
        )
        .await?
        {
            tx.commit().await?;
            return Ok(IdempotentResult {
                replayed: true,
                raw_json: existing_json,
            });
        }

        // Lock intent FOR UPDATE and verify PAID + refundable balance
        let intent_row = sqlx::query(
            "SELECT status, amount_minor, currency::text AS currency, refunded_minor, reserved_refund_minor
             FROM app.payment_intents
             WHERE id = $1
             FOR UPDATE",
        )
        .bind(intent_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let intent_status: String = intent_row.try_get("status")?;
        if intent_status != "PAID" {
            return Err(DbError::InvalidState(
                "only PAID payment intents can be refunded".to_owned(),
            ));
        }

        let intent_amount: i64 = intent_row.try_get("amount_minor")?;
        let refunded_minor: i64 = intent_row.try_get("refunded_minor")?;
        let reserved_minor: i64 = intent_row.try_get("reserved_refund_minor")?;
        let currency_str: String = intent_row.try_get("currency")?;
        if currency_str.trim() != amount.currency().code() {
            return Err(DbError::InvalidState(
                "refund currency must match payment intent currency".to_owned(),
            ));
        }

        let total_committed = refunded_minor
            .checked_add(reserved_minor)
            .and_then(|v| v.checked_add(amount.amount_minor()))
            .ok_or_else(|| DbError::InvalidState("refund balance overflow".to_owned()))?;
        if total_committed > intent_amount {
            return Err(DbError::InvalidState(
                "insufficient refundable balance".to_owned(),
            ));
        }

        // Enforce concurrent refund limit under the locked intent
        let active_refunds: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM app.refunds
             WHERE intent_id = $1
               AND status IN ('REQUESTED', 'SUBMITTING', 'PENDING', 'UNKNOWN')",
        )
        .bind(intent_uuid)
        .fetch_one(&mut *tx)
        .await?;
        if active_refunds >= max_concurrent_refunds {
            return Err(DbError::OperationInProgress);
        }

        // Locate the SUCCEEDED attempt + frozen route account_ref
        let att_row = sqlx::query(
            "SELECT a.id, a.provider_key, COALESCE(rs.selected_account_ref, 'acct_01') AS account_ref,
                    COALESCE((
                        SELECT c.provider_tx_id FROM app.evidence_claims c
                        WHERE c.attempt_id = a.id
                        ORDER BY c.claimed_at ASC LIMIT 1
                    ), '') AS provider_payment_ref
             FROM app.payment_attempts a
             LEFT JOIN app.attempt_route_snapshots rs ON rs.attempt_id = a.id
             WHERE a.intent_id = $1 AND a.status = 'SUCCEEDED'
             LIMIT 1",
        )
        .bind(intent_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| DbError::InvalidState("no SUCCEEDED payment attempt found".to_owned()))?;

        let attempt_uuid: Uuid = att_row.try_get("id")?;
        let provider_key: String = att_row.try_get("provider_key")?;
        let account_ref: String = att_row.try_get("account_ref")?;
        let provider_payment_ref: String = att_row.try_get("provider_payment_ref")?;

        // Reserve refundable balance atomically
        sqlx::query(
            "UPDATE app.payment_intents
             SET reserved_refund_minor = reserved_refund_minor + $1
             WHERE id = $2",
        )
        .bind(amount.amount_minor())
        .bind(intent_uuid)
        .execute(&mut *tx)
        .await?;

        let refund_row = sqlx::query(
            "INSERT INTO app.refunds
               (tenant_id, mode, intent_id, attempt_id, operation_id, provider_key,
                provider_account_ref, provider_payment_ref, amount_minor, currency, reason, status)
             VALUES ($1, $2::app.environment_mode, $3, $4, gen_random_uuid(), $5, $6, $7, $8, 'INR', $9, 'REQUESTED')
             RETURNING id, operation_id, to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(intent_uuid)
        .bind(attempt_uuid)
        .bind(&provider_key)
        .bind(&account_ref)
        .bind(&provider_payment_ref)
        .bind(amount.amount_minor())
        .bind(reason)
        .fetch_one(&mut *tx)
        .await?;

        let refund_id: Uuid = refund_row.try_get("id")?;
        let operation_id: Uuid = refund_row.try_get("operation_id")?;
        let created_at: String = refund_row.try_get("created_at")?;

        sqlx::query(
            "INSERT INTO app.refund_jobs (tenant_id, mode, refund_id, operation_id, job_kind, status, max_attempts)
             VALUES ($1, $2::app.environment_mode, $3, $4, 'SUBMIT', 'QUEUED', 5)",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(refund_id)
        .bind(operation_id)
        .execute(&mut *tx)
        .await?;

        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "refund",
            refund_id,
            None,
            "REQUESTED",
            1,
            "refund_requested_and_balance_reserved",
        )
        .await?;

        let resp = RefundResponse {
            id: refund_id.to_string(),
            intent_id: intent_uuid.to_string(),
            attempt_id: attempt_uuid.to_string(),
            operation_id: operation_id.to_string(),
            tenant_id: tenant_uuid.to_string(),
            mode: ctx.mode().as_str().to_owned(),
            provider_key,
            amount_minor: amount.to_digit_string(),
            currency: amount.currency().code().to_owned(),
            status: "REQUESTED".to_owned(),
            reason: reason.to_owned(),
            created_at,
        };
        let raw_json = serialize_refund_json(&resp);

        complete_idempotency(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            &route,
            idempotency_key,
            refund_id,
            Some(operation_id),
            201,
            &raw_json,
        )
        .await?;

        tx.commit().await?;
        Ok(IdempotentResult {
            replayed: false,
            raw_json,
        })
    }

    pub async fn get_refund(
        &self,
        ctx: &TenantContext,
        refund_id_str: &str,
    ) -> Result<RefundResponse, DbError> {
        let refund_uuid = parse_uuid(refund_id_str)?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let row = sqlx::query(
            "SELECT id, intent_id, attempt_id, operation_id, tenant_id, mode::text AS mode,
                    provider_key, amount_minor, currency::text AS currency, status, reason,
                    to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at
             FROM app.refunds
             WHERE id = $1",
        )
        .bind(refund_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;
        tx.commit().await?;

        let amount_minor: i64 = row.try_get("amount_minor")?;
        let currency_raw: String = row.try_get("currency")?;
        let currency = currency_raw
            .trim()
            .parse::<Currency>()
            .map_err(|e| DbError::Unexpected(e.to_string()))?;
        let money =
            Money::new(amount_minor, currency).map_err(|e| DbError::Unexpected(e.to_string()))?;

        Ok(RefundResponse {
            id: row.try_get::<Uuid, _>("id")?.to_string(),
            intent_id: row.try_get::<Uuid, _>("intent_id")?.to_string(),
            attempt_id: row.try_get::<Uuid, _>("attempt_id")?.to_string(),
            operation_id: row.try_get::<Uuid, _>("operation_id")?.to_string(),
            tenant_id: row.try_get::<Uuid, _>("tenant_id")?.to_string(),
            mode: row.try_get("mode")?,
            provider_key: row.try_get("provider_key")?,
            amount_minor: money.to_digit_string(),
            currency: money.currency().code().to_owned(),
            status: row.try_get("status")?,
            reason: row.try_get("reason")?,
            created_at: row.try_get("created_at")?,
        })
    }

    pub async fn claim_next_refund_job(
        &self,
        ctx: &TenantContext,
        worker_id: &str,
        lease_seconds: i64,
    ) -> Result<Option<LeasedRefundJob>, DbError> {
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let row = sqlx::query(
            "WITH candidate AS (
                 SELECT id
                 FROM app.refund_jobs
                 WHERE (
                     (status = 'QUEUED' AND next_run_at <= now())
                     OR (status = 'LEASED' AND lease_expires_at <= now())
                 )
                 ORDER BY next_run_at ASC, created_at ASC
                 FOR UPDATE SKIP LOCKED
                 LIMIT 1
             )
             UPDATE app.refund_jobs j
             SET status = 'LEASED',
                 lease_owner = $1,
                 lease_expires_at = now() + ($2 * interval '1 second'),
                 attempt_count = j.attempt_count + 1,
                 lease_token = j.lease_token + 1
             FROM candidate, app.refunds r
             WHERE j.id = candidate.id AND r.id = j.refund_id
             RETURNING j.id, j.refund_id, r.intent_id, r.attempt_id, j.operation_id,
                       r.provider_key, r.provider_account_ref, r.provider_payment_ref,
                       r.amount_minor, j.job_kind, j.attempt_count, j.max_attempts,
                       j.lease_token, j.lease_owner, j.send_started",
        )
        .bind(worker_id)
        .bind(lease_seconds)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;

        Ok(row.map(|r| LeasedRefundJob {
            id: r.get("id"),
            refund_id: r.get("refund_id"),
            intent_id: r.get("intent_id"),
            attempt_id: r.get("attempt_id"),
            operation_id: r.get("operation_id"),
            provider_key: r.get("provider_key"),
            provider_account_ref: r.get("provider_account_ref"),
            provider_payment_ref: r.get("provider_payment_ref"),
            amount_minor: r.get("amount_minor"),
            job_kind: r.get("job_kind"),
            attempt_count: r.get("attempt_count"),
            max_attempts: r.get("max_attempts"),
            lease_token: r.get("lease_token"),
            lease_owner: r.get("lease_owner"),
            send_started: r.get("send_started"),
        }))
    }

    /// Commits durable `send_started = true` and `SUBMITTING` status before calling provider refund API.
    pub async fn mark_refund_send_started(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_token: i64,
        refund_id: Uuid,
    ) -> Result<(), DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let job_res = sqlx::query(
            "UPDATE app.refund_jobs
             SET send_started = true
             WHERE id = $1 AND status = 'LEASED' AND lease_token = $2
               AND lease_expires_at > now() AND send_started = false",
        )
        .bind(job_id)
        .bind(lease_token)
        .execute(&mut *tx)
        .await?;
        if job_res.rows_affected() == 0 {
            return Err(DbError::StaleLease);
        }

        let r_row = sqlx::query("SELECT status, version FROM app.refunds WHERE id = $1 FOR UPDATE")
            .bind(refund_id)
            .fetch_one(&mut *tx)
            .await?;
        let old_s: String = r_row.try_get("status")?;
        let old_v: i64 = r_row.try_get("version")?;
        if old_s != "REQUESTED" {
            return Err(DbError::InvalidState(format!(
                "refund {refund_id} cannot start send from {old_s}"
            )));
        }

        sqlx::query(
            "UPDATE app.refunds SET status = 'SUBMITTING', version = version + 1 WHERE id = $1",
        )
        .bind(refund_id)
        .execute(&mut *tx)
        .await?;
        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "refund",
            refund_id,
            Some(&old_s),
            "SUBMITTING",
            old_v,
            "refund_send_marker_committed",
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn transition_refund_to_unknown_and_enqueue_inquiry(
        &self,
        ctx: &TenantContext,
        refund_id: Uuid,
        submit_job_id: Uuid,
        lease_token: i64,
        inquiry_delay_secs: i64,
        reason: &str,
    ) -> Result<(), DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let job_done = sqlx::query(
            "UPDATE app.refund_jobs
             SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL
             WHERE id = $1 AND refund_id = $2 AND status = 'LEASED'
               AND lease_token = $3 AND lease_expires_at > now()",
        )
        .bind(submit_job_id)
        .bind(refund_id)
        .bind(lease_token)
        .execute(&mut *tx)
        .await?;
        if job_done.rows_affected() == 0 {
            return Err(DbError::StaleLease);
        }

        let r_row = sqlx::query(
            "SELECT operation_id, status, version FROM app.refunds WHERE id = $1 FOR UPDATE",
        )
        .bind(refund_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;
        let op_id: Uuid = r_row.try_get("operation_id")?;
        let old_s: String = r_row.try_get("status")?;
        let old_v: i64 = r_row.try_get("version")?;

        if old_s != "UNKNOWN" {
            sqlx::query(
                "UPDATE app.refunds SET status = 'UNKNOWN', version = version + 1 WHERE id = $1",
            )
            .bind(refund_id)
            .execute(&mut *tx)
            .await?;
            record_transition(
                &mut tx,
                tenant_uuid,
                ctx.mode().as_str(),
                "refund",
                refund_id,
                Some(&old_s),
                "UNKNOWN",
                old_v,
                reason,
            )
            .await?;
        }

        sqlx::query(
            "INSERT INTO app.refund_jobs
               (tenant_id, mode, refund_id, operation_id, job_kind, status, next_run_at, last_error)
             VALUES ($1, $2::app.environment_mode, $3, $4, 'INQUIRE', 'QUEUED', now() + ($5 * interval '1 second'), $6)
             ON CONFLICT DO NOTHING",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(refund_id)
        .bind(op_id)
        .bind(inquiry_delay_secs)
        .bind(reason)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn reschedule_or_dead_letter_refund_job(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_token: i64,
        backoff_seconds: i64,
        error_msg: &str,
    ) -> Result<String, DbError> {
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let row = sqlx::query(
            "SELECT attempt_count, max_attempts
             FROM app.refund_jobs
             WHERE id = $1 AND status = 'LEASED' AND lease_token = $2 AND lease_expires_at > now()
             FOR UPDATE",
        )
        .bind(job_id)
        .bind(lease_token)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::StaleLease)?;

        let attempt_count: i32 = row.try_get("attempt_count")?;
        let max_attempts: i32 = row.try_get("max_attempts")?;
        let next_status = if attempt_count >= max_attempts {
            "DEAD_LETTER"
        } else {
            "QUEUED"
        };

        sqlx::query(
            "UPDATE app.refund_jobs
             SET status = $1,
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 last_error = $2,
                 next_run_at = now() + ($3 * interval '1 second')
             WHERE id = $4 AND lease_token = $5",
        )
        .bind(next_status)
        .bind(error_msg)
        .bind(backoff_seconds)
        .bind(job_id)
        .bind(lease_token)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(next_status.to_owned())
    }

    /// Atomically confirms a verified `SUCCEEDED` refund: fences job lease, claims evidence,
    /// settles `reserved_refund_minor -> refunded_minor`, posts balanced ledger journal,
    /// enqueues `RefundUpdated` outbox event, and completes the job in ONE transaction.
    #[allow(clippy::too_many_arguments)]
    pub async fn confirm_refund_succeeded_tx<L, O, F>(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_token: i64,
        refund_id: Uuid,
        evidence: &NormalizedEvidence,
        build_journal: F,
        ledger: &L,
        outbox: &O,
    ) -> Result<(), DbError>
    where
        L: SqlxLedgerTxPort,
        O: OutboxEnqueuerPort<Transaction<'static, Postgres>>,
        F: FnOnce(EconomicEventIdentity, Money) -> JournalEntryInput,
    {
        if !evidence.is_final || evidence.outcome != NormalizedOutcome::Succeeded {
            return Err(DbError::InvalidEvidence(
                "only final SUCCEEDED evidence can confirm refund".to_owned(),
            ));
        }
        if evidence.namespace.mode != ctx.mode() {
            return Err(DbError::InvalidEvidence(
                "evidence mode does not match tenant context".to_owned(),
            ));
        }

        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mut tx: Transaction<'static, Postgres> = self.pool.begin().await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(ctx.mode().as_str())
            .execute(&mut *tx)
            .await?;

        let job_done = sqlx::query(
            "UPDATE app.refund_jobs
             SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL
             WHERE id = $1 AND refund_id = $2 AND status = 'LEASED'
               AND lease_token = $3 AND lease_expires_at > now()",
        )
        .bind(job_id)
        .bind(refund_id)
        .bind(lease_token)
        .execute(&mut *tx)
        .await?;
        if job_done.rows_affected() == 0 {
            return Err(DbError::StaleLease);
        }

        let r_row = sqlx::query(
            "SELECT intent_id, operation_id, provider_key, provider_account_ref,
                    amount_minor, currency::text AS currency, status, version
             FROM app.refunds WHERE id = $1 FOR UPDATE",
        )
        .bind(refund_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let intent_uuid: Uuid = r_row.try_get("intent_id")?;
        let operation_uuid: Uuid = r_row.try_get("operation_id")?;
        let provider_key: String = r_row.try_get("provider_key")?;
        let account_ref: String = r_row.try_get("provider_account_ref")?;
        let amount_minor: i64 = r_row.try_get("amount_minor")?;
        let currency_str: String = r_row.try_get("currency")?;
        let old_status: String = r_row.try_get("status")?;
        let old_version: i64 = r_row.try_get("version")?;

        if old_status == "SUCCEEDED" {
            return Err(DbError::InvalidState("refund already SUCCEEDED".to_owned()));
        }
        if evidence.namespace.provider != provider_key
            || evidence.namespace.account_ref != account_ref
        {
            return Err(DbError::InvalidEvidence(
                "refund evidence provider/account mismatch".to_owned(),
            ));
        }
        if evidence.amount.amount_minor() != amount_minor
            || evidence.amount.currency().code() != currency_str.trim()
        {
            return Err(DbError::InvalidEvidence(
                "refund evidence amount/currency mismatch".to_owned(),
            ));
        }

        let event_uuid: Uuid = sqlx::query_scalar("SELECT gen_random_uuid()")
            .fetch_one(&mut *tx)
            .await?;
        let claim_res = sqlx::query(
            "INSERT INTO app.refund_evidence_claims
               (tenant_id, mode, provider_key, provider_account_ref, provider_refund_id,
                refund_id, intent_id, operation_id, amount_minor, currency, raw_sha256,
                economic_event_id, template_version)
             VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6, $7, $8, $9, 'INR', $10, $11, 1)
             ON CONFLICT (provider_key, provider_account_ref, mode, provider_refund_id) DO NOTHING",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(&provider_key)
        .bind(&account_ref)
        .bind(&evidence.provider_credit_id)
        .bind(refund_id)
        .bind(intent_uuid)
        .bind(operation_uuid)
        .bind(amount_minor)
        .bind(encode_hex_32(&evidence.raw_sha256))
        .bind(event_uuid)
        .execute(&mut *tx)
        .await?;
        if claim_res.rows_affected() == 0 {
            return Err(DbError::DuplicateEvidenceClaim);
        }

        // Move reserved balance -> settled refunded_minor
        sqlx::query(
            "UPDATE app.payment_intents
             SET reserved_refund_minor = reserved_refund_minor - $1,
                 refunded_minor = refunded_minor + $1
             WHERE id = $2",
        )
        .bind(amount_minor)
        .bind(intent_uuid)
        .execute(&mut *tx)
        .await?;

        let next_version = old_version + 1;
        sqlx::query(
            "UPDATE app.refunds
             SET status = 'SUCCEEDED', provider_refund_ref = $1, version = $2
             WHERE id = $3",
        )
        .bind(&evidence.provider_credit_id)
        .bind(next_version)
        .bind(refund_id)
        .execute(&mut *tx)
        .await?;

        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "refund",
            refund_id,
            Some(&old_status),
            "SUCCEEDED",
            old_version,
            "verified_refund_evidence_claimed",
        )
        .await?;

        let econ_event = EconomicEventIdentity {
            event_id: EconomicEventId::from_bytes(*event_uuid.as_bytes()),
            tenant_id: ctx.tenant_id(),
            mode: ctx.mode(),
            kind: EconomicEventKind::RefundSucceeded,
            template_version: 1,
        };
        let journal = build_journal(econ_event, evidence.amount);
        journal
            .validate()
            .map_err(|e| DbError::InvalidEvidence(e.to_string()))?;
        ledger
            .post_journal_in_tx(&mut tx, journal)
            .await
            .map_err(|e| DbError::Integration(e.to_string()))?;

        let payload = serialize_refund_event_json(&RefundEventData {
            refund_id: refund_id.to_string(),
            intent_id: intent_uuid.to_string(),
            operation_id: operation_uuid.to_string(),
            provider_key: provider_key.clone(),
            amount_minor: evidence.amount.to_digit_string(),
            currency: evidence.amount.currency().code().to_owned(),
            status: "SUCCEEDED".to_owned(),
        });
        outbox
            .enqueue_event(
                &mut tx,
                ctx,
                EventType::RefundUpdated,
                &refund_id.to_string(),
                next_version,
                &payload,
            )
            .await
            .map_err(|e| DbError::Integration(e.to_string()))?;

        tx.commit().await?;
        Ok(())
    }

    /// Atomically releases reserved refundable balance when a refund definitively fails/rejects.
    #[allow(clippy::too_many_arguments)]
    pub async fn confirm_refund_failed_tx<O>(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_token: i64,
        refund_id: Uuid,
        next_status: RefundStatus,
        reason: &str,
        outbox: &O,
    ) -> Result<(), DbError>
    where
        O: OutboxEnqueuerPort<Transaction<'static, Postgres>>,
    {
        if !matches!(next_status, RefundStatus::Failed | RefundStatus::Rejected) {
            return Err(DbError::InvalidState(
                "only FAILED or REJECTED releases refund balance".to_owned(),
            ));
        }

        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mut tx: Transaction<'static, Postgres> = self.pool.begin().await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(ctx.mode().as_str())
            .execute(&mut *tx)
            .await?;

        let job_done = sqlx::query(
            "UPDATE app.refund_jobs
             SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL
             WHERE id = $1 AND refund_id = $2 AND status = 'LEASED'
               AND lease_token = $3 AND lease_expires_at > now()",
        )
        .bind(job_id)
        .bind(refund_id)
        .bind(lease_token)
        .execute(&mut *tx)
        .await?;
        if job_done.rows_affected() == 0 {
            return Err(DbError::StaleLease);
        }

        let r_row = sqlx::query(
            "SELECT intent_id, operation_id, provider_key, amount_minor, currency::text AS currency, status, version
             FROM app.refunds WHERE id = $1 FOR UPDATE",
        )
        .bind(refund_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let intent_uuid: Uuid = r_row.try_get("intent_id")?;
        let operation_uuid: Uuid = r_row.try_get("operation_id")?;
        let provider_key: String = r_row.try_get("provider_key")?;
        let amount_minor: i64 = r_row.try_get("amount_minor")?;
        let currency_str: String = r_row.try_get("currency")?;
        let old_status: String = r_row.try_get("status")?;
        let old_version: i64 = r_row.try_get("version")?;

        sqlx::query(
            "UPDATE app.payment_intents
             SET reserved_refund_minor = reserved_refund_minor - $1
             WHERE id = $2",
        )
        .bind(amount_minor)
        .bind(intent_uuid)
        .execute(&mut *tx)
        .await?;

        let next_s = refund_status_str(next_status);
        let next_v = old_version + 1;
        sqlx::query("UPDATE app.refunds SET status = $1, version = $2 WHERE id = $3")
            .bind(next_s)
            .bind(next_v)
            .bind(refund_id)
            .execute(&mut *tx)
            .await?;

        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "refund",
            refund_id,
            Some(&old_status),
            next_s,
            old_version,
            reason,
        )
        .await?;

        let payload = serialize_refund_event_json(&RefundEventData {
            refund_id: refund_id.to_string(),
            intent_id: intent_uuid.to_string(),
            operation_id: operation_uuid.to_string(),
            provider_key,
            amount_minor: amount_minor.to_string(),
            currency: currency_str.trim().to_owned(),
            status: next_s.to_owned(),
        });
        outbox
            .enqueue_event(
                &mut tx,
                ctx,
                EventType::RefundUpdated,
                &refund_id.to_string(),
                next_v,
                &payload,
            )
            .await
            .map_err(|e| DbError::Integration(e.to_string()))?;

        tx.commit().await?;
        Ok(())
    }
}
