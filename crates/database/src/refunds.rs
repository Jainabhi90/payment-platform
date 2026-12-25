//! V1 refund persistence, atomic refundable balance reservations, multi-sandbox-provider
//! configuration, and Codex domain-driven `RefundCommit` execution (A-V1-M2A).

use std::num::NonZeroU64;

use contracts::{
    EventEnvelope, EventType, ModeDto, RefundEventData, RefundResponse, format_unix_secs_rfc3339,
    serialize_refund_event_envelope_json, serialize_refund_json,
};
use domain::payment::evidence::PaymentIdentity;
use domain::payment::orchestration::{CreditBinding, CreditKey, InquiryProgress};
use domain::payment::recovery::CreditClaim;
use domain::payment::refund::{
    CaptureRefunds, RefundBalance, RefundCapture, RefundClaim, RefundCommit, RefundFence,
    RefundJob, RefundJobKind, RefundJobUpdate, RefundLease, RefundOperation, RefundRequest,
    RefundReview, RefundSendMarker, RefundView,
};
use domain::{
    AttemptId, Currency, EconomicEventId, EconomicEventIdentity, EconomicEventKind,
    EnvironmentMode, EvidenceNamespace, JournalEntryInput, Money, OperationId, OrderId, RefundId,
    RefundStatus, TenantContext, TenantId,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Row, Transaction};

use crate::{
    DbError, IdempotentResult, OrchestrationLoadConfig, OutboxEnqueuerPort, PaymentRepository,
    SqlxLedgerTxPort, begin_scoped_tx, complete_idempotency, encode_hex_32, parse_intent_status,
    parse_uuid, record_transition, reserve_or_get_idempotency,
};

fn to_domain_uuid(id: Uuid) -> domain::Uuid {
    domain::Uuid::from_bytes(*id.as_bytes())
}

fn to_sqlx_uuid(id: domain::Uuid) -> Uuid {
    Uuid::from_bytes(*id.as_bytes())
}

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

fn parse_refund_status(raw: &str) -> Result<RefundStatus, DbError> {
    match raw {
        "REQUESTED" => Ok(RefundStatus::Requested),
        "SUBMITTING" => Ok(RefundStatus::Submitting),
        "PENDING" => Ok(RefundStatus::Pending),
        "UNKNOWN" => Ok(RefundStatus::Unknown),
        "SUCCEEDED" => Ok(RefundStatus::Succeeded),
        "FAILED" => Ok(RefundStatus::Failed),
        "REJECTED" => Ok(RefundStatus::Rejected),
        other => Err(DbError::InvalidState(format!(
            "unknown refund status: {other}"
        ))),
    }
}

pub fn refund_job_kind_to_db(kind: RefundJobKind) -> &'static str {
    match kind {
        RefundJobKind::Submit => "SUBMIT",
        RefundJobKind::Inquiry => "INQUIRY",
        RefundJobKind::ReviewInquiry => "REVIEW_INQUIRY",
    }
}

pub fn db_to_refund_job_kind(raw: &str) -> Result<RefundJobKind, DbError> {
    match raw {
        "SUBMIT" => Ok(RefundJobKind::Submit),
        "INQUIRY" | "INQUIRE" => Ok(RefundJobKind::Inquiry),
        "REVIEW_INQUIRY" => Ok(RefundJobKind::ReviewInquiry),
        other => Err(DbError::InvalidState(format!(
            "unknown refund job kind: {other}"
        ))),
    }
}

#[derive(Debug, Clone)]
pub struct RefundOrchestrationContext {
    pub job_id: Uuid,
    pub lease: RefundLease,
    pub lease_owner: String,
    pub now_sec: u64,
    pub operation: RefundOperation,
    pub capture: RefundCapture,
    pub payment_status: domain::IntentStatus,
    pub balance: RefundBalance,
    pub capture_version: u64,
    pub refunds_held: bool,
    pub finality_held: bool,
    pub refund_status: RefundStatus,
    pub refund_version: u64,
    pub reservation: Money,
    pub inquiry: InquiryProgress,
}

impl RefundOrchestrationContext {
    pub fn view(&self) -> RefundView<'_> {
        RefundView {
            operation: &self.operation,
            capture: CaptureRefunds {
                capture: &self.capture,
                payment_status: self.payment_status,
                balance: self.balance,
                version: self.capture_version,
                held: self.refunds_held,
            },
            status: self.refund_status,
            version: self.refund_version,
            reservation: self.reservation,
            finality_held: self.finality_held,
            inquiry: self.inquiry,
        }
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

        let intent_row = sqlx::query(
            "SELECT status, amount_minor, currency::text AS currency,
                    refunded_minor, reserved_refund_minor, refunds_held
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
        let refunds_held: bool = intent_row.try_get("refunds_held")?;
        if refunds_held {
            return Err(DbError::InvalidState(
                "refunds are held for review on this payment".to_owned(),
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

        sqlx::query(
            "UPDATE app.payment_intents
             SET reserved_refund_minor = reserved_refund_minor + $1,
                 version = version + 1
             WHERE id = $2",
        )
        .bind(amount.amount_minor())
        .bind(intent_uuid)
        .execute(&mut *tx)
        .await?;

        let refund_row = sqlx::query(
            "INSERT INTO app.refunds
               (tenant_id, mode, intent_id, attempt_id, operation_id, provider_key,
                provider_account_ref, provider_payment_ref, amount_minor, reserved_minor, currency, reason, status)
             VALUES ($1, $2::app.environment_mode, $3, $4, gen_random_uuid(), $5, $6, $7, $8, $8, 'INR', $9, 'REQUESTED')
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
            provider_key: row.get("provider_key"),
            amount_minor: money.to_digit_string(),
            currency: money.currency().code().to_owned(),
            status: row.try_get("status")?,
            reason: row.try_get("reason")?,
            created_at: row.try_get("created_at")?,
        })
    }

    /// Claims the next due/expired refund job, incrementing `lease_token` and preserving `send_started`.
    pub async fn claim_next_refund_orchestration_job(
        &self,
        ctx: &TenantContext,
        worker_id: &str,
        lease_seconds: i64,
        cfg: &OrchestrationLoadConfig,
    ) -> Result<Option<RefundOrchestrationContext>, DbError> {
        let mut tx: Transaction<'static, Postgres> = self.pool.begin().await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(ctx.mode().as_str())
            .execute(&mut *tx)
            .await?;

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
             FROM candidate
             WHERE j.id = candidate.id
             RETURNING j.id",
        )
        .bind(worker_id)
        .bind(lease_seconds)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let job_id: Uuid = row.try_get("id")?;
        let loaded = load_refund_context_in_tx(&mut tx, ctx, job_id, None, cfg).await?;
        tx.commit().await?;
        Ok(Some(loaded))
    }

    pub async fn refresh_refund_orchestration_context(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_token: u64,
        cfg: &OrchestrationLoadConfig,
    ) -> Result<RefundOrchestrationContext, DbError> {
        let mut tx: Transaction<'static, Postgres> = self.pool.begin().await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(ctx.mode().as_str())
            .execute(&mut *tx)
            .await?;

        let loaded =
            load_refund_context_in_tx(&mut tx, ctx, job_id, Some(lease_token), cfg).await?;
        tx.commit().await?;
        Ok(loaded)
    }

    /// Looks up a committed refund claim by `(provider_key, account_ref, mode, provider_refund_id)`.
    pub async fn lookup_refund_claim_for_domain(
        &self,
        ctx: &TenantContext,
        provider_key: &str,
        account_ref: &str,
        provider_refund_id: &str,
    ) -> Result<Option<RefundClaim>, DbError> {
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let row = sqlx::query(
            "SELECT c.tenant_id, c.mode::text AS mode_str, c.provider_key, c.provider_account_ref,
                    c.provider_refund_id, c.refund_id, c.operation_id, c.amount_minor,
                    c.economic_event_id, c.template_version, r.provider_payment_ref
             FROM app.refund_evidence_claims c
             JOIN app.refunds r ON r.id = c.refund_id
             WHERE c.provider_key = $1
               AND c.provider_account_ref = $2
               AND c.mode = $3::app.environment_mode
               AND c.provider_refund_id = $4",
        )
        .bind(provider_key)
        .bind(account_ref)
        .bind(ctx.mode().as_str())
        .bind(provider_refund_id)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let tenant_id = TenantId::new(to_domain_uuid(row.try_get::<Uuid, _>("tenant_id")?));
        let mode = if row.try_get::<String, _>("mode_str")? == "live" {
            EnvironmentMode::Live
        } else {
            EnvironmentMode::Test
        };
        let amount_minor: i64 = row.try_get("amount_minor")?;
        let tv: i32 = row.try_get("template_version")?;
        Ok(Some(RefundClaim {
            namespace: EvidenceNamespace {
                provider: row.try_get("provider_key")?,
                account_ref: row.try_get("provider_account_ref")?,
                mode,
            },
            provider_refund_id: row.try_get("provider_refund_id")?,
            refund_id: RefundId::new(to_domain_uuid(row.try_get("refund_id")?)),
            operation_id: OperationId::new(to_domain_uuid(row.try_get("operation_id")?)),
            provider_payment_ref: row.try_get("provider_payment_ref")?,
            amount: Money::new(amount_minor, Currency::Inr)
                .map_err(|e| DbError::InvalidState(e.to_string()))?,
            event: EconomicEventIdentity {
                event_id: EconomicEventId::new(to_domain_uuid(row.try_get("economic_event_id")?)),
                tenant_id,
                mode,
                kind: EconomicEventKind::RefundSucceeded,
                template_version: u32::try_from(tv).unwrap_or(1),
            },
        }))
    }

    /// Executes Codex's `RefundCommit` atomically in one PostgreSQL transaction with
    /// `RefundCommit::validate_against`, `validate_journal`, lease/version fencing,
    /// balance updates, evidence claim, ledger, outbox, and job updates.
    pub async fn execute_refund_commit<L, O, F>(
        &self,
        ctx: &TenantContext,
        commit: &RefundCommit,
        cfg: &OrchestrationLoadConfig,
        build_journal: F,
        ledger: &L,
        outbox: &O,
    ) -> Result<(), DbError>
    where
        L: SqlxLedgerTxPort,
        O: OutboxEnqueuerPort<Transaction<'static, Postgres>>,
        F: FnOnce(&RefundClaim) -> JournalEntryInput,
    {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let fence = commit.fence();
        let job_uuid = to_sqlx_uuid(fence.row_id);
        let refund_uuid = to_sqlx_uuid(fence.job.refund_id.as_uuid());
        let operation_uuid = to_sqlx_uuid(fence.job.operation_id.as_uuid());
        let intent_uuid = to_sqlx_uuid(
            commit
                .operation()
                .capture()
                .claim()
                .payment
                .order_id
                .as_uuid(),
        );
        let _ = intent_uuid;
        let lease_gen = i64::try_from(fence.generation.get()).map_err(|_| DbError::StaleLease)?;
        let expected_ref_ver = i64::try_from(commit.refund_version().expected)
            .map_err(|_| DbError::InvalidState("refund version overflow".to_owned()))?;
        let next_ref_ver = i64::try_from(commit.refund_version().next)
            .map_err(|_| DbError::InvalidState("refund version overflow".to_owned()))?;
        let expected_cap_ver = i64::try_from(commit.capture_version().expected)
            .map_err(|_| DbError::InvalidState("capture version overflow".to_owned()))?;
        let next_cap_ver = i64::try_from(commit.capture_version().next)
            .map_err(|_| DbError::InvalidState("capture version overflow".to_owned()))?;

        let mut tx: Transaction<'static, Postgres> = self.pool.begin().await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(ctx.mode().as_str())
            .execute(&mut *tx)
            .await?;

        // 1. Lock refund_jobs row (FOR UPDATE) with lease fence
        let job_kind_db = refund_job_kind_to_db(fence.job.kind);
        let job_row = sqlx::query(
            "SELECT id, inquiry_completed
             FROM app.refund_jobs
             WHERE id = $1
               AND refund_id = $2
               AND operation_id = $3
               AND status = 'LEASED'
               AND lease_token = $4
               AND lease_expires_at > now()
               AND (
                   job_kind = $5
                   OR ($5 = 'INQUIRY' AND job_kind = 'INQUIRE')
               )
             FOR UPDATE",
        )
        .bind(job_uuid)
        .bind(refund_uuid)
        .bind(operation_uuid)
        .bind(lease_gen)
        .bind(job_kind_db)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::StaleLease)?;
        let current_inquiry_completed: i32 = job_row.try_get("inquiry_completed")?;

        // 2. Lock refunds & payment_intents FOR UPDATE with exact version CAS
        let ref_row = sqlx::query(
            "SELECT intent_id, provider_key, status
             FROM app.refunds
             WHERE id = $1 AND version = $2
             FOR UPDATE",
        )
        .bind(refund_uuid)
        .bind(expected_ref_ver)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| DbError::InvalidState("stale refund version".to_owned()))?;
        let real_intent_uuid: Uuid = ref_row.try_get("intent_id")?;
        let provider_key: String = ref_row.try_get("provider_key")?;
        let old_ref_status: String = ref_row.try_get("status")?;

        let cap_row = sqlx::query(
            "SELECT id FROM app.payment_intents WHERE id = $1 AND version = $2 FOR UPDATE",
        )
        .bind(real_intent_uuid)
        .bind(expected_cap_ver)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| DbError::InvalidState("stale capture version".to_owned()))?;
        let _ = cap_row;

        // 3. Validate RefundCommit against locked DB state & DB clock
        let locked =
            load_refund_context_in_tx(&mut tx, ctx, job_uuid, Some(fence.generation.get()), cfg)
                .await?;
        commit
            .validate_against(locked.view(), locked.lease, locked.now_sec)
            .map_err(|e| DbError::InvalidState(format!("refund commit guard failed: {e:?}")))?;

        // 4. Update payment_intents (version, balance, sticky refunds_held)
        sqlx::query(
            "UPDATE app.payment_intents
             SET version = $1,
                 refunded_minor = $2,
                 reserved_refund_minor = $3,
                 refunds_held = (refunds_held OR $4)
             WHERE id = $5 AND version = $6",
        )
        .bind(next_cap_ver)
        .bind(commit.balance().refunded().amount_minor())
        .bind(commit.balance().reserved().amount_minor())
        .bind(commit.hold_refunds())
        .bind(real_intent_uuid)
        .bind(expected_cap_ver)
        .execute(&mut *tx)
        .await?;

        // 5. Update refunds (status, version, reserved_minor, provider_refund_ref, review_reason)
        let next_ref_status_str = refund_status_str(commit.status());
        let provider_ref_opt = commit.claim().map(|c| c.provider_refund_id.as_str());
        let review_str = commit.review().map(|r| match r {
            RefundReview::InquiryExhausted => "INQUIRY_EXHAUSTED",
            RefundReview::CreditAlreadyClaimed => "CREDIT_ALREADY_CLAIMED",
            RefundReview::UnexpectedSuccess => "UNEXPECTED_SUCCESS",
            RefundReview::ContradictoryFailure => "CONTRADICTORY_FAILURE",
            RefundReview::FinalityHeld => "FINALITY_HELD",
        });
        let set_finality_held = commit.review() == Some(RefundReview::FinalityHeld);

        sqlx::query(
            "UPDATE app.refunds
             SET status = $1,
                 version = $2,
                 reserved_minor = $3,
                 provider_refund_ref = COALESCE(provider_refund_ref, $4),
                 review_reason = COALESCE($5, review_reason),
                 finality_held = (finality_held OR $8)
             WHERE id = $6 AND version = $7",
        )
        .bind(next_ref_status_str)
        .bind(next_ref_ver)
        .bind(commit.reservation().amount_minor())
        .bind(provider_ref_opt)
        .bind(review_str)
        .bind(refund_uuid)
        .bind(expected_ref_ver)
        .bind(set_finality_held)
        .execute(&mut *tx)
        .await?;

        if next_ref_status_str != old_ref_status {
            record_transition(
                &mut tx,
                tenant_uuid,
                ctx.mode().as_str(),
                "refund",
                refund_uuid,
                Some(&old_ref_status),
                next_ref_status_str,
                expected_ref_ver,
                "refund_orchestration_commit",
            )
            .await?;
        }

        // 6. Verified refund claim + balanced journal validation + atomic ledger posting
        if let Some(claim) = commit.claim() {
            let verified = commit.evidence().ok_or_else(|| {
                DbError::InvalidEvidence("refund claim requires verified final inquiry".to_owned())
            })?;
            let ev = verified.evidence();
            let event_uuid = to_sqlx_uuid(claim.event.event_id.as_uuid());

            let claim_res = sqlx::query(
                "INSERT INTO app.refund_evidence_claims
                   (tenant_id, mode, provider_key, provider_account_ref, provider_refund_id,
                    refund_id, intent_id, operation_id, amount_minor, currency, raw_sha256,
                    economic_event_id, template_version)
                 VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6, $7, $8, $9, 'INR', $10, $11, $12)
                 ON CONFLICT (provider_key, provider_account_ref, mode, provider_refund_id) DO NOTHING",
            )
            .bind(tenant_uuid)
            .bind(ctx.mode().as_str())
            .bind(&claim.namespace.provider)
            .bind(&claim.namespace.account_ref)
            .bind(&claim.provider_refund_id)
            .bind(refund_uuid)
            .bind(real_intent_uuid)
            .bind(operation_uuid)
            .bind(claim.amount.amount_minor())
            .bind(encode_hex_32(&ev.raw_sha256))
            .bind(event_uuid)
            .bind(i32::try_from(claim.event.template_version).unwrap_or(1))
            .execute(&mut *tx)
            .await?;

            if claim_res.rows_affected() == 0 {
                return Err(DbError::DuplicateEvidenceClaim);
            }

            let journal = build_journal(claim);
            commit
                .validate_journal(&journal)
                .map_err(|e| DbError::InvalidEvidence(format!("refund journal rejected: {e:?}")))?;
            ledger
                .post_journal_in_tx(&mut tx, journal)
                .await
                .map_err(|e| DbError::Integration(e.to_string()))?;
        }

        // 7. Atomic outbox enqueue with canonical EventEnvelope<RefundEventData> payload
        if let Some(notice) = commit.outbox() {
            let occurred_at = commit
                .evidence()
                .map(|v| v.evidence().observed_at_rfc3339.clone())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format_unix_secs_rfc3339(locked.now_sec));
            let envelope = EventEnvelope {
                id: format!("evt_{}_{}", refund_uuid, notice.version),
                event_type: EventType::RefundUpdated,
                schema_version: "1".to_owned(),
                mode: ModeDto::from(ctx.mode()),
                tenant_id: ctx.tenant_id().to_string(),
                occurred_at,
                aggregate_id: refund_uuid.to_string(),
                aggregate_version: notice.version,
                data: RefundEventData {
                    refund_id: refund_uuid.to_string(),
                    intent_id: real_intent_uuid.to_string(),
                    operation_id: operation_uuid.to_string(),
                    provider_key,
                    amount_minor: commit.operation().submission().amount.to_digit_string(),
                    currency: commit
                        .operation()
                        .submission()
                        .amount
                        .currency()
                        .code()
                        .to_owned(),
                    status: refund_status_str(notice.status).to_owned(),
                },
            };
            let payload = serialize_refund_event_envelope_json(&envelope);
            outbox
                .enqueue_event(
                    &mut tx,
                    ctx,
                    EventType::RefundUpdated,
                    &envelope.aggregate_id,
                    i64::try_from(notice.version).unwrap_or(1),
                    &payload,
                )
                .await
                .map_err(|e| DbError::Integration(e.to_string()))?;
        }

        // 8. Job update
        let (inq_completed, last_inq_at) = match commit.inquiry() {
            Some(p) => (
                Some(i32::try_from(p.completed).unwrap_or(i32::MAX)),
                p.last_completed_at
                    .map(|t| i64::try_from(t).unwrap_or(i64::MAX)),
            ),
            None => (None, None),
        };

        match commit.job() {
            RefundJobUpdate::RecordSend(marker) => {
                sqlx::query(
                    "UPDATE app.refund_jobs SET send_started = true, send_marker = $2 WHERE id = $1",
                )
                .bind(job_uuid)
                .bind(to_sqlx_uuid(marker))
                .execute(&mut *tx)
                .await?;
            }
            RefundJobUpdate::Finish => {
                sqlx::query(
                    "UPDATE app.refund_jobs
                     SET status = 'COMPLETED',
                         lease_owner = NULL,
                         lease_expires_at = NULL,
                         inquiry_completed = COALESCE($2, inquiry_completed),
                         last_inquiry_at = COALESCE(to_timestamp($3::bigint), last_inquiry_at)
                     WHERE id = $1",
                )
                .bind(job_uuid)
                .bind(inq_completed)
                .bind(last_inq_at)
                .execute(&mut *tx)
                .await?;
            }
            RefundJobUpdate::DeferUntil(at) => {
                let at_i64 = i64::try_from(at).unwrap_or(i64::MAX);
                sqlx::query(
                    "UPDATE app.refund_jobs
                     SET status = 'QUEUED',
                         lease_owner = NULL,
                         lease_expires_at = NULL,
                         next_run_at = to_timestamp($2::bigint),
                         inquiry_completed = COALESCE($3, inquiry_completed),
                         last_inquiry_at = COALESCE(to_timestamp($4::bigint), last_inquiry_at)
                     WHERE id = $1",
                )
                .bind(job_uuid)
                .bind(at_i64)
                .bind(inq_completed)
                .bind(last_inq_at)
                .execute(&mut *tx)
                .await?;
            }
            RefundJobUpdate::EnqueueInquiry(next_job) => {
                sqlx::query(
                    "UPDATE app.refund_jobs
                     SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL
                     WHERE id = $1",
                )
                .bind(job_uuid)
                .execute(&mut *tx)
                .await?;

                let next_kind = refund_job_kind_to_db(next_job.kind);
                let carried_inq = inq_completed.unwrap_or(current_inquiry_completed);
                sqlx::query(
                    "INSERT INTO app.refund_jobs
                       (tenant_id, mode, refund_id, operation_id, job_kind, status,
                        send_started, inquiry_completed, last_inquiry_at)
                     VALUES ($1, $2::app.environment_mode, $3, $4, $5, 'QUEUED',
                             false, $6, to_timestamp($7::bigint))
                     ON CONFLICT DO NOTHING",
                )
                .bind(tenant_uuid)
                .bind(ctx.mode().as_str())
                .bind(refund_uuid)
                .bind(operation_uuid)
                .bind(next_kind)
                .bind(carried_inq)
                .bind(last_inq_at)
                .execute(&mut *tx)
                .await?;
            }
        }

        tx.commit().await?;
        Ok(())
    }
}

async fn load_refund_context_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    ctx: &TenantContext,
    job_id: Uuid,
    expected_lease_token: Option<u64>,
    cfg: &OrchestrationLoadConfig,
) -> Result<RefundOrchestrationContext, DbError> {
    let row = sqlx::query(
        "SELECT j.id AS job_id, j.refund_id, j.operation_id, j.job_kind, j.status AS job_status,
                j.lease_owner, j.lease_token, j.send_started, j.send_marker, j.inquiry_completed,
                floor(extract(epoch from j.lease_expires_at))::bigint AS lease_expires_sec,
                floor(extract(epoch from j.last_inquiry_at))::bigint AS last_inquiry_sec,
                floor(extract(epoch from now()))::bigint AS now_sec,
                r.intent_id, r.attempt_id, r.provider_key, r.provider_account_ref,
                r.provider_payment_ref, r.amount_minor, r.reserved_minor,
                r.status AS refund_status, r.version AS refund_version, r.finality_held,
                r.economic_event_id AS refund_event_id, r.template_version AS refund_template_version,
                i.order_id, i.amount_minor AS capture_amount_minor, i.status AS payment_status,
                i.version AS capture_version, i.refunded_minor, i.reserved_refund_minor,
                i.refunds_held,
                o.merchant_reference,
                c.provider_tx_id, c.economic_event_id, c.template_version,
                a.operation_id AS payment_operation_id
         FROM app.refund_jobs j
         JOIN app.refunds r ON r.id = j.refund_id
         JOIN app.payment_intents i ON i.id = r.intent_id
         JOIN app.orders o ON o.id = i.order_id
         JOIN app.payment_attempts a ON a.id = r.attempt_id
         JOIN app.evidence_claims c ON c.attempt_id = a.id
         WHERE j.id = $1
         LIMIT 1",
    )
    .bind(job_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(DbError::NotFound)?;

    let job_status: String = row.try_get("job_status")?;
    let lease_token_i64: i64 = row.try_get("lease_token")?;
    let lease_token_u64 = u64::try_from(lease_token_i64).unwrap_or(0);
    if let Some(exp) = expected_lease_token
        && (job_status != "LEASED" || lease_token_u64 != exp)
    {
        return Err(DbError::StaleLease);
    }
    let generation = NonZeroU64::new(lease_token_u64).ok_or(DbError::StaleLease)?;

    let refund_uuid: Uuid = row.try_get("refund_id")?;
    let op_uuid: Uuid = row.try_get("operation_id")?;
    let attempt_uuid: Uuid = row.try_get("attempt_id")?;
    let order_uuid: Uuid = row.try_get("order_id")?;
    let payment_op_uuid: Uuid = row.try_get("payment_operation_id")?;
    let kind = db_to_refund_job_kind(&row.try_get::<String, _>("job_kind")?)?;

    let cap_amount_minor: i64 = row.try_get("capture_amount_minor")?;
    let refunded_minor: i64 = row.try_get("refunded_minor")?;
    let reserved_refund_minor: i64 = row.try_get("reserved_refund_minor")?;
    let refund_amount_minor: i64 = row.try_get("amount_minor")?;
    let refund_reserved_minor: i64 = row.try_get("reserved_minor")?;

    let cap_money = Money::new(cap_amount_minor, Currency::Inr)
        .map_err(|e| DbError::InvalidState(e.to_string()))?;
    let ref_settled = Money::new(refunded_minor, Currency::Inr)
        .map_err(|e| DbError::InvalidState(e.to_string()))?;
    let ref_reserved = Money::new(reserved_refund_minor, Currency::Inr)
        .map_err(|e| DbError::InvalidState(e.to_string()))?;
    let balance = RefundBalance::new(cap_money, ref_settled, ref_reserved)
        .map_err(|e| DbError::InvalidState(format!("invalid refund balance: {e:?}")))?;

    let provider_key: String = row.try_get("provider_key")?;
    let account_ref: String = row.try_get("provider_account_ref")?;
    let provider_payment_ref: String = row.try_get("provider_payment_ref")?;
    let provider_tx_id: String = row.try_get("provider_tx_id")?;
    let cap_event_uuid: Option<Uuid> = row.try_get("economic_event_id")?;
    let cap_tv: Option<i32> = row.try_get("template_version")?;
    let cap_event_id = EconomicEventId::new(to_domain_uuid(cap_event_uuid.unwrap_or(attempt_uuid)));

    let cap_claim = CreditClaim {
        namespace: EvidenceNamespace {
            provider: provider_key,
            account_ref,
            mode: ctx.mode(),
        },
        provider_credit_id: provider_tx_id,
        payment: PaymentIdentity {
            tenant: *ctx,
            order_id: OrderId::new(to_domain_uuid(order_uuid)),
            attempt_id: AttemptId::new(to_domain_uuid(attempt_uuid)),
            operation_id: OperationId::new(to_domain_uuid(payment_op_uuid)),
            order_reference: row.try_get("merchant_reference")?,
            beneficiary: cfg.beneficiary.clone(),
        },
        amount: cap_money,
    };
    let cap_event = EconomicEventIdentity {
        event_id: cap_event_id,
        tenant_id: ctx.tenant_id(),
        mode: ctx.mode(),
        kind: EconomicEventKind::PaymentCaptured,
        template_version: u32::try_from(cap_tv.unwrap_or(1)).unwrap_or(1),
    };
    let capture = RefundCapture::from_committed(
        &cap_claim,
        CreditBinding {
            key: CreditKey {
                namespace: &cap_claim.namespace,
                provider_credit_id: &cap_claim.provider_credit_id,
            },
            event: cap_event,
        },
        if provider_payment_ref.trim().is_empty() {
            "sandbox-pay-ref".to_owned()
        } else {
            provider_payment_ref
        },
    )
    .map_err(|e| DbError::InvalidState(format!("invalid refund capture: {e:?}")))?;

    let refund_id = RefundId::new(to_domain_uuid(refund_uuid));
    let operation_id = OperationId::new(to_domain_uuid(op_uuid));
    let ref_money = Money::new(refund_amount_minor, Currency::Inr)
        .map_err(|e| DbError::InvalidState(e.to_string()))?;
    let ref_event_uuid: Option<Uuid> = row.try_get("refund_event_id")?;
    let ref_tv: i32 = row.try_get("refund_template_version")?;

    let operation = RefundOperation::from_stored(
        capture.clone(),
        RefundRequest {
            tenant: *ctx,
            capture_event_id: cap_event_id,
            refund_id,
            operation_id,
            amount: ref_money,
            template_version: u32::try_from(ref_tv).unwrap_or(1),
        },
        cfg.source.clone(),
        cfg.key_id.clone(),
        EconomicEventId::new(to_domain_uuid(ref_event_uuid.unwrap_or(refund_uuid))),
    )
    .map_err(|e| DbError::InvalidState(format!("invalid refund operation: {e:?}")))?;

    let now_sec = u64::try_from(row.try_get::<i64, _>("now_sec")?.max(0)).unwrap_or(0);
    let lease_expires_sec = u64::try_from(
        row.try_get::<Option<i64>, _>("lease_expires_sec")?
            .unwrap_or(0)
            .max(0),
    )
    .unwrap_or(0);
    let last_inquiry_sec: Option<i64> = row.try_get("last_inquiry_sec")?;
    let send_started: bool = row.try_get("send_started")?;
    let send_marker_uuid: Option<Uuid> = row.try_get("send_marker")?;
    let send_marker = match send_marker_uuid {
        Some(m) => RefundSendMarker::Recorded(to_domain_uuid(m)),
        None if send_started => RefundSendMarker::LegacyStarted,
        None => RefundSendMarker::Unsent,
    };

    Ok(RefundOrchestrationContext {
        job_id,
        lease: RefundLease {
            fence: RefundFence {
                job: RefundJob {
                    tenant: *ctx,
                    refund_id,
                    operation_id,
                    kind,
                },
                row_id: to_domain_uuid(job_id),
                generation,
            },
            expires_at: lease_expires_sec,
            send_marker,
        },
        lease_owner: row
            .try_get::<Option<String>, _>("lease_owner")?
            .unwrap_or_default(),
        now_sec,
        operation,
        capture,
        payment_status: parse_intent_status(&row.try_get::<String, _>("payment_status")?)?,
        balance,
        capture_version: u64::try_from(row.try_get::<i64, _>("capture_version")?.max(0))
            .unwrap_or(0),
        refunds_held: row.try_get("refunds_held")?,
        finality_held: row.try_get("finality_held")?,
        refund_status: parse_refund_status(&row.try_get::<String, _>("refund_status")?)?,
        refund_version: u64::try_from(row.try_get::<i64, _>("refund_version")?.max(0)).unwrap_or(0),
        reservation: Money::new(refund_reserved_minor, Currency::Inr)
            .map_err(|e| DbError::InvalidState(e.to_string()))?,
        inquiry: InquiryProgress {
            completed: u32::try_from(row.try_get::<i32, _>("inquiry_completed")?.max(0))
                .unwrap_or(0),
            last_completed_at: last_inquiry_sec.map(|s| u64::try_from(s.max(0)).unwrap_or(0)),
        },
    })
}
