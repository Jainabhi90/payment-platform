//! Transactional execution of Codex's `domain::payment::orchestration` commands.

use std::num::NonZeroU64;

use contracts::{
    EventEnvelope, EventType, ModeDto, PaymentEventData, format_unix_secs_rfc3339,
    serialize_payment_event_envelope_json,
};
use domain::payment::OrderWindow;
use domain::payment::evidence::{ExpectedInquiry, PaymentIdentity};
use domain::payment::orchestration::{
    CreditPosting, InquiryProgress, JobKey, JobKind, JobLease, JobUpdate, LeaseFence,
    PaymentCommit, PaymentOperation, PaymentView, ReviewReason,
};
use domain::payment::recovery::CreditClaim;
use domain::payment::routing::{
    Health, PaymentMethod, RankedCandidate, RouteDecision, RoutePolicy, RouteRequest, TieBreak,
};
use domain::{
    AttemptId, AttemptStatus, Currency, EconomicEventId, EconomicEventIdentity, EconomicEventKind,
    EnvironmentMode, EvidenceNamespace, IntentId, IntentStatus, JournalEntryInput, Money,
    OperationId, OrderId, OrderStatus, TenantContext, TenantId,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Row, Transaction};

use crate::{
    DbError, OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort, attempt_status_str,
    intent_status_str, parse_attempt_status, parse_intent_status, parse_uuid, record_transition,
};

fn to_domain_uuid(id: Uuid) -> domain::Uuid {
    domain::Uuid::from_bytes(*id.as_bytes())
}

fn to_sqlx_uuid(id: domain::Uuid) -> Uuid {
    Uuid::from_bytes(*id.as_bytes())
}

pub fn job_kind_to_db(kind: JobKind) -> &'static str {
    match kind {
        JobKind::Initiate => "INITIATE",
        JobKind::RetryInitiation => "RETRY_INITIATION",
        JobKind::Inquiry => "INQUIRY",
        JobKind::ReviewInquiry => "REVIEW_INQUIRY",
    }
}

pub fn db_to_job_kind(raw: &str) -> Result<JobKind, DbError> {
    match raw {
        "INITIATE" | "DISPATCH" => Ok(JobKind::Initiate),
        "RETRY_INITIATION" => Ok(JobKind::RetryInitiation),
        "INQUIRY" | "INQUIRE" => Ok(JobKind::Inquiry),
        "REVIEW_INQUIRY" => Ok(JobKind::ReviewInquiry),
        other => Err(DbError::InvalidState(format!("unknown job kind: {other}"))),
    }
}

fn parse_order_status(raw: &str) -> Result<OrderStatus, DbError> {
    match raw {
        "OPEN" => Ok(OrderStatus::Open),
        "EXPIRED" => Ok(OrderStatus::Expired),
        "CLOSED" => Ok(OrderStatus::Closed),
        other => Err(DbError::InvalidState(format!(
            "unknown order status: {other}"
        ))),
    }
}

fn order_status_str(status: OrderStatus) -> &'static str {
    match status {
        OrderStatus::Open => "OPEN",
        OrderStatus::Expired => "EXPIRED",
        OrderStatus::Closed => "CLOSED",
    }
}

#[derive(Debug, Clone)]
pub struct OrchestrationLoadConfig {
    pub beneficiary: String,
    pub source: String,
    pub key_id: String,
    pub account_ref: String,
    pub dispatch_timeout_ms: u64,
}

impl Default for OrchestrationLoadConfig {
    fn default() -> Self {
        Self {
            beneficiary: "merchant_vpa@bank".to_owned(),
            source: "fake_bank_upi_v1".to_owned(),
            key_id: "key-v1".to_owned(),
            account_ref: "acct_01".to_owned(),
            dispatch_timeout_ms: 5_000,
        }
    }
}

#[derive(Debug, Clone)]
pub struct OrchestrationContext {
    pub job_id: Uuid,
    pub lease: JobLease,
    pub lease_owner: String,
    pub now_sec: u64,
    pub operation: PaymentOperation,
    pub version: u64,
    pub order: OrderWindow,
    pub intent: IntentStatus,
    pub attempt: AttemptStatus,
    pub active_attempt: Option<AttemptId>,
    pub other_attempts: Vec<AttemptStatus>,
    pub fulfill_late: bool,
    pub collection_held: bool,
    pub inquiry: InquiryProgress,
}

impl OrchestrationContext {
    pub fn view(&self) -> PaymentView<'_> {
        PaymentView {
            operation: &self.operation,
            version: self.version,
            order: self.order,
            intent: self.intent,
            attempt: self.attempt,
            active_attempt: self.active_attempt,
            other_attempts: &self.other_attempts,
            fulfill_late: self.fulfill_late,
            collection_held: self.collection_held,
            inquiry: self.inquiry,
        }
    }
}

#[derive(Debug, Clone)]
pub struct StoredCreditClaim {
    pub claim: CreditClaim,
    pub event: EconomicEventIdentity,
}

impl PaymentRepository {
    /// Claims the next due/expired job, incrementing `lease_token` while preserving `send_started`.
    pub async fn claim_next_orchestration_job(
        &self,
        ctx: &TenantContext,
        worker_id: &str,
        lease_seconds: i64,
        cfg: &OrchestrationLoadConfig,
    ) -> Result<Option<OrchestrationContext>, DbError> {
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
                 FROM app.payment_jobs
                 WHERE (
                     (status = 'QUEUED' AND next_run_at <= now())
                     OR (status = 'LEASED' AND lease_expires_at <= now())
                 )
                 ORDER BY next_run_at ASC, created_at ASC
                 FOR UPDATE SKIP LOCKED
                 LIMIT 1
             )
             UPDATE app.payment_jobs j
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
        let loaded = load_orchestration_context_in_tx(&mut tx, ctx, job_id, None, cfg).await?;
        tx.commit().await?;
        Ok(Some(loaded))
    }

    /// Reloads locked/current state for an already-leased job, verifying `lease_token`.
    pub async fn refresh_orchestration_context(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_token: u64,
        cfg: &OrchestrationLoadConfig,
    ) -> Result<OrchestrationContext, DbError> {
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
            load_orchestration_context_in_tx(&mut tx, ctx, job_id, Some(lease_token), cfg).await?;
        tx.commit().await?;
        Ok(loaded)
    }

    /// Looks up a durable credit claim by `(provider_key, provider_account_ref, mode, provider_credit_id)`.
    pub async fn lookup_credit_claim(
        &self,
        ctx: &TenantContext,
        expected: &ExpectedInquiry,
        provider_credit_id: &str,
    ) -> Result<Option<StoredCreditClaim>, DbError> {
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
            "SELECT c.tenant_id, c.mode::text AS mode_str, c.provider_key, c.provider_account_ref,
                    c.provider_tx_id, c.attempt_id, c.intent_id, c.operation_id,
                    c.amount_minor, c.economic_event_id, c.template_version, c.disposition,
                    i.order_id, o.merchant_reference
             FROM app.evidence_claims c
             JOIN app.payment_intents i ON i.id = c.intent_id
             JOIN app.orders o ON o.id = i.order_id
             WHERE c.provider_key = $1
               AND c.provider_account_ref = $2
               AND c.mode = $3::app.environment_mode
               AND c.provider_tx_id = $4",
        )
        .bind(&expected.namespace.provider)
        .bind(&expected.namespace.account_ref)
        .bind(expected.namespace.mode.as_str())
        .bind(provider_credit_id)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let tenant_uuid: Uuid = row.try_get("tenant_id")?;
        let mode_str: String = row.try_get("mode_str")?;
        let mode = if mode_str == "live" {
            EnvironmentMode::Live
        } else {
            EnvironmentMode::Test
        };
        let attempt_id: Uuid = row.try_get("attempt_id")?;
        let _intent_id: Uuid = row.try_get("intent_id")?;
        let operation_id: Option<Uuid> = row.try_get("operation_id")?;
        let order_id: Uuid = row.try_get("order_id")?;
        let amount_minor: i64 = row.try_get("amount_minor")?;
        let event_id_opt: Option<Uuid> = row.try_get("economic_event_id")?;
        let template_version_opt: Option<i32> = row.try_get("template_version")?;
        let disposition_opt: Option<String> = row.try_get("disposition")?;

        let tenant_id = TenantId::new(to_domain_uuid(tenant_uuid));
        let claim = CreditClaim {
            namespace: EvidenceNamespace {
                provider: row.try_get("provider_key")?,
                account_ref: row.try_get("provider_account_ref")?,
                mode,
            },
            provider_credit_id: row.try_get("provider_tx_id")?,
            payment: PaymentIdentity {
                tenant: TenantContext::new(tenant_id, mode),
                order_id: OrderId::new(to_domain_uuid(order_id)),
                attempt_id: AttemptId::new(to_domain_uuid(attempt_id)),
                operation_id: OperationId::new(to_domain_uuid(operation_id.unwrap_or(attempt_id))),
                order_reference: row.try_get("merchant_reference")?,
                beneficiary: expected.payment.beneficiary.clone(),
            },
            amount: Money::new(amount_minor, Currency::Inr)
                .map_err(|e| DbError::InvalidState(e.to_string()))?,
        };
        let kind = match disposition_opt.as_deref() {
            Some("EXCESS" | "UNEXPECTED") => EconomicEventKind::PaymentExcessCredit,
            _ => EconomicEventKind::PaymentCaptured,
        };
        let event = EconomicEventIdentity {
            event_id: EconomicEventId::new(to_domain_uuid(event_id_opt.unwrap_or(attempt_id))),
            tenant_id,
            mode,
            kind,
            template_version: u32::try_from(template_version_opt.unwrap_or(1)).unwrap_or(1),
        };
        Ok(Some(StoredCreditClaim { claim, event }))
    }

    /// Executes a `PaymentCommit` atomically in one PostgreSQL transaction with
    /// `PaymentCommit::validate_against`, lease/version fencing, credit claim, ledger, and outbox.
    pub async fn execute_payment_commit<L, O, F>(
        &self,
        ctx: &TenantContext,
        commit: &PaymentCommit,
        cfg: &OrchestrationLoadConfig,
        build_journal: F,
        ledger: &L,
        outbox: &O,
    ) -> Result<(), DbError>
    where
        L: SqlxLedgerTxPort,
        O: OutboxEnqueuerPort<Transaction<'static, Postgres>>,
        F: FnOnce(&CreditPosting, EconomicEventIdentity) -> JournalEntryInput,
    {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let attempt_uuid = to_sqlx_uuid(commit.guard.lease.job.attempt_id.as_uuid());
        let operation_uuid = to_sqlx_uuid(commit.guard.lease.job.operation_id.as_uuid());
        let intent_uuid = to_sqlx_uuid(commit.guard.intent_id.as_uuid());
        let job_uuid = to_sqlx_uuid(commit.guard.lease.job_id);
        let lease_gen =
            i64::try_from(commit.guard.lease.generation.get()).map_err(|_| DbError::StaleLease)?;
        let expected_ver = i64::try_from(commit.guard.version.expected)
            .map_err(|_| DbError::InvalidState("version overflow".to_owned()))?;
        let next_ver = i64::try_from(commit.guard.version.next)
            .map_err(|_| DbError::InvalidState("version overflow".to_owned()))?;

        let mut tx: Transaction<'static, Postgres> = self.pool.begin().await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(ctx.mode().as_str())
            .execute(&mut *tx)
            .await?;

        // 1. Lock job row (FOR UPDATE) with exact job_id + attempt_id + operation_id + lease_token
        let job_kind_db = job_kind_to_db(commit.guard.lease.job.kind);
        let job_row = sqlx::query(
            "SELECT id, inquiry_completed
             FROM app.payment_jobs
             WHERE id = $1
               AND attempt_id = $2
               AND operation_id = $3
               AND status = 'LEASED'
               AND lease_token = $4
               AND lease_expires_at > now()
               AND (
                   job_kind = $5
                   OR ($5 = 'INITIATE' AND job_kind = 'DISPATCH')
                   OR ($5 = 'INQUIRY' AND job_kind = 'INQUIRE')
               )
             FOR UPDATE",
        )
        .bind(job_uuid)
        .bind(attempt_uuid)
        .bind(operation_uuid)
        .bind(lease_gen)
        .bind(job_kind_db)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::StaleLease)?;

        let job_id: Uuid = job_row.try_get("id")?;
        let current_inquiry_completed: i32 = job_row.try_get("inquiry_completed")?;

        // 2. Lock intent row (FOR UPDATE) with exact version CAS
        let intent_row = sqlx::query(
            "SELECT order_id, status, amount_minor, currency
             FROM app.payment_intents
             WHERE id = $1 AND version = $2
             FOR UPDATE",
        )
        .bind(intent_uuid)
        .bind(expected_ver)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| DbError::InvalidState("stale operation version".to_owned()))?;

        let order_uuid: Uuid = intent_row.try_get("order_id")?;
        let old_intent_status: String = intent_row.try_get("status")?;
        let intent_amount_minor: i64 = intent_row.try_get("amount_minor")?;
        let intent_currency: String = intent_row.try_get("currency")?;

        // 3. Re-validate the full PaymentCommit against locked DB state & DB clock
        let locked = load_orchestration_context_in_tx(
            &mut tx,
            ctx,
            job_id,
            Some(commit.guard.lease.generation.get()),
            cfg,
        )
        .await?;
        commit
            .validate_against(locked.view(), locked.lease, locked.now_sec)
            .map_err(|e| DbError::InvalidState(format!("commit guard failed: {e:?}")))?;

        // 4. Update intent version (+ status / review_reason / sticky collection_held)
        let next_intent_str = commit.intent.map(intent_status_str);
        let review_str = commit.review.map(|r| match r {
            ReviewReason::InquiryExhausted => "INQUIRY_EXHAUSTED",
            ReviewReason::ContradictoryInquiry(_) => "CONTRADICTORY_INQUIRY",
        });
        sqlx::query(
            "UPDATE app.payment_intents
             SET version = $1,
                 status = COALESCE($2, status),
                 review_reason = COALESCE($3, review_reason),
                 collection_held = (collection_held OR $4)
             WHERE id = $5 AND version = $6",
        )
        .bind(next_ver)
        .bind(next_intent_str)
        .bind(review_str)
        .bind(commit.hold_collection)
        .bind(intent_uuid)
        .bind(expected_ver)
        .execute(&mut *tx)
        .await?;

        if let Some(next_s) = next_intent_str {
            record_transition(
                &mut tx,
                tenant_uuid,
                ctx.mode().as_str(),
                "intent",
                intent_uuid,
                Some(&old_intent_status),
                next_s,
                expected_ver,
                "orchestration_commit",
            )
            .await?;
        }

        // 5. Optional order transition
        if let Some(order_tr) = commit.order {
            let order_row =
                sqlx::query("SELECT status, version FROM app.orders WHERE id = $1 FOR UPDATE")
                    .bind(order_uuid)
                    .fetch_one(&mut *tx)
                    .await?;
            let old_order_s: String = order_row.try_get("status")?;
            let old_order_v: i64 = order_row.try_get("version")?;
            let next_order_s = order_status_str(order_tr.next);
            sqlx::query("UPDATE app.orders SET status = $1, version = version + 1 WHERE id = $2")
                .bind(next_order_s)
                .bind(order_uuid)
                .execute(&mut *tx)
                .await?;
            record_transition(
                &mut tx,
                tenant_uuid,
                ctx.mode().as_str(),
                "order",
                order_uuid,
                Some(&old_order_s),
                next_order_s,
                old_order_v,
                "orchestration_commit",
            )
            .await?;
        }

        // 6. Optional attempt transition
        if let Some(next_attempt) = commit.attempt {
            let att_row = sqlx::query(
                "SELECT status, version FROM app.payment_attempts WHERE id = $1 FOR UPDATE",
            )
            .bind(attempt_uuid)
            .fetch_one(&mut *tx)
            .await?;
            let old_att_s: String = att_row.try_get("status")?;
            let old_att_v: i64 = att_row.try_get("version")?;
            let next_att_s = attempt_status_str(next_attempt);
            sqlx::query(
                "UPDATE app.payment_attempts SET status = $1, version = version + 1 WHERE id = $2",
            )
            .bind(next_att_s)
            .bind(attempt_uuid)
            .execute(&mut *tx)
            .await?;
            record_transition(
                &mut tx,
                tenant_uuid,
                ctx.mode().as_str(),
                "attempt",
                attempt_uuid,
                Some(&old_att_s),
                next_att_s,
                old_att_v,
                "orchestration_commit",
            )
            .await?;
        }

        // 7. Verified evidence + distinct immutable economic event ID + atomic ledger posting
        if let Some(credit) = &commit.credit {
            let verified = commit.evidence.as_ref().ok_or_else(|| {
                DbError::InvalidEvidence(
                    "credit posting requires verified final inquiry".to_owned(),
                )
            })?;
            let ev = verified.evidence();
            let raw_sha_hex = crate::encode_hex_32(&ev.raw_sha256);
            // Fresh event UUID distinct from operation_id (enforced by CreditPosting::economic_event)
            let event_uuid: Uuid = sqlx::query_scalar("SELECT gen_random_uuid()")
                .fetch_one(&mut *tx)
                .await?;
            let event_id = EconomicEventId::new(to_domain_uuid(event_uuid));
            let template_version = 1_u32;
            let econ_event = credit
                .economic_event(event_id, template_version)
                .ok_or_else(|| DbError::InvalidEvidence("invalid economic event".to_owned()))?;
            let disposition_str = match credit.disposition() {
                domain::payment::orchestration::CreditDisposition::Captured { .. } => "CAPTURED",
                domain::payment::orchestration::CreditDisposition::Excess => "EXCESS",
                domain::payment::orchestration::CreditDisposition::Unexpected => "UNEXPECTED",
            };

            let claim_res = sqlx::query(
                "INSERT INTO app.evidence_claims
                   (tenant_id, mode, provider_key, provider_account_ref, provider_tx_id,
                    attempt_id, intent_id, operation_id, amount_minor, currency, raw_sha256,
                    economic_event_id, template_version, disposition)
                 VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6, $7, $8, $9, 'INR', $10,
                         $11, $12, $13)
                 ON CONFLICT (provider_key, provider_account_ref, mode, provider_tx_id) DO NOTHING",
            )
            .bind(tenant_uuid)
            .bind(ctx.mode().as_str())
            .bind(&ev.namespace.provider)
            .bind(&ev.namespace.account_ref)
            .bind(&ev.provider_credit_id)
            .bind(attempt_uuid)
            .bind(intent_uuid)
            .bind(operation_uuid)
            .bind(ev.amount.amount_minor())
            .bind(raw_sha_hex)
            .bind(event_uuid)
            .bind(i32::try_from(template_version).unwrap_or(1))
            .bind(disposition_str)
            .execute(&mut *tx)
            .await?;

            if claim_res.rows_affected() == 0 {
                return Err(DbError::DuplicateEvidenceClaim);
            }

            let journal = build_journal(credit, econ_event);
            if !credit.accepts_journal(event_id, template_version, &journal) {
                return Err(DbError::InvalidEvidence(
                    "journal rejected by CreditPosting::accepts_journal".to_owned(),
                ));
            }
            ledger
                .post_journal_in_tx(&mut tx, journal)
                .await
                .map_err(|e| DbError::Integration(e.to_string()))?;
        }

        // 8. Atomic outbox event enqueue (canonical EventEnvelope)
        if let Some(notice) = &commit.outbox {
            let event_type = EventType::from(notice.notice);
            let occurred_at = commit
                .evidence
                .as_ref()
                .map(|v| v.evidence().observed_at_rfc3339.clone())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format_unix_secs_rfc3339(locked.now_sec));
            let status_str = next_intent_str.unwrap_or(&old_intent_status).to_owned();
            let settlement_status = if status_str == "PAID" {
                "EXPECTED"
            } else {
                "NOT_APPLICABLE"
            };
            let envelope = EventEnvelope {
                id: format!("evt_{}_{}", intent_uuid, notice.version),
                event_type,
                schema_version: "1".to_owned(),
                mode: ModeDto::from(ctx.mode()),
                tenant_id: ctx.tenant_id().to_string(),
                occurred_at,
                aggregate_id: intent_uuid.to_string(),
                aggregate_version: notice.version,
                data: PaymentEventData {
                    order_id: order_uuid.to_string(),
                    amount_minor: intent_amount_minor.to_string(),
                    currency: intent_currency.trim().to_owned(),
                    status: status_str,
                    settlement_status: settlement_status.to_owned(),
                },
            };
            let payload = serialize_payment_event_envelope_json(&envelope);
            outbox
                .enqueue_event(
                    &mut tx,
                    ctx,
                    event_type,
                    &envelope.aggregate_id,
                    i64::try_from(notice.version).unwrap_or(1),
                    &payload,
                )
                .await
                .map_err(|e| DbError::Integration(e.to_string()))?;
        }

        // 9. Job update
        let (inq_completed, last_inq_at, last_inq_issue) = match commit.inquiry {
            Some(u) => {
                let completed = i32::try_from(u.progress.completed).unwrap_or(i32::MAX);
                let at_sec = u
                    .progress
                    .last_completed_at
                    .map(|t| i64::try_from(t).unwrap_or(i64::MAX));
                let issue = format!("{:?}", u.issue);
                (Some(completed), at_sec, Some(issue))
            }
            None => (None, None, None),
        };

        match commit.job {
            JobUpdate::RecordSend => {
                sqlx::query("UPDATE app.payment_jobs SET send_started = true WHERE id = $1")
                    .bind(job_id)
                    .execute(&mut *tx)
                    .await?;
            }
            JobUpdate::Finish => {
                sqlx::query(
                    "UPDATE app.payment_jobs
                     SET status = 'COMPLETED',
                         lease_owner = NULL,
                         lease_expires_at = NULL,
                         inquiry_completed = COALESCE($2, inquiry_completed),
                         last_inquiry_at = COALESCE(to_timestamp($3::bigint), last_inquiry_at),
                         last_inquiry_issue = COALESCE($4, last_inquiry_issue)
                     WHERE id = $1",
                )
                .bind(job_id)
                .bind(inq_completed)
                .bind(last_inq_at)
                .bind(last_inq_issue)
                .execute(&mut *tx)
                .await?;
            }
            JobUpdate::DeferUntil(at) => {
                let at_i64 = i64::try_from(at).unwrap_or(i64::MAX);
                sqlx::query(
                    "UPDATE app.payment_jobs
                     SET status = 'QUEUED',
                         lease_owner = NULL,
                         lease_expires_at = NULL,
                         next_run_at = to_timestamp($2::bigint),
                         inquiry_completed = COALESCE($3, inquiry_completed),
                         last_inquiry_at = COALESCE(to_timestamp($4::bigint), last_inquiry_at),
                         last_inquiry_issue = COALESCE($5, last_inquiry_issue)
                     WHERE id = $1",
                )
                .bind(job_id)
                .bind(at_i64)
                .bind(inq_completed)
                .bind(last_inq_at)
                .bind(last_inq_issue)
                .execute(&mut *tx)
                .await?;
            }
            JobUpdate::ReplaceWith { key, at } => {
                sqlx::query(
                    "UPDATE app.payment_jobs
                     SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL
                     WHERE id = $1",
                )
                .bind(job_id)
                .execute(&mut *tx)
                .await?;

                let next_kind = job_kind_to_db(key.kind);
                let next_attempt_uuid = to_sqlx_uuid(key.attempt_id.as_uuid());
                let next_op_uuid = to_sqlx_uuid(key.operation_id.as_uuid());
                let at_i64 = i64::try_from(at).unwrap_or(i64::MAX);
                let carried_inq = inq_completed.unwrap_or(current_inquiry_completed);

                sqlx::query(
                    "INSERT INTO app.payment_jobs
                       (tenant_id, mode, attempt_id, operation_id, job_kind, status,
                        next_run_at, send_started, inquiry_completed, last_inquiry_at, last_inquiry_issue)
                     VALUES ($1, $2::app.environment_mode, $3, $4, $5, 'QUEUED',
                             to_timestamp($6::bigint), false, $7, to_timestamp($8::bigint), $9)",
                )
                .bind(tenant_uuid)
                .bind(ctx.mode().as_str())
                .bind(next_attempt_uuid)
                .bind(next_op_uuid)
                .bind(next_kind)
                .bind(at_i64)
                .bind(carried_inq)
                .bind(last_inq_at)
                .bind(last_inq_issue)
                .execute(&mut *tx)
                .await?;
            }
        }

        tx.commit().await?;
        Ok(())
    }
}

async fn load_orchestration_context_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    ctx: &TenantContext,
    job_id: Uuid,
    expected_lease_token: Option<u64>,
    cfg: &OrchestrationLoadConfig,
) -> Result<OrchestrationContext, DbError> {
    let row = sqlx::query(
        "SELECT j.id AS job_id, j.attempt_id, j.operation_id, j.job_kind, j.status AS job_status,
                j.lease_owner, j.lease_token, j.send_started, j.inquiry_completed,
                floor(extract(epoch from j.lease_expires_at))::bigint AS lease_expires_sec,
                floor(extract(epoch from j.last_inquiry_at))::bigint AS last_inquiry_sec,
                floor(extract(epoch from now()))::bigint AS now_sec,
                a.intent_id, a.rail, a.provider_key, a.status AS attempt_status,
                i.order_id, i.amount_minor, i.status AS intent_status, i.version AS intent_version,
                i.fulfill_late, i.collection_held,
                o.merchant_reference, o.status AS order_status,
                floor(extract(epoch from o.expires_at))::bigint AS order_expires_sec,
                rs.policy_version, rs.selected_account_ref, rs.fee_minor,
                floor(extract(epoch from rs.frozen_at))::bigint AS frozen_sec
         FROM app.payment_jobs j
         JOIN app.payment_attempts a ON a.id = j.attempt_id
         JOIN app.payment_intents i ON i.id = a.intent_id
         JOIN app.orders o ON o.id = i.order_id
         LEFT JOIN app.attempt_route_snapshots rs ON rs.attempt_id = a.id
         WHERE j.id = $1",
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

    let attempt_uuid: Uuid = row.try_get("attempt_id")?;
    let op_uuid: Uuid = row.try_get("operation_id")?;
    let intent_uuid: Uuid = row.try_get("intent_id")?;
    let order_uuid: Uuid = row.try_get("order_id")?;
    let kind = db_to_job_kind(&row.try_get::<String, _>("job_kind")?)?;

    let other_rows = sqlx::query(
        "SELECT id, status FROM app.payment_attempts WHERE intent_id = $1 AND id <> $2",
    )
    .bind(intent_uuid)
    .bind(attempt_uuid)
    .fetch_all(&mut **tx)
    .await?;
    let mut other_attempts = Vec::with_capacity(other_rows.len());
    for r in other_rows {
        other_attempts.push(parse_attempt_status(&r.try_get::<String, _>("status")?)?);
    }

    let active_attempt_uuid: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM app.payment_attempts
         WHERE intent_id = $1
           AND status IN ('CREATED', 'DISPATCHED', 'PENDING', 'UNKNOWN', 'SUCCEEDED')
         LIMIT 1",
    )
    .bind(intent_uuid)
    .fetch_optional(&mut **tx)
    .await?;

    let amount_minor: i64 = row.try_get("amount_minor")?;
    let amount = Money::new(amount_minor, Currency::Inr)
        .map_err(|e| DbError::InvalidState(e.to_string()))?;
    let rail_str: String = row.try_get("rail")?;
    let method = if rail_str == "upi_qr" {
        PaymentMethod::UpiQr
    } else {
        PaymentMethod::UpiIntent
    };

    let attempt_id = AttemptId::new(to_domain_uuid(attempt_uuid));
    let operation_id = OperationId::new(to_domain_uuid(op_uuid));
    let intent_id = IntentId::new(to_domain_uuid(intent_uuid));
    let order_id = OrderId::new(to_domain_uuid(order_uuid));
    let provider_key: String = row.try_get("provider_key")?;
    let policy_version: Option<String> = row.try_get("policy_version")?;
    let selected_account_ref: Option<String> = row.try_get("selected_account_ref")?;
    let fee_minor: Option<i64> = row.try_get("fee_minor")?;
    let frozen_sec: Option<i64> = row.try_get("frozen_sec")?;

    let route = RouteDecision::from_persisted(
        RouteRequest {
            tenant: *ctx,
            order_id,
            attempt_id,
            operation_id,
            method,
            amount,
        },
        RoutePolicy {
            version: policy_version.unwrap_or_else(|| "v1-static".to_owned()),
            max_health_age: 300,
            tie_break: TieBreak::HealthThenFee,
        },
        u64::try_from(frozen_sec.unwrap_or(0).max(0)).unwrap_or(0),
        RankedCandidate {
            provider_key,
            account_ref: selected_account_ref.unwrap_or_else(|| cfg.account_ref.clone()),
            priority: 1,
            health: Health::Healthy,
            health_observed_at: 0,
            fee: Money::new(fee_minor.unwrap_or(0), Currency::Inr)
                .map_err(|e| DbError::InvalidState(e.to_string()))?,
            fee_schedule_version: "v1".to_owned(),
            idempotent_initiation: true,
        },
        Vec::new(),
    );

    let details = domain::payment::orchestration::InitiationDetails {
        order_reference: row.try_get("merchant_reference")?,
        beneficiary: cfg.beneficiary.clone(),
        source: cfg.source.clone(),
        key_id: cfg.key_id.clone(),
        idempotency_key: format!("op:{op_uuid}"),
        timeout_ms: cfg.dispatch_timeout_ms,
    };

    let operation = PaymentOperation::from_frozen(intent_id, route, details)
        .map_err(|e| DbError::InvalidState(format!("invalid frozen operation: {e:?}")))?;

    let now_sec = u64::try_from(row.try_get::<i64, _>("now_sec")?.max(0)).unwrap_or(0);
    let lease_expires_sec = u64::try_from(
        row.try_get::<Option<i64>, _>("lease_expires_sec")?
            .unwrap_or(0)
            .max(0),
    )
    .unwrap_or(0);
    let order_expires_sec =
        u64::try_from(row.try_get::<i64, _>("order_expires_sec")?.max(0)).unwrap_or(0);
    let last_inquiry_sec: Option<i64> = row.try_get("last_inquiry_sec")?;

    Ok(OrchestrationContext {
        job_id,
        lease: JobLease {
            fence: LeaseFence {
                job: JobKey {
                    tenant: *ctx,
                    attempt_id,
                    operation_id,
                    kind,
                },
                job_id: to_domain_uuid(job_id),
                generation,
            },
            expires_at: lease_expires_sec,
            send_started: row.try_get("send_started")?,
        },
        lease_owner: row
            .try_get::<Option<String>, _>("lease_owner")?
            .unwrap_or_default(),
        now_sec,
        operation,
        version: u64::try_from(row.try_get::<i64, _>("intent_version")?.max(0)).unwrap_or(0),
        order: OrderWindow {
            status: parse_order_status(&row.try_get::<String, _>("order_status")?)?,
            expires_at: order_expires_sec,
        },
        intent: parse_intent_status(&row.try_get::<String, _>("intent_status")?)?,
        attempt: parse_attempt_status(&row.try_get::<String, _>("attempt_status")?)?,
        active_attempt: active_attempt_uuid.map(|u| AttemptId::new(to_domain_uuid(u))),
        other_attempts,
        fulfill_late: row.try_get("fulfill_late")?,
        collection_held: row.try_get("collection_held")?,
        inquiry: InquiryProgress {
            completed: u32::try_from(row.try_get::<i32, _>("inquiry_completed")?.max(0))
                .unwrap_or(0),
            last_completed_at: last_inquiry_sec.map(|s| u64::try_from(s.max(0)).unwrap_or(0)),
        },
    })
}
