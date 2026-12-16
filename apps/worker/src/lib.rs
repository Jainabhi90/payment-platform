//! Durable payment execution & inquiry worker (A-M3A).
//!
//! Real provider, ledger (`C-002`), and outbox (`K-004`) adapters are injected
//! by the caller; `main.rs` keeps production wiring gated on teammate crates.

use std::fmt;

use database::{
    AttemptExecutionSnapshot, DbError, OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort,
};
use domain::{
    AccountId, AttemptId, AttemptStatus, Currency, EconomicEventId, EconomicEventIdentity,
    EconomicEventKind, EvidenceId, EvidenceNamespace, InitiatePaymentCmd, InquirePaymentQuery,
    JournalDirection, JournalEntryInput, JournalId, JournalLineInput, Money, NormalizedEvidence,
    NormalizedOutcome, OperationId, OrderId, PortError, ProviderPort, TenantContext,
};
use sqlx::{Postgres, Transaction, types::Uuid};

fn to_domain_uuid(id: Uuid) -> domain::Uuid {
    domain::Uuid::from_bytes(*id.as_bytes())
}

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub lease_seconds: i64,
    pub retry_backoff_seconds: i64,
    pub inquiry_delay_seconds: i64,
    pub dispatch_timeout_ms: u64,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: "worker-1".to_owned(),
            lease_seconds: 30,
            retry_backoff_seconds: 5,
            inquiry_delay_seconds: 5,
            dispatch_timeout_ms: 5_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerRunOutcome {
    Idle,
    Completed { job_id: Uuid, job_kind: String },
    TransitionedToUnknown { job_id: Uuid, attempt_id: Uuid },
    Rescheduled { job_id: Uuid, next_status: String },
}

#[derive(Debug)]
pub enum WorkerError {
    Db(DbError),
    Domain(String),
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Db(err) => write!(f, "database error: {err}"),
            Self::Domain(msg) => write!(f, "domain error: {msg}"),
        }
    }
}

impl std::error::Error for WorkerError {}

impl From<DbError> for WorkerError {
    fn from(value: DbError) -> Self {
        Self::Db(value)
    }
}

pub struct PaymentWorker<P, L, O> {
    repo: PaymentRepository,
    provider: P,
    ledger: L,
    outbox: O,
    config: WorkerConfig,
}

impl<P, L, O> PaymentWorker<P, L, O>
where
    P: ProviderPort,
    L: SqlxLedgerTxPort,
    O: OutboxEnqueuerPort<Transaction<'static, Postgres>>,
{
    pub fn new(
        repo: PaymentRepository,
        provider: P,
        ledger: L,
        outbox: O,
        config: WorkerConfig,
    ) -> Self {
        Self {
            repo,
            provider,
            ledger,
            outbox,
            config,
        }
    }

    pub async fn run_once(&self, ctx: &TenantContext) -> Result<WorkerRunOutcome, WorkerError> {
        let Some(job) = self
            .repo
            .claim_next_job(ctx, &self.config.worker_id, self.config.lease_seconds)
            .await?
        else {
            return Ok(WorkerRunOutcome::Idle);
        };

        let snapshot = self.repo.get_attempt_snapshot(ctx, job.attempt_id).await?;

        match job.job_kind.as_str() {
            "DISPATCH" => {
                self.handle_dispatch(ctx, job.id, &job.lease_owner, job.lease_token, &snapshot)
                    .await
            }
            "INQUIRE" => {
                self.handle_inquire(ctx, job.id, &job.lease_owner, job.lease_token, &snapshot)
                    .await
            }
            other => {
                let next_status = self
                    .repo
                    .reschedule_or_dead_letter(
                        ctx,
                        job.id,
                        &job.lease_owner,
                        job.lease_token,
                        self.config.retry_backoff_seconds,
                        &format!("unsupported job kind: {other}"),
                    )
                    .await?;
                Ok(WorkerRunOutcome::Rescheduled {
                    job_id: job.id,
                    next_status,
                })
            }
        }
    }

    async fn handle_dispatch(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_owner: &str,
        lease_token: i64,
        snapshot: &AttemptExecutionSnapshot,
    ) -> Result<WorkerRunOutcome, WorkerError> {
        if snapshot.attempt_status.blocks_provider_fallback() {
            self.repo
                .complete_job(ctx, job_id, lease_owner, lease_token)
                .await?;
            return Ok(WorkerRunOutcome::Completed {
                job_id,
                job_kind: "DISPATCH".to_owned(),
            });
        }

        self.repo
            .transition_attempt_status(
                ctx,
                &snapshot.attempt_id.to_string(),
                AttemptStatus::Dispatched,
                "worker_dispatch_started",
            )
            .await?;

        let amount = Money::new(snapshot.amount_minor, Currency::Inr)
            .map_err(|e| WorkerError::Domain(e.to_string()))?;
        let cmd = InitiatePaymentCmd {
            tenant: *ctx,
            order_id: OrderId::new(to_domain_uuid(snapshot.order_id)),
            attempt_id: AttemptId::new(to_domain_uuid(snapshot.attempt_id)),
            operation_id: OperationId::new(to_domain_uuid(snapshot.operation_id)),
            idempotency_key: format!("op:{}", snapshot.operation_id),
            amount,
            order_ref: snapshot.order_id.to_string(),
            timeout_ms: self.config.dispatch_timeout_ms,
        };

        match self.provider.initiate_payment(cmd).await {
            Ok(resp) if resp.is_final && resp.outcome == NormalizedOutcome::Succeeded => {
                let evidence = NormalizedEvidence {
                    evidence_id: EvidenceId::new(to_domain_uuid(snapshot.operation_id)),
                    provider_credit_id: resp
                        .provider_ref
                        .unwrap_or_else(|| snapshot.operation_id.to_string()),
                    namespace: EvidenceNamespace {
                        provider: snapshot.provider_key.clone(),
                        account_ref: "sandbox-default".to_owned(),
                        mode: ctx.mode(),
                    },
                    outcome: resp.outcome,
                    is_final: resp.is_final,
                    amount,
                    raw_sha256: resp.raw_sha256,
                    raw_code: resp.raw_code,
                    provider_timestamp_rfc3339: resp.provider_timestamp_rfc3339,
                    observed_at_rfc3339: resp.observed_at_rfc3339,
                };
                self.confirm_and_complete(
                    ctx,
                    job_id,
                    lease_owner,
                    lease_token,
                    snapshot,
                    &evidence,
                    "DISPATCH",
                )
                .await
            }
            Ok(resp) if resp.is_final && resp.outcome == NormalizedOutcome::Failed => {
                self.repo
                    .transition_attempt_status(
                        ctx,
                        &snapshot.attempt_id.to_string(),
                        AttemptStatus::Failed,
                        "provider_dispatch_failed",
                    )
                    .await?;
                self.repo
                    .complete_job(ctx, job_id, lease_owner, lease_token)
                    .await?;
                Ok(WorkerRunOutcome::Completed {
                    job_id,
                    job_kind: "DISPATCH".to_owned(),
                })
            }
            Ok(resp) if resp.outcome == NormalizedOutcome::Unknown => {
                self.repo
                    .transition_to_unknown_and_enqueue_inquiry(
                        ctx,
                        snapshot.attempt_id,
                        job_id,
                        lease_owner,
                        lease_token,
                        self.config.inquiry_delay_seconds,
                        "provider_returned_unknown",
                    )
                    .await?;
                Ok(WorkerRunOutcome::TransitionedToUnknown {
                    job_id,
                    attempt_id: snapshot.attempt_id,
                })
            }
            Ok(_) => {
                self.repo
                    .transition_attempt_status(
                        ctx,
                        &snapshot.attempt_id.to_string(),
                        AttemptStatus::Pending,
                        "provider_dispatch_pending",
                    )
                    .await?;
                self.repo
                    .complete_job(ctx, job_id, lease_owner, lease_token)
                    .await?;
                Ok(WorkerRunOutcome::Completed {
                    job_id,
                    job_kind: "DISPATCH".to_owned(),
                })
            }
            Err(PortError::TemporarilyUnavailable(_)) => {
                // Ambiguous dispatch error -> transition to UNKNOWN and enqueue INQUIRE; never redispatch.
                self.repo
                    .transition_to_unknown_and_enqueue_inquiry(
                        ctx,
                        snapshot.attempt_id,
                        job_id,
                        lease_owner,
                        lease_token,
                        self.config.inquiry_delay_seconds,
                        "dispatch_temporarily_unavailable",
                    )
                    .await?;
                Ok(WorkerRunOutcome::TransitionedToUnknown {
                    job_id,
                    attempt_id: snapshot.attempt_id,
                })
            }
            Err(err) => {
                let next_status = self
                    .repo
                    .reschedule_or_dead_letter(
                        ctx,
                        job_id,
                        lease_owner,
                        lease_token,
                        self.config.retry_backoff_seconds,
                        &err.to_string(),
                    )
                    .await?;
                Ok(WorkerRunOutcome::Rescheduled {
                    job_id,
                    next_status,
                })
            }
        }
    }

    async fn handle_inquire(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_owner: &str,
        lease_token: i64,
        snapshot: &AttemptExecutionSnapshot,
    ) -> Result<WorkerRunOutcome, WorkerError> {
        let query = InquirePaymentQuery {
            tenant: *ctx,
            attempt_id: AttemptId::new(to_domain_uuid(snapshot.attempt_id)),
            operation_id: OperationId::new(to_domain_uuid(snapshot.operation_id)),
            provider_ref: None,
        };

        match self.provider.inquire_payment(query).await {
            Ok(ev) if ev.is_final && ev.outcome == NormalizedOutcome::Succeeded => {
                self.confirm_and_complete(
                    ctx,
                    job_id,
                    lease_owner,
                    lease_token,
                    snapshot,
                    &ev,
                    "INQUIRE",
                )
                .await
            }
            Ok(ev) if ev.is_final && ev.outcome == NormalizedOutcome::Failed => {
                self.repo
                    .transition_attempt_status(
                        ctx,
                        &snapshot.attempt_id.to_string(),
                        AttemptStatus::Failed,
                        "provider_inquiry_failed",
                    )
                    .await?;
                self.repo
                    .complete_job(ctx, job_id, lease_owner, lease_token)
                    .await?;
                Ok(WorkerRunOutcome::Completed {
                    job_id,
                    job_kind: "INQUIRE".to_owned(),
                })
            }
            Ok(_) => {
                let next_status = self
                    .repo
                    .reschedule_or_dead_letter(
                        ctx,
                        job_id,
                        lease_owner,
                        lease_token,
                        self.config.inquiry_delay_seconds,
                        "inquiry_still_non_final",
                    )
                    .await?;
                Ok(WorkerRunOutcome::Rescheduled {
                    job_id,
                    next_status,
                })
            }
            Err(err) => {
                let next_status = self
                    .repo
                    .reschedule_or_dead_letter(
                        ctx,
                        job_id,
                        lease_owner,
                        lease_token,
                        self.config.retry_backoff_seconds,
                        &err.to_string(),
                    )
                    .await?;
                Ok(WorkerRunOutcome::Rescheduled {
                    job_id,
                    next_status,
                })
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn confirm_and_complete(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_owner: &str,
        lease_token: i64,
        snapshot: &AttemptExecutionSnapshot,
        evidence: &NormalizedEvidence,
        job_kind: &str,
    ) -> Result<WorkerRunOutcome, WorkerError> {
        let amount = Money::new(snapshot.amount_minor, Currency::Inr)
            .map_err(|e| WorkerError::Domain(e.to_string()))?;
        let op_uuid = to_domain_uuid(snapshot.operation_id);
        let journal = JournalEntryInput {
            journal_id: JournalId::new(op_uuid),
            tenant: *ctx,
            source_event: EconomicEventIdentity {
                event_id: EconomicEventId::new(op_uuid),
                tenant_id: ctx.tenant_id(),
                mode: ctx.mode(),
                kind: EconomicEventKind::PaymentCaptured,
                template_version: 1,
            },
            lines: vec![
                JournalLineInput {
                    account_id: AccountId::from_bytes([
                        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
                    ]),
                    direction: JournalDirection::Debit,
                    amount,
                },
                JournalLineInput {
                    account_id: AccountId::from_bytes([
                        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2,
                    ]),
                    direction: JournalDirection::Credit,
                    amount,
                },
            ],
        };
        let payload = format!(
            "{{\"intent_id\":\"{}\",\"attempt_id\":\"{}\",\"operation_id\":\"{}\",\"amount_minor\":{}}}",
            snapshot.intent_id, snapshot.attempt_id, snapshot.operation_id, snapshot.amount_minor
        );

        self.repo
            .confirm_verified_payment_tx(
                ctx,
                &snapshot.intent_id.to_string(),
                &snapshot.attempt_id.to_string(),
                evidence,
                journal,
                &payload,
                &self.ledger,
                &self.outbox,
            )
            .await?;

        self.repo
            .complete_job(ctx, job_id, lease_owner, lease_token)
            .await?;

        Ok(WorkerRunOutcome::Completed {
            job_id,
            job_kind: job_kind.to_owned(),
        })
    }
}
