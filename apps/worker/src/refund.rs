//! Durable V1 refund execution & inquiry worker (A-V1-M1A).

use database::{OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort};
use domain::{
    AccountId, Currency, EconomicEventIdentity, InitiateRefundCmd, InquireRefundQuery,
    JournalDirection, JournalEntryInput, JournalId, JournalLineInput, Money, NormalizedOutcome,
    OperationId, PortError, ProviderPort, RefundId, RefundStatus, TenantContext,
};
use sqlx::{Postgres, Transaction, types::Uuid};

use crate::WorkerError;

#[derive(Debug, Clone)]
pub struct RefundWorkerConfig {
    pub worker_id: String,
    pub lease_seconds: i64,
    pub retry_backoff_seconds: i64,
    pub inquiry_delay_seconds: i64,
}

impl Default for RefundWorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: "refund-worker-1".to_owned(),
            lease_seconds: 30,
            retry_backoff_seconds: 5,
            inquiry_delay_seconds: 5,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefundRunOutcome {
    Idle,
    Completed { job_id: Uuid, job_kind: String },
    TransitionedToUnknown { job_id: Uuid, refund_id: Uuid },
    Rescheduled { job_id: Uuid, next_status: String },
}

pub struct RefundWorker<P, L, O> {
    repo: PaymentRepository,
    provider: P,
    ledger: L,
    outbox: O,
    config: RefundWorkerConfig,
}

impl<P, L, O> RefundWorker<P, L, O>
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
        config: RefundWorkerConfig,
    ) -> Self {
        Self {
            repo,
            provider,
            ledger,
            outbox,
            config,
        }
    }

    pub async fn run_once(&self, ctx: &TenantContext) -> Result<RefundRunOutcome, WorkerError> {
        let Some(job) = self
            .repo
            .claim_next_refund_job(ctx, &self.config.worker_id, self.config.lease_seconds)
            .await?
        else {
            return Ok(RefundRunOutcome::Idle);
        };

        match job.job_kind.as_str() {
            "SUBMIT" => {
                if job.send_started {
                    // Crash recovery after send marker: never re-submit; move to UNKNOWN + INQUIRE.
                    self.repo
                        .transition_refund_to_unknown_and_enqueue_inquiry(
                            ctx,
                            job.refund_id,
                            job.id,
                            job.lease_token,
                            self.config.inquiry_delay_seconds,
                            "refund_send_already_started_recovering_via_inquiry",
                        )
                        .await?;
                    return Ok(RefundRunOutcome::TransitionedToUnknown {
                        job_id: job.id,
                        refund_id: job.refund_id,
                    });
                }

                // Persist durable send marker BEFORE calling provider refund API.
                self.repo
                    .mark_refund_send_started(ctx, job.id, job.lease_token, job.refund_id)
                    .await?;

                let amount = Money::new(job.amount_minor, Currency::Inr)
                    .map_err(|e| WorkerError::Config(e.to_string()))?;
                let cmd = InitiateRefundCmd {
                    tenant: *ctx,
                    refund_id: RefundId::from_bytes(*job.refund_id.as_bytes()),
                    operation_id: OperationId::from_bytes(*job.operation_id.as_bytes()),
                    idempotency_key: format!("refund-op:{}", job.operation_id),
                    amount,
                    provider_payment_ref: job.provider_payment_ref.clone(),
                };

                match self.provider.initiate_refund(cmd).await {
                    Ok(_) | Err(PortError::TemporarilyUnavailable(_)) => {
                        // Inquiry-only finality: never confirm refund from initiate_refund hint.
                        self.repo
                            .transition_refund_to_unknown_and_enqueue_inquiry(
                                ctx,
                                job.refund_id,
                                job.id,
                                job.lease_token,
                                self.config.inquiry_delay_seconds,
                                "refund_submitted_awaiting_inquiry",
                            )
                            .await?;
                        Ok(RefundRunOutcome::TransitionedToUnknown {
                            job_id: job.id,
                            refund_id: job.refund_id,
                        })
                    }
                    Err(PortError::ProviderRejected { code, message }) => {
                        self.repo
                            .confirm_refund_failed_tx(
                                ctx,
                                job.id,
                                job.lease_token,
                                job.refund_id,
                                RefundStatus::Rejected,
                                &format!("provider_rejected:{code}:{message}"),
                                &self.outbox,
                            )
                            .await?;
                        Ok(RefundRunOutcome::Completed {
                            job_id: job.id,
                            job_kind: "SUBMIT".to_owned(),
                        })
                    }
                    Err(err) => {
                        let next_status = self
                            .repo
                            .reschedule_or_dead_letter_refund_job(
                                ctx,
                                job.id,
                                job.lease_token,
                                self.config.retry_backoff_seconds,
                                &err.to_string(),
                            )
                            .await?;
                        Ok(RefundRunOutcome::Rescheduled {
                            job_id: job.id,
                            next_status,
                        })
                    }
                }
            }
            "INQUIRE" => {
                let query = InquireRefundQuery {
                    tenant: *ctx,
                    refund_id: RefundId::from_bytes(*job.refund_id.as_bytes()),
                    operation_id: OperationId::from_bytes(*job.operation_id.as_bytes()),
                    provider_refund_ref: None,
                };
                match self.provider.inquire_refund(query).await {
                    Ok(ev) if ev.is_final && ev.outcome == NormalizedOutcome::Succeeded => {
                        self.repo
                            .confirm_refund_succeeded_tx(
                                ctx,
                                job.id,
                                job.lease_token,
                                job.refund_id,
                                &ev,
                                build_refund_test_journal,
                                &self.ledger,
                                &self.outbox,
                            )
                            .await?;
                        Ok(RefundRunOutcome::Completed {
                            job_id: job.id,
                            job_kind: "INQUIRE".to_owned(),
                        })
                    }
                    Ok(ev) if ev.is_final && ev.outcome == NormalizedOutcome::Failed => {
                        self.repo
                            .confirm_refund_failed_tx(
                                ctx,
                                job.id,
                                job.lease_token,
                                job.refund_id,
                                RefundStatus::Failed,
                                "provider_refund_inquiry_failed",
                                &self.outbox,
                            )
                            .await?;
                        Ok(RefundRunOutcome::Completed {
                            job_id: job.id,
                            job_kind: "INQUIRE".to_owned(),
                        })
                    }
                    Ok(_) => {
                        let next_status = self
                            .repo
                            .reschedule_or_dead_letter_refund_job(
                                ctx,
                                job.id,
                                job.lease_token,
                                self.config.inquiry_delay_seconds,
                                "refund_inquiry_non_final",
                            )
                            .await?;
                        Ok(RefundRunOutcome::Rescheduled {
                            job_id: job.id,
                            next_status,
                        })
                    }
                    Err(err) => {
                        let next_status = self
                            .repo
                            .reschedule_or_dead_letter_refund_job(
                                ctx,
                                job.id,
                                job.lease_token,
                                self.config.retry_backoff_seconds,
                                &err.to_string(),
                            )
                            .await?;
                        Ok(RefundRunOutcome::Rescheduled {
                            job_id: job.id,
                            next_status,
                        })
                    }
                }
            }
            other => {
                let next_status = self
                    .repo
                    .reschedule_or_dead_letter_refund_job(
                        ctx,
                        job.id,
                        job.lease_token,
                        self.config.retry_backoff_seconds,
                        &format!("unsupported refund job kind: {other}"),
                    )
                    .await?;
                Ok(RefundRunOutcome::Rescheduled {
                    job_id: job.id,
                    next_status,
                })
            }
        }
    }
}

fn build_refund_test_journal(event: EconomicEventIdentity, amount: Money) -> JournalEntryInput {
    JournalEntryInput {
        journal_id: JournalId::new(event.event_id.as_uuid()),
        tenant: TenantContext::new(event.tenant_id, event.mode),
        source_event: event,
        lines: vec![
            JournalLineInput {
                account_id: AccountId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]),
                direction: JournalDirection::Debit,
                amount,
            },
            JournalLineInput {
                account_id: AccountId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
                direction: JournalDirection::Credit,
                amount,
            },
        ],
    }
}
