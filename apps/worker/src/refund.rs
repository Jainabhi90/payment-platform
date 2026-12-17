//! Durable V1 refund execution & authenticated inquiry worker driven by
//! `domain::payment::refund` (A-V1-M2A).

use std::future::Future;

use database::{OrchestrationLoadConfig, OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort};
use domain::payment::evidence::InquiryTimePolicy;
use domain::payment::recovery::InquiryBackoff;
use domain::payment::refund::{
    RefundAuthenticator, RefundClaim, RefundClaimLookup, RefundCommit, RefundError,
    RefundInquiryObservation, RefundInquiryPlan, RefundInquiryResult, RefundJobKind,
    RefundSubmission, begin_refund_inquiry, begin_refund_submission, finish_refund_inquiry,
    finish_refund_submission, verify_refund_inquiry,
};
use domain::{
    AccountId, InquireRefundQuery, JournalDirection, JournalEntryInput, JournalId,
    JournalLineInput, PortError, ProviderPort, TenantContext,
};
use sqlx::{Postgres, Transaction, types::Uuid};

use crate::WorkerError;

/// Trusted transport that fetches raw signed refund inquiry bytes from the provider.
/// Verification and claim decoding happen exclusively inside `verify_refund_inquiry`.
pub trait SignedRefundInquiryTransport: Send + Sync {
    fn fetch_signed_refund_inquiry(
        &self,
        query: InquireRefundQuery,
    ) -> impl Future<Output = Result<Vec<u8>, PortError>> + Send;
}

#[derive(Debug, Clone)]
pub struct RefundWorkerConfig {
    pub worker_id: String,
    pub lease_seconds: i64,
    pub inquiry_initial_delay_secs: u64,
    pub inquiry_max_delay_secs: u64,
    pub inquiry_max_attempts: u32,
    pub inquiry_max_age_secs: u64,
    pub inquiry_max_future_skew_secs: u64,
    pub load: OrchestrationLoadConfig,
}

impl Default for RefundWorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: "refund-worker-1".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 5,
            inquiry_max_delay_secs: 60,
            inquiry_max_attempts: 5,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: OrchestrationLoadConfig::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefundRunOutcome {
    Idle,
    Executed { job_id: Uuid, kind: RefundJobKind },
}

fn map_refund_err(e: RefundError) -> WorkerError {
    WorkerError::Config(format!("refund domain error: {e:?}"))
}

pub struct RefundWorker<P, I, A, L, O> {
    repo: PaymentRepository,
    provider: P,
    inquiry_transport: I,
    authenticator: A,
    ledger: L,
    outbox: O,
    config: RefundWorkerConfig,
}

impl<P, I, A, L, O> RefundWorker<P, I, A, L, O>
where
    P: ProviderPort,
    I: SignedRefundInquiryTransport,
    A: RefundAuthenticator + Send + Sync,
    L: SqlxLedgerTxPort,
    O: OutboxEnqueuerPort<Transaction<'static, Postgres>>,
{
    pub fn new(
        repo: PaymentRepository,
        provider: P,
        inquiry_transport: I,
        authenticator: A,
        ledger: L,
        outbox: O,
        config: RefundWorkerConfig,
    ) -> Self {
        Self {
            repo,
            provider,
            inquiry_transport,
            authenticator,
            ledger,
            outbox,
            config,
        }
    }

    pub async fn run_once(&self, ctx: &TenantContext) -> Result<RefundRunOutcome, WorkerError> {
        let Some(orch) = self
            .repo
            .claim_next_refund_orchestration_job(
                ctx,
                &self.config.worker_id,
                self.config.lease_seconds,
                &self.config.load,
            )
            .await?
        else {
            return Ok(RefundRunOutcome::Idle);
        };

        let kind = orch.lease.fence.job.kind;
        match kind {
            RefundJobKind::Submit => {
                let mut marker_bytes = *orch.job_id.as_bytes();
                let gen_bytes = orch.lease.fence.generation.get().to_le_bytes();
                for (i, byte) in gen_bytes.iter().enumerate() {
                    marker_bytes[i] ^= byte;
                }
                marker_bytes[6] = (marker_bytes[6] & 0x0f) | 0x40;
                marker_bytes[8] = (marker_bytes[8] & 0x3f) | 0x80;
                let send_marker = domain::Uuid::from_bytes(marker_bytes);

                match begin_refund_submission(
                    orch.view(),
                    orch.lease.fence,
                    orch.lease,
                    orch.now_sec,
                    send_marker,
                )
                .map_err(map_refund_err)?
                {
                    RefundSubmission::Commit(commit) => {
                        self.execute_commit(ctx, &commit).await?;
                    }
                    RefundSubmission::Send {
                        before_send,
                        permit,
                    } => {
                        // 1. Commit durable send marker + SUBMITTING before calling provider refund API.
                        self.execute_commit(ctx, &before_send).await?;

                        // 2. Refresh locked state & consume single-use send permit immediately before I/O.
                        let fresh = self
                            .repo
                            .refresh_refund_orchestration_context(
                                ctx,
                                orch.job_id,
                                orch.lease.fence.generation.get(),
                                &self.config.load,
                            )
                            .await?;
                        let (cmd, receipt) = permit
                            .authorize(fresh.view(), fresh.lease, fresh.now_sec)
                            .map_err(map_refund_err)?;
                        let provider_res = self.provider.initiate_refund(cmd).await;

                        // 3. Reload fresh state and execute finish_refund_submission (never finalizes).
                        let after = self
                            .repo
                            .refresh_refund_orchestration_context(
                                ctx,
                                orch.job_id,
                                orch.lease.fence.generation.get(),
                                &self.config.load,
                            )
                            .await?;
                        let commit = finish_refund_submission(
                            after.view(),
                            receipt,
                            after.lease,
                            after.now_sec,
                            provider_res.as_ref().ok(),
                        )
                        .map_err(map_refund_err)?;
                        self.execute_commit(ctx, &commit).await?;
                    }
                }
            }
            RefundJobKind::Inquiry | RefundJobKind::ReviewInquiry => {
                let backoff = InquiryBackoff::new(
                    self.config.inquiry_initial_delay_secs,
                    self.config.inquiry_max_delay_secs,
                    self.config.inquiry_max_attempts,
                )
                .ok_or_else(|| WorkerError::Config("invalid refund inquiry backoff".to_owned()))?;

                match begin_refund_inquiry(
                    orch.view(),
                    orch.lease.fence,
                    orch.lease,
                    backoff,
                    orch.now_sec,
                )
                .map_err(map_refund_err)?
                {
                    RefundInquiryPlan::Commit(commit) => {
                        self.execute_commit(ctx, &commit).await?;
                    }
                    RefundInquiryPlan::Call(call) => {
                        let raw_res = self
                            .inquiry_transport
                            .fetch_signed_refund_inquiry(call.query().clone())
                            .await;
                        let after = self
                            .repo
                            .refresh_refund_orchestration_context(
                                ctx,
                                orch.job_id,
                                orch.lease.fence.generation.get(),
                                &self.config.load,
                            )
                            .await?;

                        let result = match raw_res {
                            Ok(bytes) => RefundInquiryResult::Response(verify_refund_inquiry(
                                &self.authenticator,
                                &after.operation,
                                InquiryTimePolicy {
                                    now: after.now_sec,
                                    max_age: self.config.inquiry_max_age_secs,
                                    max_future_skew: self.config.inquiry_max_future_skew_secs,
                                },
                                &bytes,
                            )),
                            Err(_) => RefundInquiryResult::Transport,
                        };

                        let stored_claim = match &result {
                            RefundInquiryResult::Response(Ok(RefundInquiryObservation::Final(
                                ev,
                            ))) => {
                                let ns = &ev.evidence().namespace;
                                self.repo
                                    .lookup_refund_claim_for_domain(
                                        ctx,
                                        &ns.provider,
                                        &ns.account_ref,
                                        &ev.evidence().provider_credit_id,
                                    )
                                    .await?
                            }
                            _ => None,
                        };
                        let lookup = match &stored_claim {
                            Some(claim) => RefundClaimLookup::Claimed(claim),
                            None if matches!(
                                &result,
                                RefundInquiryResult::Response(Ok(RefundInquiryObservation::Final(
                                    _
                                )))
                            ) =>
                            {
                                RefundClaimLookup::Unclaimed
                            }
                            None => RefundClaimLookup::NotApplicable,
                        };

                        let commit = finish_refund_inquiry(
                            after.view(),
                            *call,
                            after.lease,
                            backoff,
                            after.now_sec,
                            result,
                            lookup,
                        )
                        .map_err(map_refund_err)?;
                        self.execute_commit(ctx, &commit).await?;
                    }
                }
            }
        }

        Ok(RefundRunOutcome::Executed {
            job_id: orch.job_id,
            kind,
        })
    }

    async fn execute_commit(
        &self,
        ctx: &TenantContext,
        commit: &RefundCommit,
    ) -> Result<(), WorkerError> {
        self.repo
            .execute_refund_commit(
                ctx,
                commit,
                &self.config.load,
                build_refund_test_journal,
                &self.ledger,
                &self.outbox,
            )
            .await?;
        Ok(())
    }
}

fn build_refund_test_journal(claim: &RefundClaim) -> JournalEntryInput {
    let amount = claim.amount;
    JournalEntryInput {
        journal_id: JournalId::new(claim.event.event_id.as_uuid()),
        tenant: TenantContext::new(claim.event.tenant_id, claim.event.mode),
        source_event: claim.event,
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
