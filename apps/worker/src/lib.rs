//! Durable payment execution & inquiry worker driven by `domain::payment::orchestration` (A-M4A).
//!
//! Real provider, inquiry authenticator, ledger (`C-002`), and outbox (`K-004`) adapters
//! are injected by the caller; `main.rs` keeps production wiring gated on teammate crates.

use std::fmt;
use std::future::Future;

use database::{
    DbError, OrchestrationLoadConfig, OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort,
};
use domain::payment::evidence::{InquiryAuthenticator, InquiryTimePolicy, verify_inquiry};
use domain::payment::orchestration::{
    CreditLookup, CreditPosting, InitiationObservation, InitiationPlan, InquiryPlan, InquiryResult,
    JobKind, OrchestrationError, PaymentCommit, begin_initiation, begin_inquiry, finish_initiation,
    finish_inquiry,
};
use domain::payment::recovery::{DispatchFailure, InquiryBackoff, RejectionPolicy};
use domain::{
    AccountId, EconomicEventIdentity, JournalDirection, JournalEntryInput, JournalId,
    JournalLineInput, PortError, ProviderPort, TenantContext,
};
use domain::{InquirePaymentQuery, payment::evidence::InquiryObservation};
use sqlx::{Postgres, Transaction, types::Uuid};

pub mod fake_bank_adapter;
pub use fake_bank_adapter::*;
pub mod refund;
pub use refund::*;
pub mod statement_import;
pub use statement_import::*;
pub mod statement_import_store;
pub use statement_import_store::*;
pub mod webhook_dispatcher;
pub use webhook_dispatcher::*;

/// Trusted transport that fetches raw signed inquiry bytes from the provider.
/// Verification and claim decoding happen exclusively inside `verify_inquiry`.
pub trait SignedInquiryTransport: Send + Sync {
    fn fetch_signed_inquiry(
        &self,
        query: InquirePaymentQuery,
    ) -> impl Future<Output = Result<Vec<u8>, PortError>> + Send;
}

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub lease_seconds: i64,
    pub inquiry_initial_delay_secs: u64,
    pub inquiry_max_delay_secs: u64,
    pub inquiry_max_attempts: u32,
    pub inquiry_max_age_secs: u64,
    pub inquiry_max_future_skew_secs: u64,
    pub load: OrchestrationLoadConfig,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: "worker-1".to_owned(),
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
pub enum WorkerRunOutcome {
    Idle,
    Executed { job_id: Uuid, kind: JobKind },
}

#[derive(Debug)]
pub enum WorkerError {
    Db(DbError),
    Orchestration(OrchestrationError),
    Config(String),
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Db(err) => write!(f, "database error: {err}"),
            Self::Orchestration(err) => write!(f, "orchestration error: {err:?}"),
            Self::Config(msg) => write!(f, "config error: {msg}"),
        }
    }
}

impl std::error::Error for WorkerError {}

impl From<DbError> for WorkerError {
    fn from(value: DbError) -> Self {
        Self::Db(value)
    }
}

impl From<OrchestrationError> for WorkerError {
    fn from(value: OrchestrationError) -> Self {
        Self::Orchestration(value)
    }
}

pub struct PaymentWorker<P, I, A, L, O> {
    repo: PaymentRepository,
    provider: P,
    inquiry_transport: I,
    authenticator: A,
    ledger: L,
    outbox: O,
    config: WorkerConfig,
}

impl<P, I, A, L, O> PaymentWorker<P, I, A, L, O>
where
    P: ProviderPort,
    I: SignedInquiryTransport,
    A: InquiryAuthenticator + Send + Sync,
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
        config: WorkerConfig,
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

    pub async fn run_once(&self, ctx: &TenantContext) -> Result<WorkerRunOutcome, WorkerError> {
        let Some(orch) = self
            .repo
            .claim_next_orchestration_job(
                ctx,
                &self.config.worker_id,
                self.config.lease_seconds,
                &self.config.load,
            )
            .await?
        else {
            return Ok(WorkerRunOutcome::Idle);
        };

        let kind = orch.lease.fence.job.kind;
        match kind {
            JobKind::Initiate | JobKind::RetryInitiation => {
                match begin_initiation(orch.view(), orch.lease.fence, orch.lease, orch.now_sec)? {
                    InitiationPlan::Commit(commit) => {
                        self.execute_commit(ctx, &commit).await?;
                    }
                    InitiationPlan::Send { before_send, call } => {
                        // 1. Persist durable send marker + version bump before any provider I/O.
                        self.execute_commit(ctx, &before_send).await?;

                        // 2. Refresh locked state & consume single-use send permit right before call.
                        let fresh = self
                            .repo
                            .refresh_orchestration_context(
                                ctx,
                                orch.job_id,
                                orch.lease.fence.generation.get(),
                                &self.config.load,
                            )
                            .await?;
                        let (cmd, receipt) =
                            call.authorize_send(fresh.view(), fresh.lease, fresh.now_sec)?;
                        let provider_res = self.provider.initiate_payment(cmd).await;

                        // 3. Reload fresh state and execute finish_initiation commit using receipt.
                        let after = self
                            .repo
                            .refresh_orchestration_context(
                                ctx,
                                orch.job_id,
                                orch.lease.fence.generation.get(),
                                &self.config.load,
                            )
                            .await?;
                        let policy = RejectionPolicy {
                            version: "v1",
                            rules: &[],
                        };
                        let commit = match &provider_res {
                            Ok(resp) => finish_initiation(
                                after.view(),
                                receipt,
                                after.lease,
                                after.now_sec,
                                policy,
                                InitiationObservation::ProviderResponse(resp),
                            )?,
                            Err(PortError::ProviderRejected { code, .. }) => finish_initiation(
                                after.view(),
                                receipt,
                                after.lease,
                                after.now_sec,
                                policy,
                                InitiationObservation::Failure(
                                    DispatchFailure::AuthenticatedRejection(code),
                                ),
                            )?,
                            Err(_) => finish_initiation(
                                after.view(),
                                receipt,
                                after.lease,
                                after.now_sec,
                                policy,
                                InitiationObservation::Failure(DispatchFailure::Ambiguous),
                            )?,
                        };
                        self.execute_commit(ctx, &commit).await?;
                    }
                }
            }
            JobKind::Inquiry | JobKind::ReviewInquiry => {
                let backoff = InquiryBackoff::new(
                    self.config.inquiry_initial_delay_secs,
                    self.config.inquiry_max_delay_secs,
                    self.config.inquiry_max_attempts,
                )
                .ok_or_else(|| WorkerError::Config("invalid inquiry backoff".to_owned()))?;

                match begin_inquiry(
                    orch.view(),
                    orch.lease.fence,
                    orch.lease,
                    backoff,
                    orch.now_sec,
                )? {
                    InquiryPlan::Commit(commit) => {
                        self.execute_commit(ctx, &commit).await?;
                    }
                    InquiryPlan::Call(call) => {
                        let raw_res = self
                            .inquiry_transport
                            .fetch_signed_inquiry(call.query().clone())
                            .await;
                        let after = self
                            .repo
                            .refresh_orchestration_context(
                                ctx,
                                orch.job_id,
                                orch.lease.fence.generation.get(),
                                &self.config.load,
                            )
                            .await?;

                        let result = match raw_res {
                            Ok(bytes) => InquiryResult::Observation(verify_inquiry(
                                &self.authenticator,
                                after.operation.expected(),
                                InquiryTimePolicy {
                                    now: after.now_sec,
                                    max_age: self.config.inquiry_max_age_secs,
                                    max_future_skew: self.config.inquiry_max_future_skew_secs,
                                },
                                &bytes,
                            )),
                            Err(_) => InquiryResult::TransportError,
                        };

                        let stored_claim = match &result {
                            InquiryResult::Observation(Ok(InquiryObservation::Final(ev))) => {
                                self.repo
                                    .lookup_credit_claim(
                                        ctx,
                                        after.operation.expected(),
                                        &ev.evidence().provider_credit_id,
                                    )
                                    .await?
                            }
                            _ => None,
                        };
                        let lookup = match &stored_claim {
                            Some(stored) => CreditLookup::Claimed {
                                claim: &stored.claim,
                                event: stored.event,
                            },
                            None if matches!(
                                &result,
                                InquiryResult::Observation(Ok(InquiryObservation::Final(_)))
                            ) =>
                            {
                                CreditLookup::Unclaimed
                            }
                            None => CreditLookup::NotApplicable,
                        };

                        let commit = finish_inquiry(
                            after.view(),
                            *call,
                            after.lease,
                            backoff,
                            after.now_sec,
                            result,
                            lookup,
                        )?;
                        self.execute_commit(ctx, &commit).await?;
                    }
                }
            }
        }

        Ok(WorkerRunOutcome::Executed {
            job_id: orch.job_id,
            kind,
        })
    }

    async fn execute_commit(
        &self,
        ctx: &TenantContext,
        commit: &PaymentCommit,
    ) -> Result<(), WorkerError> {
        self.repo
            .execute_payment_commit(
                ctx,
                commit,
                &self.config.load,
                build_test_journal,
                &self.ledger,
                &self.outbox,
            )
            .await?;
        Ok(())
    }
}

fn build_test_journal(credit: &CreditPosting, event: EconomicEventIdentity) -> JournalEntryInput {
    let amount = credit.claim().amount;
    JournalEntryInput {
        journal_id: JournalId::new(event.event_id.as_uuid()),
        tenant: credit.claim().payment.tenant,
        source_event: event,
        lines: vec![
            JournalLineInput {
                account_id: AccountId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
                direction: JournalDirection::Debit,
                amount,
            },
            JournalLineInput {
                account_id: AccountId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]),
                direction: JournalDirection::Credit,
                amount,
            },
        ],
    }
}
