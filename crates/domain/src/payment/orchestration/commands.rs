use std::{collections::BTreeSet, num::NonZeroU64};

use crate::{
    AttemptId, AttemptStatus, EconomicEventId, EconomicEventIdentity, EconomicEventKind,
    EvidenceNamespace, IntentId, IntentStatus, JournalDirection, JournalEntryInput,
    NormalizedOutcome, OperationId, OrderStatus, TenantContext, Uuid,
};

use super::super::{
    OrderTransition,
    evidence::{EvidenceError, VerifiedFinalInquiry},
    recovery::{CreditClaim, RecoveryReview},
};
use super::{PaymentOperation, PaymentView, RetiredPaymentAttempt};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobKind {
    Initiate,
    RetryInitiation,
    Inquiry,
    /// Inbox/manual trigger for a fresh inquiry, including after terminal state.
    ReviewInquiry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct JobKey {
    pub tenant: TenantContext,
    pub attempt_id: AttemptId,
    pub operation_id: OperationId,
    pub kind: JobKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseFence {
    pub job: JobKey,
    /// Database job row ID, which distinguishes a replacement row with a restarted token.
    pub job_id: Uuid,
    pub generation: NonZeroU64,
}

/// Supplied from the locked durable job row. A new lease keeps the first send marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobLease {
    pub fence: LeaseFence,
    pub expires_at: u64,
    pub send_started: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionStep {
    pub expected: u64,
    pub next: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitGuard {
    pub lease: LeaseFence,
    pub intent_id: IntentId,
    pub version: VersionStep,
    /// The database clock must be strictly before this deadline for a send marker.
    pub send_deadline: Option<u64>,
    /// An on-time capture must be replanned if expiry wins before commit.
    pub capture_deadline: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobUpdate {
    /// Commit this marker before any external initiation call.
    RecordSend,
    Finish,
    /// Finish the current job and enqueue the next in this transaction.
    ReplaceWith {
        key: JobKey,
        at: u64,
    },
    DeferUntil(u64),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InquiryProgress {
    pub completed: u32,
    pub last_completed_at: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InquiryIssue {
    Transport,
    Pending,
    Rejected(EvidenceError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InquiryUpdate {
    pub progress: InquiryProgress,
    pub issue: InquiryIssue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaymentNotice {
    Processing,
    Paid,
    Failed,
    ReviewOpened,
}

/// The persistence adapter assigns its existing OutboxEventId once per key. Retries reuse it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PaymentOutbox {
    pub tenant: TenantContext,
    pub intent_id: IntentId,
    pub version: u64,
    pub notice: PaymentNotice,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewReason {
    InquiryExhausted,
    ContradictoryInquiry(RecoveryReview),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreditDisposition {
    Captured { eligible_for_fulfilment: bool },
    Excess,
    Unexpected,
}

/// Exact business key for a provider credit, independent of evidence, worker and retry IDs.
/// Uniqueness spans tenants in this provider/account/mode namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CreditKey<'a> {
    pub namespace: &'a EvidenceNamespace,
    pub provider_credit_id: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreditPosting {
    pub(super) claim: CreditClaim,
    pub(super) disposition: CreditDisposition,
}

impl CreditPosting {
    pub fn claim(&self) -> &CreditClaim {
        &self.claim
    }

    pub fn key(&self) -> CreditKey<'_> {
        CreditKey {
            namespace: &self.claim.namespace,
            provider_credit_id: &self.claim.provider_credit_id,
        }
    }

    pub const fn disposition(&self) -> CreditDisposition {
        self.disposition
    }

    /// Use the durable ID and template version bound once to this credit key. Store the mapping
    /// with the claim. A replay, template rollout or new evidence envelope cannot rebind it.
    pub fn economic_event(
        &self,
        event_id: EconomicEventId,
        template_version: u32,
    ) -> Option<EconomicEventIdentity> {
        if event_id.as_uuid().is_nil()
            || event_id.as_uuid() == self.claim.payment.operation_id.as_uuid()
            || template_version == 0
            || i32::try_from(template_version).is_err()
        {
            return None;
        }
        let tenant = self.claim.payment.tenant;
        let kind = match self.disposition {
            CreditDisposition::Captured { .. } => EconomicEventKind::PaymentCaptured,
            CreditDisposition::Excess | CreditDisposition::Unexpected => {
                EconomicEventKind::PaymentExcessCredit
            }
        };
        Some(EconomicEventIdentity {
            event_id,
            tenant_id: tenant.tenant_id(),
            mode: tenant.mode(),
            kind,
            template_version,
        })
    }

    /// Finance owns account selection. Validate the entire posting before committing the credit.
    pub fn accepts_journal(
        &self,
        event_id: EconomicEventId,
        template_version: u32,
        journal: &JournalEntryInput,
    ) -> bool {
        self.economic_event(event_id, template_version) == Some(journal.source_event)
            && journal_matches(self.claim.amount, journal)
    }
}

pub(in crate::payment) fn journal_matches(
    amount: crate::Money,
    journal: &JournalEntryInput,
) -> bool {
    if journal.validate().is_err()
        || journal.journal_id.as_uuid().is_nil()
        || journal
            .lines
            .iter()
            .any(|line| line.account_id.as_uuid().is_nil())
    {
        return false;
    }
    let debit_accounts: BTreeSet<_> = journal
        .lines
        .iter()
        .filter(|line| line.direction == JournalDirection::Debit)
        .map(|line| line.account_id)
        .collect();
    if journal.lines.iter().any(|line| {
        line.direction == JournalDirection::Credit && debit_accounts.contains(&line.account_id)
    }) {
        return false;
    }
    let debits = journal.lines.iter().try_fold(0_i128, |total, line| {
        if line.amount.currency() != amount.currency() {
            return None;
        }
        match line.direction {
            JournalDirection::Debit => total.checked_add(i128::from(line.amount.amount_minor())),
            JournalDirection::Credit => Some(total),
        }
    });
    debits == Some(i128::from(amount.amount_minor()))
}

/// A single atomic transaction command. Validate the lease generation/expiry and aggregate
/// version again in storage. Apply the state, verified evidence, claim, journal, outbox, audit,
/// inquiry progress and job update together. Failed claims/CAS rolls back every effect.
#[derive(Debug, PartialEq, Eq)]
pub struct PaymentCommit {
    pub guard: CommitGuard,
    pub attempt: Option<AttemptStatus>,
    pub intent: Option<IntentStatus>,
    pub order: Option<OrderTransition>,
    pub evidence: Option<Box<VerifiedFinalInquiry>>,
    pub credit: Option<CreditPosting>,
    pub review: Option<ReviewReason>,
    pub outbox: Option<PaymentOutbox>,
    pub inquiry: Option<InquiryUpdate>,
    pub hold_collection: bool,
    pub failure: Option<FailureProof>,
    pub job: JobUpdate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureProof {
    ProvenUnsent,
    VerifiedNoCredit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitError {
    Guard,
    Job,
    Evidence,
    Credit,
    Outbox,
    Ledger,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreditBinding<'a> {
    pub key: CreditKey<'a>,
    pub event: EconomicEventIdentity,
}

pub(super) fn valid_credit_identity(claim: &CreditClaim, event: EconomicEventIdentity) -> bool {
    let tenant = claim.payment.tenant;
    !event.event_id.as_uuid().is_nil()
        && event.event_id.as_uuid() != claim.payment.operation_id.as_uuid()
        && event.tenant_id == tenant.tenant_id()
        && event.mode == tenant.mode()
        && matches!(
            event.kind,
            EconomicEventKind::PaymentCaptured | EconomicEventKind::PaymentExcessCredit
        )
        && event.template_version > 0
        && i32::try_from(event.template_version).is_ok()
}

impl CommitGuard {
    /// The transaction also compares the locked job row and verifies that its lease is unexpired.
    pub fn permits_at(self, now: u64) -> bool {
        self.send_deadline.is_none_or(|deadline| now < deadline)
            && self.capture_deadline.is_none_or(|deadline| now < deadline)
    }
}

impl PaymentCommit {
    /// Persist this proof along with the failed attempt and its audit.
    pub fn retirement(
        &self,
        operation: &PaymentOperation,
    ) -> Result<Option<RetiredPaymentAttempt>, CommitError> {
        self.validate_for(operation)?;
        Ok(self.failure.map(|proof| RetiredPaymentAttempt {
            tenant: operation.initiation.tenant,
            intent_id: operation.intent_id,
            order_id: operation.initiation.order_id,
            attempt_id: operation.initiation.attempt_id,
            operation_id: operation.initiation.operation_id,
            provider_key: operation.route().chosen().provider_key.clone(),
            proof,
        }))
    }

    /// Run in the transaction using the locked aggregate, current leased job and database clock.
    pub fn validate_against(
        &self,
        view: PaymentView<'_>,
        current: JobLease,
        now: u64,
    ) -> Result<(), CommitError> {
        self.validate_for(view.operation)?;
        let guard = self.guard;
        if guard.lease != current.fence
            || guard.version.expected != view.version
            || now >= current.expires_at
            || !guard.permits_at(now)
            || [guard.send_deadline, guard.capture_deadline]
                .into_iter()
                .flatten()
                .any(|deadline| deadline != view.order.expires_at)
        {
            return Err(CommitError::Guard);
        }
        if self.job == JobUpdate::RecordSend
            && (current.send_started
                || view.collection_held
                || view.active_attempt != Some(current.fence.job.attempt_id)
                || view.intent != IntentStatus::Processing
                || view.order.at(now) != OrderStatus::Open
                || !super::super::all_attempts_retired(view.other_attempts)
                || view.attempt
                    != if current.fence.job.kind == JobKind::Initiate {
                        AttemptStatus::Created
                    } else {
                        AttemptStatus::Dispatched
                    })
        {
            return Err(CommitError::Job);
        }
        if self
            .evidence
            .as_ref()
            .is_some_and(|evidence| !evidence.fresh_at(now))
        {
            return Err(CommitError::Evidence);
        }
        if self.credit.as_ref().is_some_and(|posting| {
            matches!(posting.disposition(), CreditDisposition::Captured { .. })
        }) {
            let current_order = view.order.at(now);
            let late_credit = current_order == OrderStatus::Expired;
            let eligible_for_fulfilment = !late_credit || view.fulfill_late;
            let next = if eligible_for_fulfilment {
                OrderStatus::Closed
            } else {
                OrderStatus::Expired
            };
            if current_order == OrderStatus::Closed
                || view.collection_held
                || self.order != Some(OrderTransition { next, late_credit })
                || view.active_attempt != Some(current.fence.job.attempt_id)
                || !super::super::is_collecting(view.intent)
            {
                return Err(CommitError::Credit);
            }
        }
        Ok(())
    }

    /// Validate the complete plan against the locked operation before writing any effects.
    pub fn validate_for(&self, operation: &PaymentOperation) -> Result<(), CommitError> {
        let guard = self.guard;
        let job = guard.lease.job;
        if guard.intent_id != operation.intent_id
            || guard.lease.job_id.is_nil()
            || i64::try_from(guard.lease.generation.get()).map_or(true, |token| token == i64::MAX)
            || job != operation.job(job.kind)
            || guard.version.expected.checked_add(1) != Some(guard.version.next)
            || i64::try_from(guard.version.next).is_err()
        {
            return Err(CommitError::Guard);
        }
        let is_send = self.job == JobUpdate::RecordSend;
        if is_send != guard.send_deadline.is_some()
            || (is_send && !matches!(job.kind, JobKind::Initiate | JobKind::RetryInitiation))
            || (is_send
                && (self.attempt
                    != (job.kind == JobKind::Initiate).then_some(AttemptStatus::Dispatched)
                    || self.intent.is_some()
                    || self.order.is_some()
                    || self.evidence.is_some()
                    || self.inquiry.is_some()
                    || self.hold_collection
                    || self.review.is_some()))
            || (matches!(self.job, JobUpdate::ReplaceWith {key, ..}
                if key != operation.job(key.kind)
                    || !matches!(key.kind, JobKind::RetryInitiation | JobKind::Inquiry)
                    || !matches!(job.kind, JobKind::Initiate | JobKind::RetryInitiation)
                    || (key.kind == JobKind::RetryInitiation && job.kind != JobKind::Initiate)))
            || (matches!(self.job, JobUpdate::DeferUntil(_))
                && !matches!(job.kind, JobKind::Inquiry | JobKind::ReviewInquiry))
        {
            return Err(CommitError::Job);
        }

        let evidence = self.evidence.as_deref();
        if evidence.is_some_and(|verified| {
            !verified.matches_expected(operation.expected())
                || self.job != JobUpdate::Finish
                || !matches!(job.kind, JobKind::Inquiry | JobKind::ReviewInquiry)
        }) {
            return Err(CommitError::Evidence);
        }
        match self.failure {
            Some(FailureProof::VerifiedNoCredit)
                if !evidence.is_some_and(|e| e.evidence().outcome == NormalizedOutcome::Failed) =>
            {
                return Err(CommitError::Evidence);
            }
            Some(FailureProof::ProvenUnsent)
                if evidence.is_some() || job.kind != JobKind::Initiate =>
            {
                return Err(CommitError::Evidence);
            }
            _ => {}
        }
        let contradictory = matches!(self.review, Some(ReviewReason::ContradictoryInquiry(_)));
        if contradictory && evidence.is_none()
            || (evidence.is_some()
                && !contradictory
                && self.credit.is_none()
                && self.failure != Some(FailureProof::VerifiedNoCredit))
            || (self.failure.is_some() && (self.job != JobUpdate::Finish || self.review.is_some()))
            || (self.credit.is_none()
                && self.order.is_some_and(|order| {
                    order.next != OrderStatus::Expired
                        || order.late_credit
                        || self.failure != Some(FailureProof::ProvenUnsent)
                }))
        {
            return Err(CommitError::Evidence);
        }

        if self.failure.is_some() != (self.intent == Some(IntentStatus::Failed))
            || self.failure.is_some() != (self.attempt == Some(AttemptStatus::Failed))
        {
            return Err(CommitError::Evidence);
        }

        let notice = if let Some(posting) = &self.credit {
            let e = evidence.ok_or(CommitError::Evidence)?;
            let claim = posting.claim();
            if e.evidence().outcome != NormalizedOutcome::Succeeded
                || claim.payment != *e.payment()
                || claim.namespace != e.evidence().namespace
                || claim.provider_credit_id != e.evidence().provider_credit_id
                || claim.amount != e.evidence().amount
                || self.failure.is_some()
                || self.review.is_some()
            {
                return Err(CommitError::Credit);
            }
            match posting.disposition() {
                CreditDisposition::Captured {
                    eligible_for_fulfilment,
                } => {
                    let order = self.order.ok_or(CommitError::Credit)?;
                    if self.intent != Some(IntentStatus::Paid)
                        || self.attempt != Some(AttemptStatus::Succeeded)
                        || eligible_for_fulfilment != (order.next == OrderStatus::Closed)
                        || (!eligible_for_fulfilment
                            && (order.next != OrderStatus::Expired || !order.late_credit))
                        || guard.capture_deadline.is_some() == order.late_credit
                        || self.hold_collection
                    {
                        return Err(CommitError::Credit);
                    }
                    if eligible_for_fulfilment {
                        PaymentNotice::Paid
                    } else {
                        PaymentNotice::ReviewOpened
                    }
                }
                CreditDisposition::Excess | CreditDisposition::Unexpected => {
                    if self.intent.is_some()
                        || self.order.is_some()
                        || guard.capture_deadline.is_some()
                        || self.hold_collection
                            != (posting.disposition() == CreditDisposition::Unexpected)
                        || (posting.disposition() == CreditDisposition::Unexpected
                            && self.attempt.is_some())
                        || self
                            .attempt
                            .is_some_and(|status| status != AttemptStatus::Succeeded)
                    {
                        return Err(CommitError::Credit);
                    }
                    PaymentNotice::ReviewOpened
                }
            }
        } else {
            if self.intent == Some(IntentStatus::Paid)
                || self.attempt == Some(AttemptStatus::Succeeded)
                || guard.capture_deadline.is_some()
                || self.hold_collection
                    != (self.review
                        == Some(ReviewReason::ContradictoryInquiry(
                            RecoveryReview::CreditOwnedElsewhere,
                        )))
            {
                return Err(CommitError::Credit);
            }
            let expected = if self.failure.is_some() {
                Some(PaymentNotice::Failed)
            } else if self.review.is_some() {
                Some(PaymentNotice::ReviewOpened)
            } else {
                None
            };
            return self.check_outbox(operation, expected);
        };
        self.check_outbox(operation, Some(notice))
    }

    fn check_outbox(
        &self,
        operation: &PaymentOperation,
        notice: Option<PaymentNotice>,
    ) -> Result<(), CommitError> {
        if self.outbox == notice.map(|notice| operation.outbox(self.guard.version.next, notice)) {
            Ok(())
        } else {
            Err(CommitError::Outbox)
        }
    }

    /// Called in the same transaction after locking/creating the immutable credit-event binding.
    pub fn validate_ledger(
        &self,
        binding: CreditBinding<'_>,
        journal: &JournalEntryInput,
    ) -> Result<(), CommitError> {
        let posting = self.credit.as_ref().ok_or(CommitError::Credit)?;
        let event = binding.event;
        if binding.key != posting.key()
            || journal.source_event != event
            || !posting.accepts_journal(event.event_id, event.template_version, journal)
        {
            return Err(CommitError::Ledger);
        }
        Ok(())
    }
}
