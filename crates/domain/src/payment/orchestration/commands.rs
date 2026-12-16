use std::{collections::BTreeSet, num::NonZeroU64};

use crate::{
    AttemptId, AttemptStatus, EconomicEventId, EconomicEventIdentity, EconomicEventKind,
    EvidenceNamespace, IntentId, IntentStatus, JournalDirection, JournalEntryInput, OperationId,
    TenantContext,
};

use super::super::{
    OrderTransition,
    evidence::{EvidenceError, VerifiedFinalInquiry},
    recovery::{CreditClaim, RecoveryReview},
};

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
        if event_id.as_uuid().is_nil() || template_version == 0 {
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
        if self.economic_event(event_id, template_version) != Some(journal.source_event)
            || journal.validate().is_err()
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
        let amount = self.claim.amount;
        let debits = journal.lines.iter().try_fold(0_i128, |total, line| {
            if line.amount.currency() != amount.currency() {
                return None;
            }
            match line.direction {
                JournalDirection::Debit => {
                    total.checked_add(i128::from(line.amount.amount_minor()))
                }
                JournalDirection::Credit => Some(total),
            }
        });
        debits == Some(i128::from(amount.amount_minor()))
    }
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
    pub job: JobUpdate,
}
