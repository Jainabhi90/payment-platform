use crate::{
    AttemptId, AttemptStatus, EvidenceNamespace, IntentStatus, Money, NormalizedOutcome,
    OperationId, OrderStatus,
};

use super::evidence::{ExpectedInquiry, PaymentIdentity, VerifiedFinalInquiry};
use super::routing::RouteDecision;
use super::{
    IntentEvent, OrderEvent, OrderTransition, OrderWindow, all_attempts_retired, is_collecting,
    resolve_verified_attempt, transition_intent, transition_order,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectionAction {
    NoCredit,
    CustomerAction,
    RetrySameOperation,
    InquiryOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RejectionRule<'a> {
    pub code: &'a str,
    pub action: RejectionAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RejectionPolicy<'a> {
    pub version: &'a str,
    pub rules: &'a [RejectionRule<'a>],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchFailure<'a> {
    /// Recovery can prove there was no external send.
    ProvenUnsent,
    /// Includes timeouts, lost responses and unverified provider claims.
    Ambiguous,
    /// Only an authenticated response matched to the frozen provider and operation.
    AuthenticatedRejection(&'a str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchDecision {
    Stop,
    InquireOriginal,
    AwaitCustomer,
    RetrySameOperation,
    RetireUnsent,
    RetireNoCredit,
}

#[derive(Debug, Clone, Copy)]
pub struct DispatchTarget<'a> {
    pub attempt_id: AttemptId,
    pub operation_id: OperationId,
    pub attempt: AttemptStatus,
    pub intent: IntentStatus,
    pub order: OrderWindow,
    pub now: u64,
    pub other_attempts: &'a [AttemptStatus],
}

/// Rules are the versioned error table for the frozen route. Unknown and ambiguous codes
/// authorize inquiry of that route's original operation. Retire before considering a new route.
pub fn classify_dispatch_failure(
    target: DispatchTarget<'_>,
    route: &RouteDecision,
    policy: RejectionPolicy<'_>,
    failure: DispatchFailure<'_>,
) -> DispatchDecision {
    use AttemptStatus as S;
    use DispatchDecision as D;

    let request = route.request();
    if request.attempt_id != target.attempt_id || request.operation_id != target.operation_id {
        return D::Stop;
    }
    let can_send = target.order.at(target.now) == OrderStatus::Open
        && target.intent == IntentStatus::Processing
        && all_attempts_retired(target.other_attempts);
    match (target.attempt, failure) {
        (S::Pending | S::Unknown, _) => D::InquireOriginal,
        (S::Created | S::Dispatched, DispatchFailure::ProvenUnsent) if can_send => {
            D::RetrySameOperation
        }
        (S::Created | S::Dispatched, DispatchFailure::ProvenUnsent) => D::RetireUnsent,
        (S::Dispatched, DispatchFailure::AuthenticatedRejection(code))
            if !code.is_empty() && policy.version == route.policy().version =>
        {
            let mut matches = policy.rules.iter().filter(|rule| rule.code == code);
            match (matches.next(), matches.next()) {
                (Some(rule), None) => match rule.action {
                    RejectionAction::NoCredit => D::RetireNoCredit,
                    RejectionAction::CustomerAction if can_send => D::AwaitCustomer,
                    RejectionAction::RetrySameOperation
                        if can_send && route.chosen().idempotent_initiation =>
                    {
                        D::RetrySameOperation
                    }
                    _ => D::InquireOriginal,
                },
                _ => D::InquireOriginal,
            }
        }
        (S::Dispatched, _) => D::InquireOriginal,
        (S::Created | S::Failed | S::Succeeded, _) => D::Stop,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InquiryBackoff {
    initial_delay: u64,
    max_delay: u64,
    max_inquiries: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InquirySchedule {
    Stop,
    InquireOriginal,
    WaitUntil(u64),
    Escalate,
}

impl InquiryBackoff {
    /// Delays are in seconds and the first inquiry is immediate.
    pub fn new(initial_delay: u64, max_delay: u64, max_inquiries: u32) -> Option<Self> {
        (initial_delay > 0 && initial_delay <= max_delay && max_inquiries > 0).then_some(Self {
            initial_delay,
            max_delay,
            max_inquiries,
        })
    }

    /// Count each completed inquiry, including unsuccessful network calls. Persist the count
    /// and timestamp together. Exhaustion requests review while leaving the attempt unresolved.
    pub fn schedule(
        self,
        attempt: AttemptStatus,
        completed: u32,
        last_completed_at: Option<u64>,
        now: u64,
    ) -> InquirySchedule {
        use InquirySchedule as D;

        if !matches!(
            attempt,
            AttemptStatus::Dispatched | AttemptStatus::Pending | AttemptStatus::Unknown
        ) {
            return D::Stop;
        }
        self.schedule_unresolved(completed, last_completed_at, now)
    }

    pub(super) fn schedule_unresolved(
        self,
        completed: u32,
        last_completed_at: Option<u64>,
        now: u64,
    ) -> InquirySchedule {
        use InquirySchedule as D;
        if completed >= self.max_inquiries {
            return D::Escalate;
        }
        match (completed, last_completed_at) {
            (0, None) => D::InquireOriginal,
            (1.., Some(last)) if last <= now => {
                let factor = 2_u64.checked_pow(completed - 1).unwrap_or(u64::MAX);
                let delay = self
                    .initial_delay
                    .saturating_mul(factor)
                    .min(self.max_delay);
                let Some(due) = last.checked_add(delay) else {
                    return D::Escalate;
                };
                if now >= due {
                    D::InquireOriginal
                } else {
                    D::WaitUntil(due)
                }
            }
            _ => D::Escalate,
        }
    }
}

/// Repository uniqueness key is (namespace, provider_credit_id), across all tenants.
/// Store the owner separately so a replay cannot masquerade as a credit for another order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreditClaim {
    pub namespace: EvidenceNamespace,
    pub provider_credit_id: String,
    pub payment: PaymentIdentity,
    pub amount: Money,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryReview {
    EvidenceTargetChanged,
    ClaimLookupMismatch,
    CreditOwnedElsewhere,
    ContradictoryFailure,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolution {
    NoChange,
    Failed,
    Captured {
        claim: CreditClaim,
        order: OrderTransition,
    },
    ExcessCredit {
        claim: CreditClaim,
        mark_attempt_succeeded: bool,
    },
    UnexpectedCredit {
        claim: CreditClaim,
    },
    Review(RecoveryReview),
}

#[derive(Debug, Clone, Copy)]
pub struct RecoveryTarget<'a> {
    pub expected: &'a ExpectedInquiry,
    pub attempt: AttemptStatus,
    pub active_attempt: Option<AttemptId>,
    pub intent: IntentStatus,
    pub order: OrderWindow,
    pub now: u64,
    pub fulfill_late: bool,
}

/// Apply while holding the intent lock. Query existing_claim by the verified namespace and credit
/// ID. Persist the returned decision, claim, journal, audit and outbox atomically. A conflicting
/// unique-key insert must reload the claim and re-evaluate this decision.
pub fn resolve_inquiry(
    target: RecoveryTarget<'_>,
    inquiry: &VerifiedFinalInquiry,
    existing_claim: Option<&CreditClaim>,
) -> Resolution {
    use AttemptStatus as S;
    use RecoveryReview as R;

    let evidence = inquiry.evidence();
    let payment = inquiry.payment();
    if !inquiry.matches_expected(target.expected) {
        return Resolution::Review(R::EvidenceTargetChanged);
    }

    let active = target.active_attempt == Some(payment.attempt_id) && is_collecting(target.intent);
    if evidence.outcome == NormalizedOutcome::Failed {
        if target.attempt == S::Failed {
            return Resolution::NoChange;
        }
        if active
            && let Ok(attempt) = resolve_verified_attempt(target.attempt, S::Failed)
            && transition_intent(target.intent, IntentEvent::AttemptResolved(attempt)).is_ok()
        {
            return Resolution::Failed;
        }
        return Resolution::Review(R::ContradictoryFailure);
    }

    let claim = CreditClaim {
        namespace: evidence.namespace.clone(),
        provider_credit_id: evidence.provider_credit_id.clone(),
        payment: payment.clone(),
        amount: evidence.amount,
    };
    if let Some(existing) = existing_claim {
        return if existing.namespace != claim.namespace
            || existing.provider_credit_id != claim.provider_credit_id
        {
            Resolution::Review(R::ClaimLookupMismatch)
        } else if *existing == claim {
            Resolution::NoChange
        } else {
            Resolution::Review(R::CreditOwnedElsewhere)
        };
    }

    let attempt = resolve_verified_attempt(target.attempt, S::Succeeded);
    if target.intent == IntentStatus::Paid {
        return Resolution::ExcessCredit {
            claim,
            mark_attempt_succeeded: attempt.is_ok(),
        };
    }
    if active
        && let Ok(attempt) = attempt
        && let Ok(order) = transition_order(
            target.order,
            target.now,
            OrderEvent::CreditConfirmed {
                attempt,
                fulfill_late: target.fulfill_late,
            },
        )
        && transition_intent(target.intent, IntentEvent::AttemptResolved(attempt)).is_ok()
    {
        return Resolution::Captured { claim, order };
    }
    Resolution::UnexpectedCredit { claim }
}
