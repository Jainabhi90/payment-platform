//! Payment orchestration produces transaction commands and provider calls. It performs no I/O.

mod commands;
pub use commands::*;

use crate::{
    AttemptId, AttemptStatus as A, EconomicEventIdentity, InitiatePaymentCmd, InquirePaymentQuery,
    IntentId, IntentStatus as I, Money, NormalizedOutcome, NormalizedProviderResponse, OperationId,
    OrderId, OrderStatus, TenantContext,
};

use super::{
    AttemptEvent, IntentEvent, OrderEvent, OrderWindow,
    evidence::{EvidenceError, ExpectedInquiry, InquiryObservation, VerifiedFinalInquiry},
    recovery::{
        CreditClaim, DispatchDecision, DispatchFailure, DispatchTarget, InquiryBackoff,
        InquirySchedule, RecoveryTarget, RejectionPolicy, Resolution, classify_dispatch_failure,
        resolve_inquiry,
    },
    routing::{
        ProviderCandidate, RouteDecision, RouteError, RouteHistory, RoutePolicy, RouteRequest,
        canonical_identity, select_route_from,
    },
    transition_attempt, transition_intent, transition_order,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrchestrationError {
    ScopeMismatch,
    InvalidInitiation,
    Route(RouteError),
    InvalidState,
    InvalidJob,
    StaleLease,
    StaleOperation,
    VersionExhausted,
    MissingCreditLookup,
    InvalidCreditBinding,
    CollectionHeld,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitiationDetails {
    pub order_reference: String,
    pub beneficiary: String,
    pub source: String,
    pub key_id: String,
    pub idempotency_key: String,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaymentOperation {
    intent_id: IntentId,
    route: RouteDecision,
    expected: ExpectedInquiry,
    initiation: InitiatePaymentCmd,
}

impl PaymentOperation {
    /// Rebuild from the stored route and original initiation details. Never re-rank a live operation.
    pub fn from_frozen(
        intent_id: IntentId,
        route: RouteDecision,
        details: InitiationDetails,
    ) -> Result<Self, OrchestrationError> {
        if details.timeout_ms == 0
            || [
                &details.idempotency_key,
                &details.order_reference,
                &details.beneficiary,
                &details.source,
                &details.key_id,
            ]
            .iter()
            .any(|value| value.trim().is_empty())
        {
            return Err(OrchestrationError::InvalidInitiation);
        }
        let request = route.request();
        if !request.tenant.is_test()
            || request.amount.is_zero()
            || !canonical_identity(&route.chosen().provider_key)
            || !canonical_identity(&route.chosen().account_ref)
        {
            return Err(OrchestrationError::ScopeMismatch);
        }
        let expected = route.expected_inquiry(
            details.order_reference.clone(),
            details.beneficiary,
            details.source,
            details.key_id,
        );
        let initiation = InitiatePaymentCmd {
            tenant: request.tenant,
            order_id: request.order_id,
            attempt_id: request.attempt_id,
            operation_id: request.operation_id,
            idempotency_key: details.idempotency_key,
            amount: request.amount,
            order_ref: details.order_reference,
            timeout_ms: details.timeout_ms,
        };
        Ok(Self {
            intent_id,
            route,
            expected,
            initiation,
        })
    }

    pub fn route(&self) -> &RouteDecision {
        &self.route
    }

    pub fn expected(&self) -> &ExpectedInquiry {
        &self.expected
    }

    pub fn initiation(&self) -> &InitiatePaymentCmd {
        &self.initiation
    }

    pub fn job(&self, kind: JobKind) -> JobKey {
        JobKey {
            tenant: self.initiation.tenant,
            attempt_id: self.initiation.attempt_id,
            operation_id: self.initiation.operation_id,
            kind,
        }
    }

    fn outbox(&self, version: u64, notice: PaymentNotice) -> PaymentOutbox {
        PaymentOutbox {
            tenant: self.initiation.tenant,
            intent_id: self.intent_id,
            version,
            notice,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ReservationTarget<'a> {
    pub tenant: TenantContext,
    pub order_id: OrderId,
    pub intent_id: IntentId,
    pub amount: Money,
    pub version: u64,
    pub collection_held: bool,
    pub history: RouteHistory<'a>,
}

/// Persist in one transaction with idempotency reservation, then release to the worker.
/// The application returns an existing reservation on a matching client replay.
#[derive(Debug, PartialEq, Eq)]
pub struct Reservation {
    pub operation: PaymentOperation,
    pub version: VersionStep,
    pub intent: I,
    pub attempt: A,
    pub job: JobKey,
    pub outbox: PaymentOutbox,
}

pub fn reserve_payment(
    target: ReservationTarget<'_>,
    request: RouteRequest,
    details: InitiationDetails,
    policy: &RoutePolicy,
    candidates: &[ProviderCandidate],
    now: u64,
) -> Result<Reservation, OrchestrationError> {
    let (version, route) = plan_route(target, request, policy, candidates.iter(), now)?;
    reservation_from_route(target.intent_id, version, route, details)
}

fn plan_route<'a>(
    target: ReservationTarget<'_>,
    request: RouteRequest,
    policy: &RoutePolicy,
    candidates: impl IntoIterator<Item = &'a ProviderCandidate>,
    now: u64,
) -> Result<(VersionStep, RouteDecision), OrchestrationError> {
    if target.tenant != request.tenant
        || target.order_id != request.order_id
        || target.amount != request.amount
    {
        return Err(OrchestrationError::ScopeMismatch);
    }
    if target.collection_held {
        return Err(OrchestrationError::CollectionHeld);
    }
    let version = version_step(target.version)?;
    let route = select_route_from(request, policy, target.history, candidates, now)
        .map_err(OrchestrationError::Route)?;
    Ok((version, route))
}

fn reservation_from_route(
    intent_id: IntentId,
    version: VersionStep,
    route: RouteDecision,
    details: InitiationDetails,
) -> Result<Reservation, OrchestrationError> {
    let operation = PaymentOperation::from_frozen(intent_id, route, details)?;
    Ok(Reservation {
        job: operation.job(JobKind::Initiate),
        outbox: operation.outbox(version.next, PaymentNotice::Processing),
        operation,
        version,
        intent: I::Processing,
        attempt: A::Created,
    })
}

#[derive(Debug, Clone, Copy)]
pub struct PaymentProvider<'a> {
    pub candidate: &'a ProviderCandidate,
    pub inquiry_source: &'a str,
    pub inquiry_key_id: &'a str,
}

/// Read the proof recorded by the same transaction that retired the attempt.
/// There is no equivalent proof for transport errors, pending or UNKNOWN.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetiredPaymentAttempt {
    pub tenant: TenantContext,
    pub intent_id: IntentId,
    pub order_id: OrderId,
    pub attempt_id: AttemptId,
    pub operation_id: OperationId,
    pub provider_key: String,
    pub proof: FailureProof,
}

#[derive(Debug, Clone, Copy)]
pub struct MultiProviderTarget<'a> {
    pub reservation: ReservationTarget<'a>,
    pub retirements: &'a [RetiredPaymentAttempt],
}

#[derive(Debug)]
pub struct PaymentInitiation {
    pub order_reference: String,
    pub beneficiary: String,
    pub timeout_ms: u64,
}

/// V1 entry point. Read complete attempt history and retirement proofs under the intent lock.
/// Client idempotency is resolved in persistence. The returned provider key is specific to the
/// new operation and remains identical on every send of that operation.
pub fn reserve_multi_provider_payment(
    target: MultiProviderTarget<'_>,
    request: RouteRequest,
    details: PaymentInitiation,
    policy: &RoutePolicy,
    providers: &[PaymentProvider<'_>],
    now: u64,
) -> Result<Reservation, OrchestrationError> {
    let snapshot = target.reservation;
    if target.retirements.len() != snapshot.history.prior.len()
        || snapshot.history.prior.iter().any(|prior| {
            let mut matching = target.retirements.iter().filter(|record| {
                record.tenant == snapshot.tenant
                    && record.order_id == snapshot.order_id
                    && record.intent_id == snapshot.intent_id
                    && record.attempt_id == prior.attempt_id
                    && record.operation_id == prior.operation_id
                    && record.provider_key == prior.provider_key
            });
            matching.next().is_none()
                || matching.next().is_some()
                || snapshot
                    .history
                    .prior
                    .iter()
                    .filter(|other| {
                        other.attempt_id == prior.attempt_id
                            || other.operation_id == prior.operation_id
                    })
                    .count()
                    != 1
        })
    {
        return Err(OrchestrationError::Route(RouteError::StartBlocked));
    }
    let configured = || {
        providers.iter().filter(|provider| {
            !provider.inquiry_source.trim().is_empty() && !provider.inquiry_key_id.trim().is_empty()
        })
    };
    let (version, route) = plan_route(
        snapshot,
        request,
        policy,
        configured().map(|p| p.candidate),
        now,
    )?;
    // Match the exact eligible account by candidate identity. If configuration contains a second
    // authority for the selected tenant/provider/account, fail closed instead of picking by order.
    let mut authorities = configured().filter(|p| {
        p.candidate.tenant == request.tenant
            && p.candidate.enabled
            && p.candidate.capabilities.provider_key == route.chosen().provider_key
            && p.candidate.account_ref == route.chosen().account_ref
    });
    let provider = authorities
        .next()
        .ok_or(OrchestrationError::InvalidInitiation)?;
    if authorities.next().is_some() {
        return Err(OrchestrationError::Route(RouteError::DuplicateProvider));
    }
    reservation_from_route(
        snapshot.intent_id,
        version,
        route,
        InitiationDetails {
            order_reference: details.order_reference,
            beneficiary: details.beneficiary,
            source: provider.inquiry_source.into(),
            key_id: provider.inquiry_key_id.into(),
            idempotency_key: format!("op:{}", request.operation_id),
            timeout_ms: details.timeout_ms,
        },
    )
}

/// Scoped aggregate and job-local inquiry progress loaded under the same transaction lock.
#[derive(Debug, Clone, Copy)]
pub struct PaymentView<'a> {
    pub operation: &'a PaymentOperation,
    pub version: u64,
    pub order: OrderWindow,
    pub intent: I,
    pub attempt: A,
    pub active_attempt: Option<AttemptId>,
    pub other_attempts: &'a [A],
    pub fulfill_late: bool,
    pub collection_held: bool,
    pub inquiry: InquiryProgress,
}

#[derive(Debug, PartialEq, Eq)]
struct Ticket {
    fence: LeaseFence,
    operation: PaymentOperation,
    version: u64,
    issued_at: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub struct InitiationCall {
    ticket: Ticket,
    send_deadline: u64,
}

/// Only a consumed send permit can produce a completion receipt for this operation.
#[derive(Debug, PartialEq, Eq)]
pub struct InitiationReceipt(Ticket);

impl InitiationCall {
    /// After committing the marker, reload the state and consume the permit immediately before I/O.
    pub fn authorize_send(
        self,
        view: PaymentView<'_>,
        current: JobLease,
        now: u64,
    ) -> Result<(InitiatePaymentCmd, InitiationReceipt), OrchestrationError> {
        complete_call(view, &self.ticket, current, now)?;
        if !current.send_started {
            return Err(OrchestrationError::StaleLease);
        }
        if now >= self.send_deadline
            || view.order.at(now) != OrderStatus::Open
            || view.collection_held
            || view.attempt != A::Dispatched
            || view.intent != I::Processing
            || view.active_attempt != Some(self.ticket.fence.job.attempt_id)
            || !super::all_attempts_retired(view.other_attempts)
        {
            return Err(OrchestrationError::InvalidState);
        }
        let command = self.ticket.operation.initiation.clone();
        Ok((command, InitiationReceipt(self.ticket)))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum InitiationPlan {
    /// Use the provider command only after the transaction has committed the send marker.
    Send {
        before_send: Box<PaymentCommit>,
        call: Box<InitiationCall>,
    },
    Commit(Box<PaymentCommit>),
}

pub fn begin_initiation(
    view: PaymentView<'_>,
    held: LeaseFence,
    current: JobLease,
    now: u64,
) -> Result<InitiationPlan, OrchestrationError> {
    validate_lease(view, held, current, now)?;
    let kind = held.job.kind;
    if !matches!(kind, JobKind::Initiate | JobKind::RetryInitiation) {
        return Err(OrchestrationError::InvalidJob);
    }
    let active = view.active_attempt == Some(held.job.attempt_id)
        && matches!(view.intent, I::Processing | I::ActionRequired);
    if current.send_started || !active || view.collection_held {
        let command = if view.attempt == A::Dispatched {
            mark_unknown(view, held, now)?
        } else {
            commit(view, held, JobUpdate::Finish)?
        };
        return Ok(InitiationPlan::Commit(Box::new(command)));
    }

    let mut before_send = commit(view, held, JobUpdate::RecordSend)?;
    if kind == JobKind::Initiate {
        if view.attempt != A::Created {
            return Err(OrchestrationError::InvalidState);
        }
        if view.order.at(now) != OrderStatus::Open {
            // A Ready initial send has never crossed the durable send marker.
            let mut command = retire_unsent(view, held)?;
            command.order = transition_order(view.order, now, OrderEvent::Expire).ok();
            return Ok(InitiationPlan::Commit(Box::new(command)));
        }
        before_send.attempt = Some(
            transition_attempt(
                view.attempt,
                AttemptEvent::Dispatch {
                    order: view.order,
                    now,
                    intent: view.intent,
                    other_attempts: view.other_attempts,
                },
            )
            .map_err(|_| OrchestrationError::InvalidState)?
            .next(),
        );
    } else if view.attempt != A::Dispatched {
        return Err(OrchestrationError::InvalidState);
    } else if view.order.at(now) != OrderStatus::Open
        || view.intent != I::Processing
        || !super::all_attempts_retired(view.other_attempts)
    {
        return Ok(InitiationPlan::Commit(Box::new(mark_unknown(
            view, held, now,
        )?)));
    }

    before_send.guard.send_deadline = Some(view.order.expires_at);
    Ok(InitiationPlan::Send {
        call: Box::new(InitiationCall {
            send_deadline: view.order.expires_at,
            ticket: Ticket {
                fence: held,
                operation: view.operation.clone(),
                version: before_send.guard.version.next,
                issued_at: now,
            },
        }),
        before_send: Box::new(before_send),
    })
}

#[derive(Debug)]
pub enum InitiationObservation<'a> {
    ProviderResponse(&'a NormalizedProviderResponse),
    Failure(DispatchFailure<'a>),
}

pub fn finish_initiation(
    view: PaymentView<'_>,
    receipt: InitiationReceipt,
    current: JobLease,
    now: u64,
    policy: RejectionPolicy<'_>,
    observation: InitiationObservation<'_>,
) -> Result<PaymentCommit, OrchestrationError> {
    let held = complete_call(view, &receipt.0, current, now)?;
    if view.attempt != A::Dispatched
        || !current.send_started
        || view.active_attempt != Some(held.job.attempt_id)
    {
        return Err(OrchestrationError::StaleOperation);
    }
    let InitiationObservation::Failure(failure) = observation else {
        if let InitiationObservation::ProviderResponse(response) = observation
            && response.mode == held.job.tenant.mode()
            && response.outcome == NormalizedOutcome::Pending
            && !response.is_final
        {
            let mut command = commit(view, held, inquiry_job(view, now))?;
            command.attempt = Some(
                transition_attempt(view.attempt, AttemptEvent::ProviderPending)
                    .map_err(|_| OrchestrationError::InvalidState)?
                    .next(),
            );
            return Ok(command);
        }
        // Even a "success" from initiation is a hint. Only a verified inquiry can capture.
        return mark_unknown(view, held, now);
    };
    let target = DispatchTarget {
        attempt_id: held.job.attempt_id,
        operation_id: held.job.operation_id,
        attempt: view.attempt,
        intent: view.intent,
        order: view.order,
        now,
        other_attempts: view.other_attempts,
    };
    match classify_dispatch_failure(target, &view.operation.route, policy, failure) {
        DispatchDecision::RetrySameOperation
            if held.job.kind == JobKind::Initiate && !view.collection_held =>
        {
            commit(view, held, replace_job(view, JobKind::RetryInitiation, now))
        }
        DispatchDecision::RetireUnsent if held.job.kind == JobKind::Initiate => {
            retire_unsent(view, held)
        }
        DispatchDecision::AwaitCustomer if view.intent == I::Processing => {
            let mut command = commit(view, held, inquiry_job(view, now))?;
            command.intent = Some(
                transition_intent(view.intent, IntentEvent::RequireAction)
                    .map_err(|_| OrchestrationError::InvalidState)?,
            );
            Ok(command)
        }
        // A provider code alone cannot make a definitive failure in this workflow.
        _ => mark_unknown(view, held, now),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct InquiryCall {
    query: InquirePaymentQuery,
    ticket: Ticket,
}

impl InquiryCall {
    pub fn query(&self) -> &InquirePaymentQuery {
        &self.query
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum InquiryPlan {
    Call(Box<InquiryCall>),
    Commit(Box<PaymentCommit>),
}

pub fn begin_inquiry(
    view: PaymentView<'_>,
    held: LeaseFence,
    current: JobLease,
    backoff: InquiryBackoff,
    now: u64,
) -> Result<InquiryPlan, OrchestrationError> {
    validate_lease(view, held, current, now)?;
    if !matches!(held.job.kind, JobKind::Inquiry | JobKind::ReviewInquiry) {
        return Err(OrchestrationError::InvalidJob);
    }
    let command = match inquiry_schedule(view, held.job.kind, view.inquiry, backoff, now) {
        InquirySchedule::InquireOriginal => {
            return Ok(InquiryPlan::Call(Box::new(InquiryCall {
                query: InquirePaymentQuery {
                    tenant: held.job.tenant,
                    attempt_id: held.job.attempt_id,
                    operation_id: held.job.operation_id,
                    provider_ref: None,
                },
                ticket: Ticket {
                    fence: held,
                    operation: view.operation.clone(),
                    version: view.version,
                    issued_at: now,
                },
            })));
        }
        InquirySchedule::Stop => commit(view, held, JobUpdate::Finish)?,
        InquirySchedule::WaitUntil(at) => commit(view, held, JobUpdate::DeferUntil(at))?,
        InquirySchedule::Escalate => review(view, held, ReviewReason::InquiryExhausted)?,
    };
    Ok(InquiryPlan::Commit(Box::new(command)))
}

#[derive(Debug)]
pub enum InquiryResult {
    TransportError,
    Observation(Result<InquiryObservation, EvidenceError>),
}

/// For verified success, load the claim by exact namespace and provider credit ID under lock.
#[derive(Debug, Clone, Copy)]
pub enum CreditLookup<'a> {
    NotApplicable,
    Unclaimed,
    Claimed {
        claim: &'a CreditClaim,
        event: EconomicEventIdentity,
    },
}

pub fn finish_inquiry(
    view: PaymentView<'_>,
    call: InquiryCall,
    current: JobLease,
    backoff: InquiryBackoff,
    now: u64,
    result: InquiryResult,
    credit_lookup: CreditLookup<'_>,
) -> Result<PaymentCommit, OrchestrationError> {
    let held = complete_call(view, &call.ticket, current, now)?;
    let result = if let InquiryResult::Observation(Ok(InquiryObservation::Final(evidence))) = result
    {
        if !evidence.matches_expected(view.operation.expected()) {
            return Err(OrchestrationError::ScopeMismatch);
        }
        if evidence.usable_for_call(call.ticket.issued_at, now) {
            return apply_final(view, held, now, evidence, credit_lookup);
        }
        InquiryResult::Observation(Err(EvidenceError::Timestamp))
    } else {
        result
    };

    let issue = match result {
        InquiryResult::TransportError => InquiryIssue::Transport,
        InquiryResult::Observation(Err(error)) => InquiryIssue::Rejected(error),
        InquiryResult::Observation(Ok(_)) => InquiryIssue::Pending,
    };
    let progress = InquiryProgress {
        completed: view.inquiry.completed.saturating_add(1),
        last_completed_at: Some(now),
    };
    let mut command = match inquiry_schedule(view, held.job.kind, progress, backoff, now) {
        InquirySchedule::Stop => commit(view, held, JobUpdate::Finish)?,
        InquirySchedule::WaitUntil(at) => commit(view, held, JobUpdate::DeferUntil(at))?,
        InquirySchedule::InquireOriginal => commit(view, held, JobUpdate::DeferUntil(now))?,
        InquirySchedule::Escalate => review(view, held, ReviewReason::InquiryExhausted)?,
    };
    command.inquiry = Some(InquiryUpdate { progress, issue });
    if view.attempt == A::Dispatched && held.job.kind == JobKind::Inquiry {
        command.attempt = Some(
            transition_attempt(view.attempt, AttemptEvent::OutcomeUnknown)
                .map_err(|_| OrchestrationError::InvalidState)?
                .next(),
        );
    }
    Ok(command)
}

fn apply_final(
    view: PaymentView<'_>,
    held: LeaseFence,
    now: u64,
    evidence: Box<VerifiedFinalInquiry>,
    lookup: CreditLookup<'_>,
) -> Result<PaymentCommit, OrchestrationError> {
    if !evidence.matches_expected(view.operation.expected()) {
        return Err(OrchestrationError::ScopeMismatch);
    }
    let claim = match (evidence.evidence().outcome, lookup) {
        (NormalizedOutcome::Succeeded, CreditLookup::Unclaimed)
        | (NormalizedOutcome::Failed, CreditLookup::NotApplicable) => None,
        (NormalizedOutcome::Succeeded, CreditLookup::Claimed { claim, event }) => {
            if !valid_credit_identity(claim, event) {
                return Err(OrchestrationError::InvalidCreditBinding);
            }
            Some(claim)
        }
        _ => return Err(OrchestrationError::MissingCreditLookup),
    };
    let target = RecoveryTarget {
        expected: view.operation.expected(),
        attempt: view.attempt,
        active_attempt: if view.collection_held
            && evidence.evidence().outcome == NormalizedOutcome::Succeeded
        {
            None
        } else {
            view.active_attempt
        },
        intent: view.intent,
        order: view.order,
        now,
        fulfill_late: view.fulfill_late,
    };
    let mut command = commit(view, held, JobUpdate::Finish)?;
    let version = command.guard.version.next;
    match resolve_inquiry(target, &evidence, claim) {
        Resolution::NoChange => return Ok(command),
        Resolution::Failed => {
            command.attempt = Some(A::Failed);
            command.intent = Some(I::Failed);
            command.failure = Some(FailureProof::VerifiedNoCredit);
            command.outbox = Some(view.operation.outbox(version, PaymentNotice::Failed));
        }
        Resolution::Captured { claim, order } => {
            let eligible_for_fulfilment = order.next == OrderStatus::Closed;
            command.attempt = Some(A::Succeeded);
            command.intent = Some(I::Paid);
            command.order = Some(order);
            command.guard.capture_deadline = (!order.late_credit).then_some(view.order.expires_at);
            command.credit = Some(CreditPosting {
                claim,
                disposition: CreditDisposition::Captured {
                    eligible_for_fulfilment,
                },
            });
            command.outbox = Some(view.operation.outbox(
                version,
                if eligible_for_fulfilment {
                    PaymentNotice::Paid
                } else {
                    PaymentNotice::ReviewOpened
                },
            ));
        }
        Resolution::ExcessCredit {
            claim,
            mark_attempt_succeeded,
        } => {
            command.attempt = mark_attempt_succeeded.then_some(A::Succeeded);
            command.credit = Some(CreditPosting {
                claim,
                disposition: CreditDisposition::Excess,
            });
            command.outbox = Some(view.operation.outbox(version, PaymentNotice::ReviewOpened));
        }
        Resolution::UnexpectedCredit { claim } => {
            command.hold_collection = true;
            command.credit = Some(CreditPosting {
                claim,
                disposition: CreditDisposition::Unexpected,
            });
            command.outbox = Some(view.operation.outbox(version, PaymentNotice::ReviewOpened));
        }
        Resolution::Review(reason) => {
            command.hold_collection =
                reason == super::recovery::RecoveryReview::CreditOwnedElsewhere;
            command.review = Some(ReviewReason::ContradictoryInquiry(reason));
            command.outbox = Some(view.operation.outbox(version, PaymentNotice::ReviewOpened));
        }
    }
    command.evidence = Some(evidence);
    Ok(command)
}

fn validate_lease(
    view: PaymentView<'_>,
    held: LeaseFence,
    current: JobLease,
    now: u64,
) -> Result<(), OrchestrationError> {
    if view.operation.job(held.job.kind) != held.job {
        return Err(OrchestrationError::ScopeMismatch);
    }
    if current.fence != held
        || held.job_id.is_nil()
        || i64::try_from(held.generation.get()).map_or(true, |token| token == i64::MAX)
        || now >= current.expires_at
    {
        return Err(OrchestrationError::StaleLease);
    }
    Ok(())
}

fn complete_call(
    view: PaymentView<'_>,
    ticket: &Ticket,
    current: JobLease,
    now: u64,
) -> Result<LeaseFence, OrchestrationError> {
    validate_lease(view, ticket.fence, current, now)?;
    if ticket.version != view.version
        || ticket.operation != *view.operation
        || now < ticket.issued_at
    {
        return Err(OrchestrationError::StaleOperation);
    }
    Ok(ticket.fence)
}

pub(super) fn version_step(expected: u64) -> Result<VersionStep, OrchestrationError> {
    let next = expected
        .checked_add(1)
        .filter(|next| i64::try_from(*next).is_ok())
        .ok_or(OrchestrationError::VersionExhausted)?;
    Ok(VersionStep { expected, next })
}

fn commit(
    view: PaymentView<'_>,
    lease: LeaseFence,
    job: JobUpdate,
) -> Result<PaymentCommit, OrchestrationError> {
    Ok(PaymentCommit {
        guard: CommitGuard {
            lease,
            intent_id: view.operation.intent_id,
            version: version_step(view.version)?,
            send_deadline: None,
            capture_deadline: None,
        },
        attempt: None,
        intent: None,
        order: None,
        evidence: None,
        credit: None,
        review: None,
        outbox: None,
        inquiry: None,
        hold_collection: false,
        failure: None,
        job,
    })
}

fn replace_job(view: PaymentView<'_>, kind: JobKind, at: u64) -> JobUpdate {
    JobUpdate::ReplaceWith {
        key: view.operation.job(kind),
        at,
    }
}

fn inquiry_job(view: PaymentView<'_>, now: u64) -> JobUpdate {
    replace_job(view, JobKind::Inquiry, now)
}

fn mark_unknown(
    view: PaymentView<'_>,
    held: LeaseFence,
    now: u64,
) -> Result<PaymentCommit, OrchestrationError> {
    let mut command = commit(view, held, inquiry_job(view, now))?;
    command.attempt = Some(
        transition_attempt(view.attempt, AttemptEvent::OutcomeUnknown)
            .map_err(|_| OrchestrationError::InvalidState)?
            .next(),
    );
    Ok(command)
}

fn retire_unsent(
    view: PaymentView<'_>,
    held: LeaseFence,
) -> Result<PaymentCommit, OrchestrationError> {
    let mut command = commit(view, held, JobUpdate::Finish)?;
    let attempt = transition_attempt(view.attempt, AttemptEvent::ProvenNeverDispatched)
        .map_err(|_| OrchestrationError::InvalidState)?;
    command.attempt = Some(attempt.next());
    command.failure = Some(FailureProof::ProvenUnsent);
    command.intent = Some(
        transition_intent(view.intent, IntentEvent::AttemptResolved(attempt))
            .map_err(|_| OrchestrationError::InvalidState)?,
    );
    command.outbox = Some(
        view.operation
            .outbox(command.guard.version.next, PaymentNotice::Failed),
    );
    Ok(command)
}

fn inquiry_schedule(
    view: PaymentView<'_>,
    kind: JobKind,
    progress: InquiryProgress,
    backoff: InquiryBackoff,
    now: u64,
) -> InquirySchedule {
    let state = match (kind, view.attempt) {
        (JobKind::ReviewInquiry, A::Succeeded | A::Failed) => A::Dispatched,
        (_, state) => state,
    };
    backoff.schedule(state, progress.completed, progress.last_completed_at, now)
}

fn review(
    view: PaymentView<'_>,
    held: LeaseFence,
    reason: ReviewReason,
) -> Result<PaymentCommit, OrchestrationError> {
    let mut command = commit(view, held, JobUpdate::Finish)?;
    command.review = Some(reason);
    command.outbox = Some(
        view.operation
            .outbox(command.guard.version.next, PaymentNotice::ReviewOpened),
    );
    Ok(command)
}

#[cfg(test)]
mod tests;
