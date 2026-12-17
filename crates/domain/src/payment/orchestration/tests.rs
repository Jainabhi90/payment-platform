use super::*;
use crate::payment::{
    evidence::{
        AuthenticationFailed, InquiryAuthenticator, InquiryClaims, InquiryTimePolicy,
        verify_inquiry,
    },
    recovery::{InquiryBackoff, RecoveryReview, RejectionAction, RejectionRule},
    routing::{Health, PaymentMethod, PriorRoute, TieBreak},
};
use crate::{
    AccountId, Currency, EconomicEventId, EconomicEventKind, EnvironmentMode, EvidenceId,
    JournalDirection, JournalEntryInput, JournalId, JournalLineInput, NormalizedEvidence,
    ProviderCapabilities, TenantId,
};
use std::num::NonZeroU64;

const START: u64 = 100;
const DEADLINE: u64 = 150;

fn money(value: i64) -> Money {
    Money::inr(value).unwrap()
}

fn route_request() -> RouteRequest {
    RouteRequest {
        tenant: TenantContext::new(TenantId::from_bytes([1; 16]), EnvironmentMode::Test),
        order_id: OrderId::from_bytes([2; 16]),
        attempt_id: AttemptId::from_bytes([3; 16]),
        operation_id: crate::OperationId::from_bytes([4; 16]),
        method: PaymentMethod::UpiIntent,
        amount: money(500),
    }
}

fn details() -> InitiationDetails {
    InitiationDetails {
        order_reference: "school-fee".into(),
        beneficiary: "merchant-account".into(),
        source: "bank-inquiry".into(),
        key_id: "test-signing-key".into(),
        idempotency_key: "unique-stable-operation".into(),
        timeout_ms: 1_500,
    }
}

fn candidate(provider: &str) -> ProviderCandidate {
    ProviderCandidate {
        tenant: route_request().tenant,
        enabled: true,
        account_ref: "clearing".into(),
        payment_methods: vec![PaymentMethod::UpiIntent],
        capabilities: ProviderCapabilities {
            provider_key: provider.into(),
            supported_currencies: vec![Currency::Inr],
            min_amount: money(1),
            max_amount: money(20_000),
            supports_authenticated_inquiry: true,
            supports_idempotent_initiation: true,
            supports_refunds: false,
            supports_payouts: false,
        },
        priority: 1,
        health: Health::Healthy,
        health_observed_at: START,
        fee: money(0),
        fee_schedule_version: "fee-v1".into(),
    }
}

fn policy() -> RoutePolicy {
    RoutePolicy {
        version: "route-v1".into(),
        max_health_age: 100,
        tie_break: TieBreak::HealthThenFee,
    }
}

fn order() -> OrderWindow {
    OrderWindow {
        status: OrderStatus::Open,
        expires_at: DEADLINE,
    }
}

fn target(history: RouteHistory<'_>) -> ReservationTarget<'_> {
    let request = route_request();
    ReservationTarget {
        tenant: request.tenant,
        order_id: request.order_id,
        intent_id: IntentId::from_bytes([5; 16]),
        amount: request.amount,
        version: 0,
        collection_held: false,
        history,
    }
}

fn reservation() -> Reservation {
    reserve_payment(
        target(RouteHistory {
            order: order(),
            intent: I::Unpaid,
            prior: &[],
        }),
        route_request(),
        details(),
        &policy(),
        &[candidate("bank-b"), candidate("bank-a")],
        START,
    )
    .unwrap()
}

fn backoff() -> InquiryBackoff {
    InquiryBackoff::new(5, 8, 3).unwrap()
}

fn rejection_policy() -> RejectionPolicy<'static> {
    RejectionPolicy {
        version: "route-v1",
        rules: &[
            RejectionRule {
                code: "no-credit",
                action: RejectionAction::NoCredit,
            },
            RejectionRule {
                code: "retry",
                action: RejectionAction::RetrySameOperation,
            },
        ],
    }
}

struct FixtureAuthenticator(InquiryClaims);

impl InquiryAuthenticator for FixtureAuthenticator {
    fn authenticate(
        &self,
        _: &ExpectedInquiry,
        signed_response: &[u8],
    ) -> Result<InquiryClaims, AuthenticationFailed> {
        if signed_response == b"fixture-signed-response" {
            Ok(self.0.clone())
        } else {
            Err(AuthenticationFailed)
        }
    }
}

fn observation(
    op: &PaymentOperation,
    outcome: NormalizedOutcome,
    credit: &str,
    signed_at: u64,
    serial: u8,
) -> InquiryResult {
    let expected = op.expected();
    let claims = InquiryClaims {
        payment: expected.payment.clone(),
        evidence: NormalizedEvidence {
            evidence_id: EvidenceId::from_bytes([serial; 16]),
            provider_credit_id: credit.into(),
            namespace: expected.namespace.clone(),
            outcome,
            is_final: matches!(
                outcome,
                NormalizedOutcome::Succeeded | NormalizedOutcome::Failed
            ),
            amount: expected.amount,
            raw_sha256: [serial; 32],
            raw_code: None,
            provider_timestamp_rfc3339: None,
            observed_at_rfc3339: "2026-12-17T01:00:00Z".into(),
        },
        source: expected.source.clone(),
        key_id: expected.key_id.clone(),
        signed_at,
        currency_code: "INR".into(),
        definitive_no_credit: outcome == NormalizedOutcome::Failed,
    };
    InquiryResult::Observation(verify_inquiry(
        &FixtureAuthenticator(claims),
        expected,
        InquiryTimePolicy {
            now: signed_at,
            max_age: 10,
            max_future_skew: 0,
        },
        b"fixture-signed-response",
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    State,
    Claim,
    Journal,
    Outbox,
}

/// Staged copies model transactional visibility and make rollback failures deterministic.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Store {
    version: u64,
    op: PaymentOperation,
    order: OrderWindow,
    intent: I,
    attempt: A,
    inquiry: InquiryProgress,
    collection_held: bool,
    due: u64,
    job: Option<JobLease>,
    claims: Vec<CreditClaim>,
    journals: Vec<JournalEntryInput>,
    outbox: Vec<PaymentOutbox>,
    evidence: Vec<EvidenceId>,
    reviews: Vec<ReviewReason>,
}

impl Store {
    fn new(reservation: Reservation) -> Self {
        Self {
            version: reservation.version.next,
            op: reservation.operation,
            order: order(),
            intent: reservation.intent,
            attempt: reservation.attempt,
            inquiry: InquiryProgress::default(),
            collection_held: false,
            due: START,
            job: Some(lease(reservation.job, 1, 130)),
            claims: vec![],
            journals: vec![],
            outbox: vec![reservation.outbox],
            evidence: vec![],
            reviews: vec![],
        }
    }

    fn view(&self) -> PaymentView<'_> {
        PaymentView {
            operation: &self.op,
            version: self.version,
            order: self.order,
            attempt: self.attempt,
            intent: self.intent,
            active_attempt: Some(self.op.initiation().attempt_id),
            other_attempts: &[],
            fulfill_late: false,
            collection_held: self.collection_held,
            inquiry: self.inquiry,
        }
    }

    fn lease(&self) -> JobLease {
        self.job.unwrap()
    }

    fn set_review_job(&mut self, generation: u64, now: u64) {
        self.job = Some(lease(
            self.op.job(JobKind::ReviewInquiry),
            generation,
            now + 20,
        ));
        self.inquiry = InquiryProgress::default();
    }

    fn commit(
        &mut self,
        command: &PaymentCommit,
        now: u64,
        fault: Option<Fault>,
    ) -> Result<(), &'static str> {
        command
            .validate_against(self.view(), self.lease(), now)
            .map_err(|error| {
                if error == CommitError::Guard {
                    "fence"
                } else {
                    "invalid command"
                }
            })?;
        let mut next = self.clone();
        next.collection_held |= command.hold_collection;
        next.version = command.guard.version.next;
        if let Some(value) = command.attempt {
            next.attempt = value;
        }
        if let Some(value) = command.intent {
            next.intent = value;
        }
        if let Some(value) = command.order {
            next.order.status = value.next;
        }
        if let Some(evidence) = &command.evidence {
            next.evidence.push(evidence.evidence().evidence_id);
        }
        if fault == Some(Fault::State) {
            return Err("state");
        }
        if let Some(credit) = &command.credit {
            if command.evidence.is_none()
                || command.outbox.is_none()
                || next.claims.iter().any(|claim| {
                    claim.namespace == *credit.key().namespace
                        && claim.provider_credit_id == credit.key().provider_credit_id
                })
            {
                return Err("claim");
            }
            next.claims.push(credit.claim().clone());
            if fault == Some(Fault::Claim) {
                return Err("claim");
            }
            let journal = journal(credit, u8::try_from(next.claims.len()).unwrap());
            let binding = CreditBinding {
                key: credit.key(),
                event: journal.source_event,
            };
            if command.validate_ledger(binding, &journal).is_err() {
                return Err("ledger");
            }
            next.journals.push(journal);
            if fault == Some(Fault::Journal) {
                return Err("ledger");
            }
        }
        if let Some(event) = command.outbox {
            next.outbox.push(event);
        }
        if fault == Some(Fault::Outbox) {
            return Err("outbox");
        }
        if let Some(reason) = command.review {
            next.reviews.push(reason);
        }
        if let Some(result) = command.inquiry {
            next.inquiry = result.progress;
        }
        match command.job {
            JobUpdate::RecordSend => next.job.as_mut().unwrap().send_started = true,
            JobUpdate::Finish => next.job = None,
            JobUpdate::DeferUntil(due) => {
                next.due = due;
                let current = next.job.as_mut().unwrap();
                current.fence.generation = current.fence.generation.checked_add(1).unwrap();
            }
            JobUpdate::ReplaceWith { key, at } => {
                next.job = Some(lease(key, 1, at + 30));
                next.due = at;
                next.inquiry = InquiryProgress::default();
            }
        }
        *self = next;
        Ok(())
    }
}

fn lease(job: JobKey, generation: u64, expires_at: u64) -> JobLease {
    JobLease {
        fence: LeaseFence {
            job,
            job_id: crate::Uuid::from_bytes([21; 16]),
            generation: NonZeroU64::new(generation).unwrap(),
        },
        expires_at,
        send_started: false,
    }
}

fn journal(credit: &CreditPosting, serial: u8) -> JournalEntryInput {
    let amount = credit.claim().amount;
    let event_id = event_id(serial);
    JournalEntryInput {
        journal_id: JournalId::from_bytes([serial; 16]),
        tenant: credit.claim().payment.tenant,
        source_event: credit.economic_event(event_id, 1).unwrap(),
        lines: vec![
            JournalLineInput {
                account_id: AccountId::from_bytes([9; 16]),
                direction: JournalDirection::Debit,
                amount,
            },
            JournalLineInput {
                account_id: AccountId::from_bytes([8; 16]),
                direction: JournalDirection::Credit,
                amount,
            },
        ],
    }
}

fn event_id(serial: u8) -> EconomicEventId {
    EconomicEventId::from_bytes([serial; 16])
}

fn send_plan(store: &Store, now: u64) -> (Box<PaymentCommit>, InitiationCall) {
    let lease = store.lease();
    let InitiationPlan::Send { before_send, call } =
        begin_initiation(store.view(), lease.fence, lease, now).unwrap()
    else {
        panic!("expected send plan");
    };
    (before_send, *call)
}

fn start_dispatch(store: &mut Store) -> InitiationReceipt {
    let (_, premature) = send_plan(store, START);
    assert!(
        premature
            .authorize_send(store.view(), store.lease(), START)
            .is_err()
    );
    let (marker, call) = send_plan(store, START);
    store.commit(&marker, START, None).unwrap();
    let (command, receipt) = call
        .authorize_send(store.view(), store.lease(), START)
        .unwrap();
    assert_eq!(&command, store.op.initiation());
    receipt
}

fn lost_response(store: &mut Store) {
    let call = start_dispatch(store);
    let unknown = finish_initiation(
        store.view(),
        call,
        store.lease(),
        START + 1,
        rejection_policy(),
        InitiationObservation::Failure(DispatchFailure::Ambiguous),
    )
    .unwrap();
    assert_eq!(unknown.attempt, Some(A::Unknown));
    store.commit(&unknown, START + 1, None).unwrap();
}

fn inquiry_call(store: &Store, now: u64) -> InquiryCall {
    let lease = store.lease();
    let InquiryPlan::Call(call) =
        begin_inquiry(store.view(), lease.fence, lease, backoff(), now).unwrap()
    else {
        panic!("expected inquiry");
    };
    assert_eq!(
        call.query().operation_id,
        store.op.initiation().operation_id
    );
    assert_eq!(call.query().attempt_id, store.op.initiation().attempt_id);
    *call
}

fn final_command(
    store: &Store,
    now: u64,
    outcome: NormalizedOutcome,
    provider_credit: &str,
    serial: u8,
) -> PaymentCommit {
    let lookup = if outcome == NormalizedOutcome::Succeeded {
        store
            .claims
            .iter()
            .zip(&store.journals)
            .find(|(claim, _)| claim.provider_credit_id == provider_credit)
            .map_or(CreditLookup::Unclaimed, |(claim, journal)| {
                CreditLookup::Claimed {
                    claim,
                    event: journal.source_event,
                }
            })
    } else {
        CreditLookup::NotApplicable
    };
    finish_inquiry(
        store.view(),
        inquiry_call(store, now),
        store.lease(),
        backoff(),
        now,
        observation(&store.op, outcome, provider_credit, now, serial),
        lookup,
    )
    .unwrap()
}

#[test]
fn crashed_sender_is_fenced_and_recovery_posts_one_credit_through_rollback_and_replay() {
    let mut store = Store::new(reservation());
    assert_eq!(store.op.route().chosen().provider_key, "bank-a");
    let old_call = start_dispatch(&mut store);
    let recorded_send = store.op.initiation().clone();
    let mut replacement = store.lease();
    replacement.fence.generation = NonZeroU64::new(2).unwrap();
    replacement.expires_at = 149;
    store.job = Some(replacement);

    assert_eq!(
        finish_initiation(
            store.view(),
            old_call,
            replacement,
            131,
            rejection_policy(),
            InitiationObservation::Failure(DispatchFailure::ProvenUnsent),
        ),
        Err(OrchestrationError::StaleLease),
    );
    let InitiationPlan::Commit(recover) =
        begin_initiation(store.view(), replacement.fence, replacement, 131).unwrap()
    else {
        panic!("a recorded send may already have reached the provider");
    };
    assert_eq!(recover.attempt, Some(A::Unknown));
    store.commit(&recover, 131, None).unwrap();
    assert_eq!(
        inquiry_call(&store, 132).query().operation_id,
        recorded_send.operation_id
    );

    let credit = final_command(&store, 132, NormalizedOutcome::Succeeded, "credit-1", 1);
    for fault in [Fault::State, Fault::Claim, Fault::Journal, Fault::Outbox] {
        let before = store.clone();
        assert!(store.commit(&credit, 132, Some(fault)).is_err());
        assert_eq!(store, before, "{fault:?}");
    }
    let next = final_command(&store, 133, NormalizedOutcome::Succeeded, "credit-1", 2);
    assert_eq!(
        next.credit.as_ref().unwrap().key(),
        credit.credit.as_ref().unwrap().key()
    );
    assert_eq!(next.outbox, credit.outbox);
    store.commit(&next, 133, None).unwrap();

    store.set_review_job(1, 134);
    let repeated = final_command(&store, 134, NormalizedOutcome::Succeeded, "credit-1", 3);
    assert!(repeated.credit.is_none() && repeated.evidence.is_none() && repeated.outbox.is_none());
    store.commit(&repeated, 134, None).unwrap();
    assert_eq!(store.intent, I::Paid);
    assert_eq!(store.attempt, A::Succeeded);
    assert_eq!(store.claims.len(), 1);
    assert_eq!(store.journals.len(), 1);
    assert_eq!(store.journals[0].source_event.event_id, event_id(1));
    assert_eq!(
        store
            .outbox
            .iter()
            .filter(|e| e.notice == PaymentNotice::Paid)
            .count(),
        1
    );
}

#[test]
fn second_credit_is_separate_money_and_contradictory_failure_cannot_downgrade_paid() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    let first = final_command(&store, 102, NormalizedOutcome::Succeeded, "credit-1", 1);
    store.commit(&first, 102, None).unwrap();

    store.set_review_job(1, 103);
    let excess = final_command(&store, 103, NormalizedOutcome::Succeeded, "credit-2", 2);
    assert_eq!(
        excess.credit.as_ref().unwrap().disposition(),
        CreditDisposition::Excess
    );
    assert_eq!(excess.outbox.unwrap().notice, PaymentNotice::ReviewOpened);
    assert!(excess.order.is_none() && excess.intent.is_none());
    store.commit(&excess, 103, None).unwrap();

    store.set_review_job(2, 104);
    let conflict = final_command(&store, 104, NormalizedOutcome::Failed, "", 3);
    assert_eq!(
        conflict.review,
        Some(ReviewReason::ContradictoryInquiry(
            RecoveryReview::ContradictoryFailure
        ))
    );
    assert!(conflict.credit.is_none() && conflict.intent.is_none());
    store.commit(&conflict, 104, None).unwrap();

    assert_eq!(store.intent, I::Paid);
    assert_eq!(store.journals.len(), 2);
    assert_eq!(
        store.journals[0].source_event.kind,
        EconomicEventKind::PaymentCaptured
    );
    assert_eq!(
        store.journals[1].source_event.kind,
        EconomicEventKind::PaymentExcessCredit
    );
    assert_ne!(
        store.journals[0].source_event.event_id,
        store.journals[1].source_event.event_id
    );
    for direction in [JournalDirection::Debit, JournalDirection::Credit] {
        let minor: i64 = store
            .journals
            .iter()
            .flat_map(|j| &j.lines)
            .filter(|line| line.direction == direction)
            .map(|line| line.amount.amount_minor())
            .sum();
        assert_eq!(minor, 1000);
    }
    assert_eq!(
        store
            .outbox
            .iter()
            .filter(|e| e.notice == PaymentNotice::Paid)
            .count(),
        1
    );
}

#[test]
fn authenticated_decline_code_still_requires_inquiry_before_fallback() {
    let mut store = Store::new(reservation());
    let call = start_dispatch(&mut store);
    let decline = finish_initiation(
        store.view(),
        call,
        store.lease(),
        101,
        rejection_policy(),
        InitiationObservation::Failure(DispatchFailure::AuthenticatedRejection("no-credit")),
    )
    .unwrap();
    store.commit(&decline, 101, None).unwrap();
    let new_route = RouteRequest {
        attempt_id: AttemptId::from_bytes([70; 16]),
        operation_id: crate::OperationId::from_bytes([71; 16]),
        ..route_request()
    };
    let reserve_again = |store: &Store| {
        let prior = [PriorRoute {
            status: store.attempt,
            provider_key: "bank-a",
            attempt_id: store.op.initiation().attempt_id,
            operation_id: store.op.initiation().operation_id,
        }];
        reserve_payment(
            ReservationTarget {
                version: store.version,
                ..target(RouteHistory {
                    order: store.order,
                    intent: store.intent,
                    prior: &prior,
                })
            },
            new_route,
            details(),
            &policy(),
            &[candidate("bank-b"), candidate("bank-a")],
            104,
        )
    };
    assert_eq!(store.attempt, A::Unknown);
    assert_eq!(
        reserve_again(&store),
        Err(OrchestrationError::Route(RouteError::StartBlocked))
    );

    let failure = final_command(&store, 103, NormalizedOutcome::Failed, "", 1);
    assert!(failure.evidence.is_some() && failure.credit.is_none());
    store.commit(&failure, 103, None).unwrap();
    assert_eq!(store.intent, I::Failed);
    assert_eq!(store.attempt, A::Failed);
    assert_eq!(
        reserve_again(&store)
            .unwrap()
            .operation
            .route()
            .chosen()
            .provider_key,
        "bank-b"
    );
    assert!(store.claims.is_empty() && store.journals.is_empty());
}

#[test]
fn retry_job_uses_the_frozen_operation_once_and_never_promotes_an_initiation_hint() {
    let mut store = Store::new(reservation());
    let call = start_dispatch(&mut store);
    let retry = finish_initiation(
        store.view(),
        call,
        store.lease(),
        101,
        rejection_policy(),
        InitiationObservation::Failure(DispatchFailure::AuthenticatedRejection("retry")),
    )
    .unwrap();
    store.commit(&retry, 101, None).unwrap();
    assert_eq!(store.lease().fence.job.kind, JobKind::RetryInitiation);

    let (marker, call) = send_plan(&store, 102);
    store.commit(&marker, 102, None).unwrap();
    let (command, call) = call
        .authorize_send(store.view(), store.lease(), 102)
        .unwrap();
    assert_eq!(&command, store.op.initiation());
    let provider_hint = NormalizedProviderResponse {
        outcome: NormalizedOutcome::Succeeded,
        is_final: true,
        provider_ref: Some("not-an-inquiry".into()),
        raw_code: None,
        mode: EnvironmentMode::Test,
        observed_at_rfc3339: String::new(),
        provider_timestamp_rfc3339: None,
        raw_sha256: [0; 32],
    };
    let after = finish_initiation(
        store.view(),
        call,
        store.lease(),
        102,
        rejection_policy(),
        InitiationObservation::ProviderResponse(&provider_hint),
    )
    .unwrap();
    store.commit(&after, 102, None).unwrap();
    assert_eq!(store.lease().fence.job.kind, JobKind::Inquiry);
    assert_eq!(store.attempt, A::Unknown);
    assert_eq!(store.intent, I::Processing);
    assert!(store.evidence.is_empty() && store.journals.is_empty());
}

#[test]
fn expiry_fences_a_send_marker_and_late_credit_still_posts_once() {
    let mut unsent = Store::new(reservation());
    unsent.job.as_mut().unwrap().expires_at = DEADLINE + 20;
    let (marker, call) = send_plan(&unsent, DEADLINE - 1);
    assert_eq!(unsent.commit(&marker, DEADLINE, None), Err("fence"));
    assert!(
        call.authorize_send(unsent.view(), unsent.lease(), DEADLINE)
            .is_err()
    );

    let current = unsent.lease();
    let InitiationPlan::Commit(retired) =
        begin_initiation(unsent.view(), current.fence, current, DEADLINE).unwrap()
    else {
        panic!("expired prepared attempt cannot send");
    };
    unsent.commit(&retired, DEADLINE, None).unwrap();
    assert_eq!(unsent.order.status, OrderStatus::Expired);
    assert_eq!(unsent.attempt, A::Failed);
    assert!(unsent.journals.is_empty());

    let mut late = Store::new(reservation());
    lost_response(&mut late);
    late.job.as_mut().unwrap().expires_at = DEADLINE + 10;
    let credit = final_command(&late, DEADLINE, NormalizedOutcome::Succeeded, "late", 1);
    assert_eq!(
        credit.order,
        Some(crate::payment::OrderTransition {
            next: OrderStatus::Expired,
            late_credit: true
        })
    );
    assert_eq!(
        credit.credit.as_ref().unwrap().disposition(),
        CreditDisposition::Captured {
            eligible_for_fulfilment: false
        }
    );
    assert_eq!(credit.outbox.unwrap().notice, PaymentNotice::ReviewOpened);
    late.commit(&credit, DEADLINE, None).unwrap();
    assert_eq!(late.intent, I::Paid);
    assert_eq!(late.journals.len(), 1);
    assert_eq!(
        late.outbox
            .iter()
            .filter(|e| e.notice == PaymentNotice::Paid)
            .count(),
        0
    );
}

#[test]
fn repeated_inquiry_cannot_skip_backoff_or_overwrite_newer_progress() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    let duplicate_call = inquiry_call(&store, 102);
    let cmd = finish_inquiry(
        store.view(),
        inquiry_call(&store, 102),
        store.lease(),
        backoff(),
        102,
        InquiryResult::TransportError,
        CreditLookup::NotApplicable,
    )
    .unwrap();
    assert_eq!(cmd.job, JobUpdate::DeferUntil(107));
    store.commit(&cmd, 102, None).unwrap();
    assert_eq!(
        finish_inquiry(
            store.view(),
            duplicate_call,
            store.lease(),
            backoff(),
            103,
            observation(&store.op, NormalizedOutcome::Succeeded, "credit", 103, 1),
            CreditLookup::Unclaimed,
        ),
        Err(OrchestrationError::StaleLease),
    );
    let lease = store.lease();
    let InquiryPlan::Commit(wait) =
        begin_inquiry(store.view(), lease.fence, lease, backoff(), 106).unwrap()
    else {
        panic!("inquiry must wait");
    };
    assert_eq!(wait.job, JobUpdate::DeferUntil(107));
    for time in [107, 115] {
        let cmd = finish_inquiry(
            store.view(),
            inquiry_call(&store, time),
            store.lease(),
            backoff(),
            time,
            InquiryResult::Observation(Err(EvidenceError::Authentication)),
            CreditLookup::NotApplicable,
        )
        .unwrap();
        store.commit(&cmd, time, None).unwrap();
    }
    assert_eq!(store.inquiry.completed, 3);
    assert_eq!(store.attempt, A::Unknown);
    assert_eq!(store.intent, I::Processing);
    assert_eq!(store.reviews, [ReviewReason::InquiryExhausted]);
    assert!(store.job.is_none() && store.journals.is_empty());
}

#[test]
fn verified_credit_requires_exact_claim_lookup_and_matching_scope() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    assert_eq!(
        finish_inquiry(
            store.view(),
            inquiry_call(&store, 102),
            store.lease(),
            backoff(),
            102,
            observation(&store.op, NormalizedOutcome::Succeeded, "credit", 102, 1),
            CreditLookup::NotApplicable,
        ),
        Err(OrchestrationError::MissingCreditLookup),
    );
    let mut other_details = details();
    other_details.beneficiary = "somewhere-else".into();
    let other =
        PaymentOperation::from_frozen(store.op.intent_id, store.op.route().clone(), other_details)
            .unwrap();
    assert_eq!(
        finish_inquiry(
            store.view(),
            inquiry_call(&store, 102),
            store.lease(),
            backoff(),
            102,
            observation(&other, NormalizedOutcome::Succeeded, "credit", 102, 1),
            CreditLookup::Unclaimed,
        ),
        Err(OrchestrationError::ScopeMismatch),
    );
    let token = inquiry_call(&store, 102);
    let mut view = store.view();
    view.version += 1;
    assert_eq!(
        finish_inquiry(
            view,
            token,
            store.lease(),
            backoff(),
            102,
            observation(&store.op, NormalizedOutcome::Succeeded, "credit", 102, 1),
            CreditLookup::Unclaimed,
        ),
        Err(OrchestrationError::StaleOperation),
    );
}

#[test]
fn credit_posting_checks_identity_scope_balance_exact_amount_and_distinct_accounts() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    let credit = final_command(&store, 102, NormalizedOutcome::Succeeded, "credit", 1)
        .credit
        .unwrap();
    let correct = journal(&credit, 42);
    assert!(credit.accepts_journal(event_id(42), 1, &correct));
    assert!(!credit.accepts_journal(event_id(41), 1, &correct));
    assert!(!credit.accepts_journal(event_id(42), 2, &correct));
    assert!(
        credit
            .economic_event(EconomicEventId::from_bytes([0; 16]), 1)
            .is_none()
    );
    assert!(credit.economic_event(event_id(42), 0).is_none());
    for mutation in [
        |j: &mut JournalEntryInput| j.lines[0].amount = money(499),
        |j: &mut JournalEntryInput| {
            j.lines[0].amount = money(499);
            j.lines[1].amount = money(499);
        },
        |j: &mut JournalEntryInput| j.lines[1].account_id = j.lines[0].account_id,
        |j: &mut JournalEntryInput| {
            j.tenant = TenantContext::new(j.tenant.tenant_id(), EnvironmentMode::Live)
        },
        |j: &mut JournalEntryInput| j.source_event.kind = EconomicEventKind::PaymentExcessCredit,
    ] {
        let mut corrupted = correct.clone();
        mutation(&mut corrupted);
        assert!(!credit.accepts_journal(event_id(42), 1, &corrupted));
    }
}

#[test]
fn a_second_retry_code_escalates_to_inquiry_instead_of_scheduling_another_send() {
    let mut store = Store::new(reservation());
    let initial = start_dispatch(&mut store);
    let retry = finish_initiation(
        store.view(),
        initial,
        store.lease(),
        101,
        rejection_policy(),
        InitiationObservation::Failure(DispatchFailure::AuthenticatedRejection("retry")),
    )
    .unwrap();
    store.commit(&retry, 101, None).unwrap();

    let (marker, retry_call) = send_plan(&store, 102);
    store.commit(&marker, 102, None).unwrap();
    let (_, retry_call) = retry_call
        .authorize_send(store.view(), store.lease(), 102)
        .unwrap();
    let unknown = finish_initiation(
        store.view(),
        retry_call,
        store.lease(),
        103,
        rejection_policy(),
        InitiationObservation::Failure(DispatchFailure::AuthenticatedRejection("retry")),
    )
    .unwrap();
    store.commit(&unknown, 103, None).unwrap();
    assert_eq!(store.attempt, A::Unknown);
    assert_eq!(store.lease().fence.job.kind, JobKind::Inquiry);
}

#[test]
fn claimed_credit_owned_by_another_tenant_opens_review_without_posting() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    let expected = store.op.expected();
    let mut owner = expected.payment.clone();
    owner.tenant = TenantContext::new(TenantId::from_bytes([99; 16]), EnvironmentMode::Test);
    let claim = CreditClaim {
        namespace: expected.namespace.clone(),
        provider_credit_id: "already-claimed".into(),
        amount: expected.amount,
        payment: owner,
    };
    let review = finish_inquiry(
        store.view(),
        inquiry_call(&store, 102),
        store.lease(),
        backoff(),
        102,
        observation(
            &store.op,
            NormalizedOutcome::Succeeded,
            "already-claimed",
            102,
            1,
        ),
        CreditLookup::Claimed {
            claim: &claim,
            event: crate::EconomicEventIdentity {
                event_id: event_id(77),
                tenant_id: claim.payment.tenant.tenant_id(),
                mode: claim.payment.tenant.mode(),
                kind: EconomicEventKind::PaymentCaptured,
                template_version: 1,
            },
        },
    )
    .unwrap();
    assert_eq!(
        review.review,
        Some(ReviewReason::ContradictoryInquiry(
            RecoveryReview::CreditOwnedElsewhere
        ))
    );
    assert!(review.credit.is_none() && review.intent.is_none());
    store.commit(&review, 102, None).unwrap();
    assert!(store.journals.is_empty());
    assert_eq!(store.intent, I::Processing);
    assert_eq!(store.attempt, A::Unknown);
}

#[test]
fn fence_rejects_old_job_incarnation_saturated_tokens_and_expired_send_permits() {
    let mut store = Store::new(reservation());
    store.job.as_mut().unwrap().expires_at = DEADLINE + 10;
    let (marker, old_call) = send_plan(&store, DEADLINE - 1);
    let (_, expiring_call) = send_plan(&store, DEADLINE - 1);
    store.commit(&marker, DEADLINE - 1, None).unwrap();
    let mut replacement = store.lease();
    replacement.fence.job_id = crate::Uuid::from_bytes([22; 16]);
    assert_eq!(
        old_call.authorize_send(store.view(), replacement, DEADLINE - 1),
        Err(OrchestrationError::StaleLease)
    );
    assert_eq!(
        expiring_call.authorize_send(store.view(), store.lease(), DEADLINE),
        Err(OrchestrationError::InvalidState)
    );
    for token in [i64::MAX as u64, u64::MAX] {
        replacement.fence.generation = NonZeroU64::new(token).unwrap();
        assert_eq!(
            begin_initiation(store.view(), replacement.fence, replacement, DEADLINE - 1),
            Err(OrchestrationError::StaleLease)
        );
    }
    let view = PaymentView {
        version: i64::MAX as u64,
        ..store.view()
    };
    let active = store.lease();
    assert_eq!(
        begin_initiation(view, active.fence, active, DEADLINE - 1),
        Err(OrchestrationError::VersionExhausted)
    );
}

#[test]
fn inquire_result_is_rejected_if_authenticated_before_call_or_applied_after_freshness_window() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    for (issued, authenticated, finished) in [(103, 102, 103), (102, 102, 113), (102, 104, 103)] {
        let result = finish_inquiry(
            store.view(),
            inquiry_call(&store, issued),
            store.lease(),
            backoff(),
            finished,
            observation(&store.op, NormalizedOutcome::Failed, "", authenticated, 1),
            CreditLookup::NotApplicable,
        )
        .unwrap();
        assert_eq!(
            result.inquiry.unwrap().issue,
            InquiryIssue::Rejected(EvidenceError::Timestamp)
        );
        assert!(result.intent.is_none() && result.evidence.is_none() && result.credit.is_none());
        assert!(matches!(result.job, JobUpdate::DeferUntil(_)));
        assert_eq!(result.validate_for(&store.op), Ok(()));
    }
}

#[test]
fn expiry_between_plan_and_commit_replans_capture_without_duplicate_ledger_or_paid_notice() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    store.job.as_mut().unwrap().expires_at = DEADLINE + 10;
    let on_time = final_command(
        &store,
        DEADLINE - 1,
        NormalizedOutcome::Succeeded,
        "credit",
        1,
    );
    assert_eq!(on_time.guard.capture_deadline, Some(DEADLINE));
    let snapshot = store.clone();
    assert_eq!(store.commit(&on_time, DEADLINE, None), Err("fence"));
    assert_eq!(store, snapshot);
    let late = final_command(&store, DEADLINE, NormalizedOutcome::Succeeded, "credit", 2);
    assert_eq!(
        on_time.credit.as_ref().unwrap().key(),
        late.credit.as_ref().unwrap().key()
    );
    assert_eq!(late.outbox.unwrap().notice, PaymentNotice::ReviewOpened);
    store.commit(&late, DEADLINE, None).unwrap();
    assert_eq!(store.claims.len(), 1);
    assert_eq!(store.journals.len(), 1);
}

#[test]
fn unexpected_credit_after_definitive_failure_holds_fallback_without_reopening_attempt() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    let failed = final_command(&store, 102, NormalizedOutcome::Failed, "", 1);
    store.commit(&failed, 102, None).unwrap();
    store.set_review_job(1, 103);
    let credit = final_command(&store, 103, NormalizedOutcome::Succeeded, "unexpected", 2);
    assert_eq!(
        credit.credit.as_ref().unwrap().disposition(),
        CreditDisposition::Unexpected
    );
    assert!(credit.hold_collection);
    store.commit(&credit, 103, None).unwrap();
    assert_eq!((store.attempt, store.intent), (A::Failed, I::Failed));
    let prior = [PriorRoute {
        status: A::Failed,
        provider_key: "bank-a",
        attempt_id: store.op.initiation().attempt_id,
        operation_id: store.op.initiation().operation_id,
    }];
    let req = RouteRequest {
        attempt_id: AttemptId::from_bytes([40; 16]),
        operation_id: crate::OperationId::from_bytes([41; 16]),
        ..route_request()
    };
    let history = RouteHistory {
        order: store.order,
        intent: store.intent,
        prior: &prior,
    };
    let state = ReservationTarget {
        version: store.version,
        collection_held: store.collection_held,
        ..target(history)
    };
    assert_eq!(
        reserve_payment(
            state,
            req,
            details(),
            &policy(),
            &[candidate("bank-b")],
            104
        ),
        Err(OrchestrationError::CollectionHeld)
    );
}

#[test]
fn capture_command_rejects_missing_substituted_or_mismatched_transaction_effects() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    type Change = fn(&mut PaymentCommit);
    let cases: [(CommitError, Change); 10] = [
        (CommitError::Guard, |c| c.guard.version.next += 1),
        (CommitError::Guard, |c| {
            c.guard.lease.job.operation_id = crate::OperationId::from_bytes([71; 16])
        }),
        (CommitError::Job, |c| c.job = JobUpdate::RecordSend),
        (CommitError::Evidence, |c| c.evidence = None),
        (CommitError::Evidence, |c| c.credit = None),
        (CommitError::Credit, |c| c.intent = None),
        (CommitError::Credit, |c| c.guard.capture_deadline = None),
        (CommitError::Credit, |c| c.hold_collection = true),
        (CommitError::Outbox, |c| c.outbox = None),
        (CommitError::Outbox, |c| {
            c.outbox.as_mut().unwrap().notice = PaymentNotice::ReviewOpened
        }),
    ];
    for (error, mutate) in cases {
        let mut command = final_command(&store, 102, NormalizedOutcome::Succeeded, "credit", 1);
        mutate(&mut command);
        assert_eq!(command.validate_for(&store.op), Err(error));
    }
    let command = final_command(&store, 102, NormalizedOutcome::Succeeded, "credit", 1);
    let credit = command.credit.as_ref().unwrap();
    let valid = journal(credit, 21);
    let binding = CreditBinding {
        key: credit.key(),
        event: valid.source_event,
    };
    assert!(command.validate_ledger(binding, &valid).is_ok());
    assert_eq!(
        command.validate_ledger(
            CreditBinding {
                key: CreditKey {
                    provider_credit_id: "another-credit",
                    ..binding.key
                },
                ..binding
            },
            &valid
        ),
        Err(CommitError::Ledger)
    );
    assert_eq!(
        command.validate_ledger(binding, &journal(credit, 22)),
        Err(CommitError::Ledger)
    );
    assert!(
        credit
            .economic_event(
                EconomicEventId::new(store.op.initiation().operation_id.as_uuid()),
                1
            )
            .is_none()
    );
}

#[test]
fn same_ids_and_revision_cannot_rebind_the_frozen_provider_operation() {
    let mut store = Store::new(reservation());
    let (marker, call) = send_plan(&store, START);
    store.commit(&marker, START, None).unwrap();
    let changed = PaymentOperation::from_frozen(
        store.op.intent_id,
        store.op.route().clone(),
        InitiationDetails {
            idempotency_key: "changed-key".into(),
            ..details()
        },
    )
    .unwrap();
    let altered = PaymentView {
        operation: &changed,
        ..store.view()
    };
    assert_eq!(
        call.authorize_send(altered, store.lease(), START),
        Err(OrchestrationError::StaleOperation)
    );
}

#[test]
fn finality_matrix_never_posts_unverified_or_held_collection_as_paid() {
    use NormalizedOutcome::{Failed, Succeeded};

    let store = Store::new(reservation());
    let current = lease(store.op.job(JobKind::ReviewInquiry), 1, DEADLINE + 10);
    for attempt in [
        A::Created,
        A::Dispatched,
        A::Pending,
        A::Unknown,
        A::Failed,
        A::Succeeded,
    ] {
        for intent in [
            I::Unpaid,
            I::Processing,
            I::ActionRequired,
            I::Failed,
            I::Paid,
        ] {
            for status in [OrderStatus::Open, OrderStatus::Expired, OrderStatus::Closed] {
                for active in [false, true] {
                    for collection_held in [false, true] {
                        for fulfill_late in [false, true] {
                            for outcome in [Failed, Succeeded] {
                                let credit_id = if outcome == Succeeded { "credit" } else { "" };
                                let InquiryResult::Observation(Ok(InquiryObservation::Final(
                                    evidence,
                                ))) = observation(&store.op, outcome, credit_id, START, 1)
                                else {
                                    panic!("verified fixture");
                                };
                                let view = PaymentView {
                                    order: OrderWindow {
                                        status,
                                        expires_at: DEADLINE,
                                    },
                                    attempt,
                                    intent,
                                    collection_held,
                                    fulfill_late,
                                    active_attempt: active
                                        .then_some(store.op.initiation().attempt_id),
                                    ..store.view()
                                };
                                let lookup = if outcome == Succeeded {
                                    CreditLookup::Unclaimed
                                } else {
                                    CreditLookup::NotApplicable
                                };
                                let command =
                                    apply_final(view, current.fence, START, evidence, lookup)
                                        .unwrap();
                                assert_eq!(command.validate_against(view, current, START), Ok(()));
                                let collecting = active
                                    && matches!(intent, I::Processing | I::ActionRequired)
                                    && matches!(attempt, A::Dispatched | A::Pending | A::Unknown);
                                let captured = outcome == Succeeded
                                    && collecting
                                    && !collection_held
                                    && status != OrderStatus::Closed;
                                let failed = outcome == Failed && collecting;
                                assert_eq!(
                                    command.intent,
                                    if captured {
                                        Some(I::Paid)
                                    } else if failed {
                                        Some(I::Failed)
                                    } else {
                                        None
                                    }
                                );
                                let paid_notice = command
                                    .outbox
                                    .is_some_and(|outbox| outbox.notice == PaymentNotice::Paid);
                                assert_eq!(
                                    paid_notice,
                                    captured && (status == OrderStatus::Open || fulfill_late)
                                );
                                assert_eq!(command.credit.is_some(), outcome == Succeeded);
                                assert_eq!(
                                    command.hold_collection,
                                    outcome == Succeeded && !captured && intent != I::Paid
                                );
                                assert_eq!(
                                    command.failure == Some(FailureProof::VerifiedNoCredit),
                                    failed
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

fn v1_details() -> PaymentInitiation {
    let original = details();
    PaymentInitiation {
        order_reference: original.order_reference,
        beneficiary: original.beneficiary,
        timeout_ms: original.timeout_ms,
    }
}

fn v1_provider<'a>(
    candidate: &'a ProviderCandidate,
    source: &'a str,
    key: &'a str,
) -> PaymentProvider<'a> {
    PaymentProvider {
        candidate,
        inquiry_source: source,
        inquiry_key_id: key,
    }
}

#[test]
fn v1_multi_provider_selection_freezes_the_winning_account_and_inquiry_authority() {
    let a = candidate("bank-a");
    let mut b = candidate("bank-b");
    b.account_ref = "provider-b-merchant-account".into();
    let a = v1_provider(&a, "inquiry-a", "key-a");
    let b = v1_provider(&b, "inquiry-b", "key-b");
    let input = MultiProviderTarget {
        reservation: target(RouteHistory {
            order: order(),
            intent: I::Unpaid,
            prior: &[],
        }),
        retirements: &[],
    };
    let choose = |providers: &[PaymentProvider<'_>]| {
        reserve_multi_provider_payment(
            input,
            route_request(),
            v1_details(),
            &policy(),
            providers,
            START,
        )
    };
    let first = choose(&[b, a]).unwrap();
    assert_eq!(first, choose(&[a, b]).unwrap());
    assert_eq!(first.operation.route().chosen().provider_key, "bank-a");
    assert_eq!(first.operation.expected().source, "inquiry-a");
    assert_eq!(first.operation.expected().key_id, "key-a");
    assert_eq!(
        first.operation.route().alternatives()[0].provider_key,
        "bank-b"
    );
    let unconfigured = PaymentProvider {
        inquiry_key_id: "",
        ..a
    };
    let second = choose(&[unconfigured, b]).unwrap();
    assert_eq!(
        second.operation.expected().namespace.account_ref,
        "provider-b-merchant-account"
    );
    assert_eq!(second.operation.expected().source, "inquiry-b");
    assert_eq!(second.operation.expected().key_id, "key-b");
    assert_eq!(
        second.operation.initiation().idempotency_key,
        format!("op:{}", route_request().operation_id)
    );
    assert_eq!(
        choose(&[a, b, a]),
        Err(OrchestrationError::Route(RouteError::DuplicateProvider))
    );
}

#[test]
fn v1_fallback_requires_a_matching_persisted_proof_for_every_historical_attempt() {
    let mut store = Store::new(reservation());
    lost_response(&mut store);
    let bank_a = candidate("bank-a");
    let bank_b = candidate("bank-b");
    let providers = [
        v1_provider(&bank_a, "bank-a-inquiry", "key-a"),
        v1_provider(&bank_b, "bank-b-inquiry", "key-b"),
    ];
    let original = route_request();
    let new_request = RouteRequest {
        attempt_id: AttemptId::from_bytes([50; 16]),
        operation_id: OperationId::from_bytes([51; 16]),
        ..original
    };
    let select =
        |intent, prior: &[PriorRoute<'_>], retirements: &[RetiredPaymentAttempt], req, held| {
            reserve_multi_provider_payment(
                MultiProviderTarget {
                    reservation: ReservationTarget {
                        collection_held: held,
                        ..target(RouteHistory {
                            order: order(),
                            intent,
                            prior,
                        })
                    },
                    retirements,
                },
                req,
                v1_details(),
                &policy(),
                &providers,
                105,
            )
        };
    let prior = |status| PriorRoute {
        status,
        attempt_id: original.attempt_id,
        operation_id: original.operation_id,
        provider_key: "bank-a",
    };
    let failure = final_command(&store, 102, NormalizedOutcome::Failed, "", 1);
    let proof = failure.retirement(&store.op).unwrap().unwrap();
    assert_eq!(proof.proof, FailureProof::VerifiedNoCredit);
    assert_eq!(
        select(I::Failed, &[prior(A::Failed)], &[], new_request, false),
        Err(OrchestrationError::Route(RouteError::StartBlocked))
    );
    for status in [
        A::Created,
        A::Dispatched,
        A::Pending,
        A::Unknown,
        A::Succeeded,
    ] {
        assert_eq!(
            select(
                I::Failed,
                &[prior(status)],
                std::slice::from_ref(&proof),
                new_request,
                false
            ),
            Err(OrchestrationError::Route(RouteError::StartBlocked))
        );
    }
    let mismatched = RetiredPaymentAttempt {
        order_id: OrderId::from_bytes([61; 16]),
        ..proof.clone()
    };
    assert_eq!(
        select(
            I::Failed,
            &[prior(A::Failed)],
            &[mismatched],
            new_request,
            false
        ),
        Err(OrchestrationError::Route(RouteError::StartBlocked))
    );
    assert_eq!(
        select(
            I::Failed,
            &[prior(A::Failed)],
            std::slice::from_ref(&proof),
            new_request,
            true
        ),
        Err(OrchestrationError::CollectionHeld)
    );
    assert_eq!(
        select(
            I::Failed,
            &[prior(A::Failed)],
            std::slice::from_ref(&proof),
            original,
            false
        ),
        Err(OrchestrationError::Route(RouteError::StartBlocked))
    );
    store.commit(&failure, 102, None).unwrap();
    let reserved = select(
        store.intent,
        &[prior(store.attempt)],
        &[proof],
        new_request,
        false,
    )
    .unwrap();
    assert_eq!(reserved.operation.route().chosen().provider_key, "bank-b");
    assert_eq!(reserved.operation.expected().source, "bank-b-inquiry");
    assert_ne!(
        reserved.operation.initiation().operation_id,
        store.op.initiation().operation_id
    );
}

#[test]
fn noncanonical_provider_history_cannot_bypass_fallback_exclusion() {
    let a = candidate("bank-a");
    let providers = [v1_provider(&a, "inquiry-a", "key-a")];
    let original = route_request();
    let next = RouteRequest {
        attempt_id: AttemptId::from_bytes([71; 16]),
        operation_id: OperationId::from_bytes([72; 16]),
        ..original
    };
    let prior = [PriorRoute {
        status: A::Failed,
        attempt_id: original.attempt_id,
        operation_id: original.operation_id,
        provider_key: "bank-a ",
    }];
    let snapshot = target(RouteHistory {
        order: order(),
        intent: I::Failed,
        prior: &prior,
    });
    let proof = [RetiredPaymentAttempt {
        tenant: snapshot.tenant,
        order_id: snapshot.order_id,
        intent_id: snapshot.intent_id,
        attempt_id: original.attempt_id,
        operation_id: original.operation_id,
        provider_key: "bank-a ".into(),
        proof: FailureProof::VerifiedNoCredit,
    }];
    assert_eq!(
        reserve_multi_provider_payment(
            MultiProviderTarget {
                reservation: snapshot,
                retirements: &proof
            },
            next,
            v1_details(),
            &policy(),
            &providers,
            START,
        ),
        Err(OrchestrationError::Route(RouteError::StartBlocked))
    );

    let mut alias = candidate("bank-a");
    alias.account_ref.push(' ');
    let clean = target(RouteHistory {
        order: order(),
        intent: I::Unpaid,
        prior: &[],
    });
    assert_eq!(
        reserve_multi_provider_payment(
            MultiProviderTarget {
                reservation: clean,
                retirements: &[]
            },
            next,
            v1_details(),
            &policy(),
            &[v1_provider(&alias, "source", "key")],
            START,
        ),
        Err(OrchestrationError::Route(RouteError::NoEligibleProvider))
    );

    let existing = reservation();
    let route = existing.operation.route();
    let snapshot = RouteDecision::from_persisted(
        route.request(),
        route.policy().clone(),
        route.decided_at(),
        crate::payment::routing::RankedCandidate {
            account_ref: alias.account_ref,
            ..route.chosen().clone()
        },
        route.alternatives().to_vec(),
    );
    assert_eq!(
        PaymentOperation::from_frozen(existing.operation.intent_id, snapshot, details()),
        Err(OrchestrationError::ScopeMismatch)
    );
}
