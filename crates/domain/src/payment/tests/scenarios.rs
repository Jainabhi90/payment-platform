use super::*;
use crate::{AttemptId, Currency, EnvironmentMode, EvidenceId, Money, NormalizedEvidence};
use crate::{
    NormalizedOutcome as N, OperationId, OrderId, ProviderCapabilities, TenantContext, TenantId,
    Uuid,
};
use evidence::*;
use recovery::*;
use routing::*;

fn id(seed: u8) -> Uuid {
    Uuid::from_bytes([seed; 16])
}

fn money(minor: i64) -> Money {
    Money::inr(minor).unwrap()
}

fn tenant(seed: u8, mode: EnvironmentMode) -> TenantContext {
    TenantContext::new(TenantId::new(id(seed)), mode)
}

fn request() -> RouteRequest {
    RouteRequest {
        tenant: tenant(1, EnvironmentMode::Test),
        order_id: OrderId::new(id(2)),
        attempt_id: AttemptId::new(id(3)),
        operation_id: OperationId::new(id(4)),
        method: PaymentMethod::UpiIntent,
        amount: money(500),
    }
}

fn provider(key: &str) -> ProviderCandidate {
    ProviderCandidate {
        tenant: request().tenant,
        enabled: true,
        account_ref: format!("account-{key}"),
        payment_methods: vec![PaymentMethod::UpiIntent, PaymentMethod::UpiQr],
        capabilities: ProviderCapabilities {
            provider_key: key.into(),
            supported_currencies: vec![Currency::Inr],
            min_amount: money(100),
            max_amount: money(500),
            supports_authenticated_inquiry: true,
            supports_idempotent_initiation: true,
            supports_refunds: false,
            supports_payouts: false,
        },
        priority: 1,
        health: Health::Healthy,
        health_observed_at: NOW - 10,
        fee: money(10),
        fee_schedule_version: "price-v1".into(),
    }
}

fn policy() -> RoutePolicy {
    RoutePolicy {
        version: "routing-v1".into(),
        max_health_age: 10,
        tie_break: TieBreak::HealthThenFee,
    }
}

fn history<'a>(intent: I, prior: &'a [PriorRoute<'a>]) -> RouteHistory<'a> {
    RouteHistory {
        order: window(O::Open),
        intent,
        prior,
    }
}

fn route(candidate: ProviderCandidate) -> RouteDecision {
    select_route(
        request(),
        &policy(),
        history(I::Unpaid, &[]),
        &[candidate],
        NOW,
    )
    .unwrap()
}

fn expected() -> ExpectedInquiry {
    route(provider("bank-a")).expected_inquiry(
        "order-reference".into(),
        "merchant-beneficiary".into(),
        "fake-bank-inquiry".into(),
        "fixture-signing-key".into(),
    )
}

fn claims(expected: &ExpectedInquiry, outcome: N, credit: &str) -> InquiryClaims {
    InquiryClaims {
        payment: expected.payment.clone(),
        evidence: NormalizedEvidence {
            evidence_id: EvidenceId::new(id(5)),
            provider_credit_id: credit.into(),
            namespace: expected.namespace.clone(),
            outcome,
            is_final: true,
            amount: expected.amount,
            raw_sha256: [7; 32],
            raw_code: None,
            provider_timestamp_rfc3339: None,
            observed_at_rfc3339: "2026-12-16T12:00:00Z".into(),
        },
        source: expected.source.clone(),
        key_id: expected.key_id.clone(),
        signed_at: NOW,
        currency_code: "INR".into(),
        definitive_no_credit: outcome == N::Failed,
    }
}

// Fixture adapter for the interface boundary. No cryptographic claims are inferred from this mock.
struct Authenticator(InquiryClaims);
impl InquiryAuthenticator for Authenticator {
    fn authenticate(
        &self,
        _expected: &ExpectedInquiry,
        signed_response: &[u8],
    ) -> Result<InquiryClaims, AuthenticationFailed> {
        if signed_response == b"authenticated-fixture" {
            Ok(self.0.clone())
        } else {
            Err(AuthenticationFailed)
        }
    }
}

fn verify(
    expected: &ExpectedInquiry,
    claims: InquiryClaims,
) -> Result<InquiryObservation, EvidenceError> {
    verify_inquiry(
        &Authenticator(claims),
        expected,
        InquiryTimePolicy {
            now: NOW,
            max_age: 10,
            max_future_skew: 2,
        },
        b"authenticated-fixture",
    )
}

fn verified(expected: &ExpectedInquiry, outcome: N, credit: &str) -> VerifiedFinalInquiry {
    let InquiryObservation::Final(inquiry) =
        verify(expected, claims(expected, outcome, credit)).unwrap()
    else {
        panic!("expected verified final inquiry");
    };
    *inquiry
}

fn target(expected: &ExpectedInquiry) -> RecoveryTarget<'_> {
    RecoveryTarget {
        expected,
        attempt: A::Unknown,
        active_attempt: Some(expected.payment.attempt_id),
        intent: I::Processing,
        order: window(O::Open),
        now: NOW,
        fulfill_late: false,
    }
}

#[test]
fn eligibility_rejects_each_ineligible_candidate_before_ranking() {
    type Change = fn(&mut ProviderCandidate);
    let invalid: [(&str, Change); 14] = [
        ("disabled", |p| p.enabled = false),
        ("tenant", |p| p.tenant = tenant(9, EnvironmentMode::Test)),
        ("mode", |p| p.tenant = tenant(1, EnvironmentMode::Live)),
        ("missing provider", |p| p.capabilities.provider_key.clear()),
        ("missing account", |p| p.account_ref.clear()),
        ("missing fee schedule", |p| p.fee_schedule_version.clear()),
        ("method", |p| p.payment_methods = vec![PaymentMethod::UpiQr]),
        ("unsupported operation", |p| p.payment_methods.clear()),
        ("currency", |p| p.capabilities.supported_currencies.clear()),
        ("minimum", |p| p.capabilities.min_amount = money(501)),
        ("maximum", |p| p.capabilities.max_amount = money(499)),
        ("inquiry", |p| {
            p.capabilities.supports_authenticated_inquiry = false
        }),
        ("stale", |p| p.health_observed_at = NOW - 11),
        ("future", |p| p.health_observed_at = NOW + 1),
    ];
    for (label, change) in invalid {
        let mut candidate = provider("ineligible");
        candidate.priority = 0;
        change(&mut candidate);
        let result = select_route(
            request(),
            &policy(),
            history(I::Unpaid, &[]),
            &[candidate, provider("valid")],
            NOW,
        )
        .unwrap();
        assert_eq!(result.chosen().provider_key, "valid", "{label}");
        assert!(result.alternatives().is_empty(), "{label}");
    }

    let mut unavailable = provider("unavailable");
    unavailable.health = Health::Unavailable;
    for (request, candidate) in [
        (request(), unavailable),
        (
            RouteRequest {
                amount: money(0),
                ..request()
            },
            provider("zero"),
        ),
        (
            RouteRequest {
                tenant: tenant(1, EnvironmentMode::Live),
                ..request()
            },
            {
                let mut live = provider("live");
                live.tenant = tenant(1, EnvironmentMode::Live);
                live
            },
        ),
    ] {
        assert_eq!(
            select_route(
                request,
                &policy(),
                history(I::Unpaid, &[]),
                &[candidate],
                NOW
            ),
            Err(RouteError::NoEligibleProvider),
        );
    }
    assert_eq!(
        route(ProviderCandidate {
            capabilities: ProviderCapabilities {
                min_amount: money(500),
                ..provider("min").capabilities
            },
            ..provider("min")
        })
        .chosen()
        .provider_key,
        "min",
    );
}

#[test]
fn route_order_is_deterministic_and_snapshot_is_frozen() {
    let mut list = vec![
        provider("b"),
        provider("a"),
        provider("cheap"),
        provider("priority"),
    ];
    list[2].health = Health::Degraded;
    list[2].fee = money(1);
    list[3].priority = 0;
    list[3].fee = money(500);

    let pick = |candidates: &[ProviderCandidate], tie_break| {
        select_route(
            request(),
            &RoutePolicy {
                tie_break,
                ..policy()
            },
            history(I::Unpaid, &[]),
            candidates,
            NOW,
        )
        .unwrap()
    };
    let health = pick(&list, TieBreak::HealthThenFee);
    let fee = pick(&list, TieBreak::FeeThenHealth);
    assert_eq!(health.chosen().provider_key, "priority");
    assert_eq!(
        health
            .alternatives()
            .iter()
            .map(|c| c.provider_key.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "cheap"],
    );
    assert_eq!(fee.alternatives()[0].provider_key, "cheap");
    list.reverse();
    assert_eq!(pick(&list, TieBreak::HealthThenFee), health);
    list[0].enabled = false;
    assert_eq!(health.chosen().provider_key, "priority");
    assert_eq!(health.policy().version, "routing-v1");
    assert_eq!(health.chosen().fee_schedule_version, "price-v1");
    assert_eq!(health.request(), request());
    assert_eq!(health.decided_at(), NOW);
    assert_eq!(
        RouteDecision::from_persisted(
            health.request(),
            health.policy().clone(),
            health.decided_at(),
            health.chosen().clone(),
            health.alternatives().to_vec(),
        ),
        health,
    );

    assert_eq!(
        select_route(
            request(),
            &policy(),
            history(I::Unpaid, &[]),
            &[provider("dup"), provider("dup")],
            NOW
        ),
        Err(RouteError::DuplicateProvider),
    );
}

#[test]
fn safe_fallback_requires_retirement_and_new_operation_and_provider() {
    let original = route(provider("bank-a"));
    let prior = |status| PriorRoute {
        status,
        provider_key: &original.chosen().provider_key,
        attempt_id: original.request().attempt_id,
        operation_id: original.request().operation_id,
    };
    let new_request = RouteRequest {
        attempt_id: AttemptId::new(id(8)),
        operation_id: OperationId::new(id(9)),
        ..request()
    };
    let candidates = [provider("bank-a"), provider("bank-b")];
    for status in ATTEMPTS {
        let result = select_route(
            new_request,
            &policy(),
            history(I::Failed, &[prior(status)]),
            &candidates,
            NOW,
        );
        if status == A::Failed {
            assert_eq!(result.unwrap().chosen().provider_key, "bank-b");
        } else {
            assert_eq!(result, Err(RouteError::StartBlocked), "{status:?}");
        }
    }
    for reused in [
        RouteRequest {
            operation_id: request().operation_id,
            ..new_request
        },
        RouteRequest {
            attempt_id: request().attempt_id,
            ..new_request
        },
    ] {
        assert_eq!(
            select_route(
                reused,
                &policy(),
                history(I::Failed, &[prior(A::Failed)]),
                &candidates,
                NOW
            ),
            Err(RouteError::StartBlocked),
        );
    }
    assert_eq!(
        select_route(
            new_request,
            &policy(),
            history(I::Failed, &[prior(A::Failed)]),
            &candidates,
            DEADLINE
        ),
        Err(RouteError::StartBlocked),
    );
}

#[test]
fn evidence_checks_every_signed_identity_and_value() {
    type Change = fn(&mut InquiryClaims);
    let mismatches: [(EvidenceError, Change); 15] = [
        (EvidenceError::Tenant, |c| {
            c.payment.tenant = tenant(6, EnvironmentMode::Test)
        }),
        (EvidenceError::Mode, |c| {
            c.payment.tenant = tenant(1, EnvironmentMode::Live)
        }),
        (EvidenceError::Mode, |c| {
            c.evidence.namespace.mode = EnvironmentMode::Live
        }),
        (EvidenceError::Operation, |c| {
            c.payment.operation_id = OperationId::new(id(8))
        }),
        (EvidenceError::Attempt, |c| {
            c.payment.attempt_id = AttemptId::new(id(8))
        }),
        (EvidenceError::Order, |c| {
            c.payment.order_id = OrderId::new(id(8))
        }),
        (EvidenceError::OrderReference, |c| {
            c.payment.order_reference.push('x')
        }),
        (EvidenceError::Provider, |c| {
            c.evidence.namespace.provider.push('x')
        }),
        (EvidenceError::Account, |c| {
            c.evidence.namespace.account_ref.push('x')
        }),
        (EvidenceError::Beneficiary, |c| {
            c.payment.beneficiary.push('x')
        }),
        (EvidenceError::Amount, |c| c.evidence.amount = money(499)),
        (EvidenceError::Currency, |c| c.currency_code = "USD".into()),
        (EvidenceError::Source, |c| c.source = "webhook".into()),
        (EvidenceError::Key, |c| c.key_id.push('x')),
        (EvidenceError::CreditIdentity, |c| {
            c.evidence.provider_credit_id = " credit ".into()
        }),
    ];
    let expected = expected();
    for (error, change) in mismatches {
        let mut input = claims(&expected, N::Succeeded, "credit");
        change(&mut input);
        assert_eq!(verify(&expected, input), Err(error));
    }
    let input = claims(&expected, N::Succeeded, "credit");
    assert_eq!(
        verify_inquiry(
            &Authenticator(input),
            &expected,
            InquiryTimePolicy {
                now: NOW,
                max_age: 10,
                max_future_skew: 2
            },
            b"unsigned-success",
        ),
        Err(EvidenceError::Authentication),
    );
}

#[test]
fn inquiry_finality_and_freshness_matrices() {
    let expected = expected();
    for outcome in [N::Pending, N::Unknown, N::Failed, N::Succeeded] {
        for is_final in [false, true] {
            for no_credit in [false, true] {
                let credit = if outcome == N::Succeeded {
                    "credit"
                } else {
                    ""
                };
                let mut input = claims(&expected, outcome, credit);
                input.evidence.is_final = is_final;
                input.definitive_no_credit = no_credit;
                let verdict = verify(&expected, input);
                match (is_final, outcome, no_credit) {
                    (false, _, false) => assert_eq!(verdict, Ok(InquiryObservation::Unresolved)),
                    (true, N::Succeeded, false) | (true, N::Failed, true) => {
                        assert!(matches!(verdict, Ok(InquiryObservation::Final(_))));
                    }
                    _ => assert_eq!(verdict, Err(EvidenceError::Finality)),
                }
            }
        }
    }

    for (signed_at, valid) in [
        (NOW - 10, true),
        (NOW - 11, false),
        (NOW + 2, true),
        (NOW + 3, false),
    ] {
        let mut input = claims(&expected, N::Succeeded, "credit");
        input.signed_at = signed_at;
        let verdict = verify(&expected, input);
        if valid {
            assert!(verdict.is_ok());
        } else {
            assert_eq!(verdict, Err(EvidenceError::Timestamp));
        }
    }
    assert_eq!(
        verify(&expected, claims(&expected, N::Succeeded, "")),
        Err(EvidenceError::CreditIdentity)
    );
    assert_eq!(
        verify(&expected, claims(&expected, N::Failed, "unexpected-credit")),
        Err(EvidenceError::CreditIdentity)
    );
}

#[test]
fn dispatch_failure_classification_cannot_turn_unknown_into_a_retry() {
    let frozen = route(provider("bank-a"));
    let version = &frozen.policy().version;
    let rules = [
        RejectionRule {
            code: "decline",
            action: RejectionAction::NoCredit,
        },
        RejectionRule {
            code: "action",
            action: RejectionAction::CustomerAction,
        },
        RejectionRule {
            code: "retry",
            action: RejectionAction::RetrySameOperation,
        },
        RejectionRule {
            code: "review",
            action: RejectionAction::InquiryOnly,
        },
        RejectionRule {
            code: "dup",
            action: RejectionAction::NoCredit,
        },
        RejectionRule {
            code: "dup",
            action: RejectionAction::InquiryOnly,
        },
    ];
    let cases = [
        (
            DispatchFailure::ProvenUnsent,
            DispatchDecision::RetrySameOperation,
        ),
        (
            DispatchFailure::Ambiguous,
            DispatchDecision::InquireOriginal,
        ),
        (
            DispatchFailure::AuthenticatedRejection("decline"),
            DispatchDecision::RetireNoCredit,
        ),
        (
            DispatchFailure::AuthenticatedRejection("action"),
            DispatchDecision::AwaitCustomer,
        ),
        (
            DispatchFailure::AuthenticatedRejection("retry"),
            DispatchDecision::RetrySameOperation,
        ),
        (
            DispatchFailure::AuthenticatedRejection("review"),
            DispatchDecision::InquireOriginal,
        ),
        (
            DispatchFailure::AuthenticatedRejection("unmapped"),
            DispatchDecision::InquireOriginal,
        ),
        (
            DispatchFailure::AuthenticatedRejection("dup"),
            DispatchDecision::InquireOriginal,
        ),
        (
            DispatchFailure::AuthenticatedRejection(""),
            DispatchDecision::InquireOriginal,
        ),
    ];
    let dispatch = DispatchTarget {
        attempt_id: request().attempt_id,
        operation_id: request().operation_id,
        attempt: A::Dispatched,
        intent: I::Processing,
        order: window(O::Open),
        now: NOW,
        other_attempts: &[],
    };
    let classify = |attempt, now, version, failure| {
        classify_dispatch_failure(
            DispatchTarget {
                attempt,
                now,
                ..dispatch
            },
            &frozen,
            RejectionPolicy {
                version,
                rules: &rules,
            },
            failure,
        )
    };
    for (failure, expected) in cases {
        for state in ATTEMPTS {
            let result = classify(state, NOW, version, failure);
            match state {
                A::Dispatched => assert_eq!(result, expected),
                A::Pending | A::Unknown => assert_eq!(result, DispatchDecision::InquireOriginal),
                A::Created if failure == DispatchFailure::ProvenUnsent => {
                    assert_eq!(result, DispatchDecision::RetrySameOperation);
                }
                _ => assert_eq!(result, DispatchDecision::Stop),
            }
        }
    }
    assert_eq!(
        classify(
            A::Dispatched,
            NOW,
            "stale-policy",
            DispatchFailure::AuthenticatedRejection("decline")
        ),
        DispatchDecision::InquireOriginal,
    );
    assert_eq!(
        classify(
            A::Dispatched,
            DEADLINE,
            version,
            DispatchFailure::ProvenUnsent
        ),
        DispatchDecision::RetireUnsent,
    );
    assert_eq!(
        classify(
            A::Dispatched,
            DEADLINE,
            version,
            DispatchFailure::AuthenticatedRejection("retry")
        ),
        DispatchDecision::InquireOriginal,
    );
    assert_eq!(
        classify_dispatch_failure(
            DispatchTarget {
                operation_id: OperationId::new(id(90)),
                ..dispatch
            },
            &frozen,
            RejectionPolicy {
                version,
                rules: &rules
            },
            DispatchFailure::AuthenticatedRejection("retry"),
        ),
        DispatchDecision::Stop,
    );
    assert_eq!(
        classify_dispatch_failure(
            DispatchTarget {
                other_attempts: &[A::Unknown],
                ..dispatch
            },
            &frozen,
            RejectionPolicy {
                version,
                rules: &rules
            },
            DispatchFailure::AuthenticatedRejection("retry"),
        ),
        DispatchDecision::InquireOriginal,
    );
    let mut non_idempotent = provider("legacy");
    non_idempotent.capabilities.supports_idempotent_initiation = false;
    let legacy = route(non_idempotent);
    assert_eq!(
        classify_dispatch_failure(
            dispatch,
            &legacy,
            RejectionPolicy {
                version,
                rules: &rules
            },
            DispatchFailure::AuthenticatedRejection("retry"),
        ),
        DispatchDecision::InquireOriginal,
    );
}

#[test]
fn inquiry_backoff_caps_delay_and_escalates_without_retiring_attempt() {
    use InquirySchedule as D;
    let backoff = InquiryBackoff::new(5, 12, 6).unwrap();
    assert!(InquiryBackoff::new(0, 12, 6).is_none());
    assert!(InquiryBackoff::new(5, 4, 6).is_none());
    assert!(InquiryBackoff::new(5, 12, 0).is_none());
    for status in ATTEMPTS {
        let initial = backoff.schedule(status, 0, None, NOW);
        let expected = if matches!(status, A::Dispatched | A::Pending | A::Unknown) {
            D::InquireOriginal
        } else {
            D::Stop
        };
        assert_eq!(initial, expected);
    }
    for (completed, delay) in [(1, 5), (2, 10), (3, 12), (5, 12)] {
        assert_eq!(
            backoff.schedule(A::Unknown, completed, Some(NOW), NOW + delay - 1),
            D::WaitUntil(NOW + delay)
        );
        assert_eq!(
            backoff.schedule(A::Unknown, completed, Some(NOW), NOW + delay),
            D::InquireOriginal
        );
    }
    assert_eq!(backoff.schedule(A::Unknown, 6, Some(NOW), NOW), D::Escalate);
    assert_eq!(backoff.schedule(A::Unknown, 1, None, NOW), D::Escalate);
    assert_eq!(
        backoff.schedule(A::Unknown, 1, Some(NOW + 1), NOW),
        D::Escalate
    );
    assert_eq!(
        backoff.schedule(A::Unknown, 1, Some(u64::MAX), u64::MAX),
        D::Escalate
    );
    let large = InquiryBackoff::new(5, 12, u32::MAX).unwrap();
    assert_eq!(
        large.schedule(A::Unknown, u32::MAX - 1, Some(NOW), NOW),
        D::WaitUntil(NOW + 12)
    );
}

#[test]
fn lost_response_recovers_original_late_credit_once_then_separates_real_excess() {
    let expected = expected();
    let waiting = transition_attempt(A::Dispatched, AttemptEvent::OutcomeUnknown).unwrap();
    let mut waiting_target = target(&expected);
    waiting_target.attempt = waiting.next();
    waiting_target.now = DEADLINE;
    assert!(!can_start_attempt(
        waiting_target.order,
        NOW,
        I::Failed,
        &[waiting.next()]
    ));
    assert_eq!(
        InquiryBackoff::new(1, 8, 4)
            .unwrap()
            .schedule(waiting.next(), 0, None, NOW),
        InquirySchedule::InquireOriginal,
    );

    let credit = verified(&expected, N::Succeeded, "credit-1");
    let Resolution::Captured { claim, order } = resolve_inquiry(waiting_target, &credit, None)
    else {
        panic!("expected late capture");
    };
    assert_eq!(claim.payment.operation_id, expected.payment.operation_id);
    assert_eq!(
        order,
        OrderTransition {
            next: O::Expired,
            late_credit: true
        }
    );
    let allowed = RecoveryTarget {
        fulfill_late: true,
        ..waiting_target
    };
    assert!(matches!(
        resolve_inquiry(allowed, &credit, None),
        Resolution::Captured {
            order: OrderTransition {
                next: O::Closed,
                late_credit: true
            },
            ..
        }
    ));

    let paid = RecoveryTarget {
        attempt: A::Succeeded,
        intent: I::Paid,
        ..waiting_target
    };
    let mut repeated = claims(&expected, N::Succeeded, "credit-1");
    repeated.evidence.evidence_id = EvidenceId::new(id(42));
    repeated.evidence.raw_sha256 = [21; 32];
    let InquiryObservation::Final(repeated) = verify(&expected, repeated).unwrap() else {
        panic!("expected final");
    };
    assert_eq!(
        resolve_inquiry(paid, &repeated, Some(&claim)),
        Resolution::NoChange
    );

    let second = verified(&expected, N::Succeeded, "credit-2");
    let Resolution::ExcessCredit {
        claim: excess,
        mark_attempt_succeeded: false,
    } = resolve_inquiry(paid, &second, None)
    else {
        panic!("expected distinct excess credit");
    };
    assert_ne!(excess.provider_credit_id, claim.provider_credit_id);
    assert_eq!(
        claim.amount.checked_add(excess.amount).unwrap(),
        money(1000)
    );
    assert_eq!(
        resolve_inquiry(paid, &second, Some(&excess)),
        Resolution::NoChange
    );
    assert_eq!(
        resolve_inquiry(paid, &second, Some(&claim)),
        Resolution::Review(RecoveryReview::ClaimLookupMismatch),
    );
    let conflict = CreditClaim {
        payment: PaymentIdentity {
            tenant: tenant(6, EnvironmentMode::Test),
            ..claim.payment.clone()
        },
        ..claim
    };
    assert_eq!(
        resolve_inquiry(paid, &credit, Some(&conflict)),
        Resolution::Review(RecoveryReview::CreditOwnedElsewhere),
    );
}

#[test]
fn recovery_checks_the_current_owner_and_never_downgrades_a_paid_intent() {
    let expected = expected();
    let original = target(&expected);
    let failed = verified(&expected, N::Failed, "");
    assert_eq!(resolve_inquiry(original, &failed, None), Resolution::Failed);
    let old = RecoveryTarget {
        attempt: A::Failed,
        intent: I::Failed,
        ..original
    };
    assert_eq!(resolve_inquiry(old, &failed, None), Resolution::NoChange);
    assert!(can_start_attempt(
        old.order,
        old.now,
        old.intent,
        &[old.attempt]
    ));
    let paid = RecoveryTarget {
        intent: I::Paid,
        attempt: A::Succeeded,
        ..original
    };
    assert_eq!(
        resolve_inquiry(paid, &failed, None),
        Resolution::Review(RecoveryReview::ContradictoryFailure)
    );

    let credit = verified(&expected, N::Succeeded, "credit");
    let obsolete = RecoveryTarget {
        active_attempt: Some(AttemptId::new(id(77))),
        ..original
    };
    assert_eq!(
        resolve_inquiry(obsolete, &failed, None),
        Resolution::Review(RecoveryReview::ContradictoryFailure)
    );
    assert!(matches!(
        resolve_inquiry(obsolete, &credit, None),
        Resolution::UnexpectedCredit { .. }
    ));
    assert!(matches!(
        resolve_inquiry(old, &credit, None),
        Resolution::UnexpectedCredit { .. }
    ));
    let changed = ExpectedInquiry {
        amount: money(501),
        ..expected.clone()
    };
    assert_eq!(
        resolve_inquiry(target(&changed), &credit, None),
        Resolution::Review(RecoveryReview::EvidenceTargetChanged)
    );

    let awaiting = RecoveryTarget {
        attempt: A::Dispatched,
        ..original
    };
    assert!(matches!(
        resolve_inquiry(awaiting, &credit, None),
        Resolution::Captured { .. }
    ));
    assert!(matches!(
        resolve_inquiry(
            RecoveryTarget {
                intent: I::Paid,
                ..awaiting
            },
            &credit,
            None
        ),
        Resolution::ExcessCredit {
            mark_attempt_succeeded: true,
            ..
        },
    ));
}
