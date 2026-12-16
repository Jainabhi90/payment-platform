use super::*;
use AttemptStatus as A;
use IntentStatus as I;
use NormalizedOutcome as N;
use OrderStatus as O;

const ATTEMPTS: [A; 6] = [
    A::Created,
    A::Dispatched,
    A::Pending,
    A::Unknown,
    A::Failed,
    A::Succeeded,
];
const INTENTS: [I; 5] = [
    I::Unpaid,
    I::Processing,
    I::ActionRequired,
    I::Failed,
    I::Paid,
];
const ORDERS: [O; 3] = [O::Open, O::Expired, O::Closed];

fn inquiry(outcome: N) -> AttemptEvent<'static> {
    AttemptEvent::Inquiry {
        outcome,
        is_final: true,
        authenticated_and_matched: true,
        definitive_no_credit: outcome == N::Failed,
    }
}

fn expect_attempt(from: A, event: AttemptEvent<'_>, expected: Option<A>) {
    let result = transition_attempt(from, event);
    match expected {
        Some(next) => assert_eq!(
            result.map(AttemptTransition::next),
            Ok(next),
            "{from:?} {event:?}"
        ),
        None => assert!(result.is_err(), "{from:?} {event:?}: {result:?}"),
    }
}

#[test]
fn attempt_transition_matrix() {
    for (from, pending, unknown, rejected, unsent) in [
        (A::Created, None, None, None, Some(A::Failed)),
        (
            A::Dispatched,
            Some(A::Pending),
            Some(A::Unknown),
            Some(A::Failed),
            Some(A::Failed),
        ),
        (A::Pending, None, None, None, None),
        (A::Unknown, None, None, None, None),
        (A::Failed, None, None, None, None),
        (A::Succeeded, None, None, None, None),
    ] {
        expect_attempt(from, AttemptEvent::ProviderPending, pending);
        expect_attempt(from, AttemptEvent::OutcomeUnknown, unknown);
        expect_attempt(from, AttemptEvent::DefinitiveRejection, rejected);
        expect_attempt(from, AttemptEvent::ProvenNeverDispatched, unsent);
    }
}

#[test]
fn inquiry_matrix_requires_final_authenticated_matching_evidence() {
    for from in ATTEMPTS {
        for (outcome, terminal) in [
            (N::Pending, None),
            (N::Unknown, None),
            (N::Failed, Some(A::Failed)),
            (N::Succeeded, Some(A::Succeeded)),
        ] {
            for is_final in [false, true] {
                for authenticated_and_matched in [false, true] {
                    for definitive_no_credit in [false, true] {
                        let expected = if matches!(from, A::Pending | A::Unknown)
                            && is_final
                            && authenticated_and_matched
                            && definitive_no_credit == (outcome == N::Failed)
                        {
                            terminal
                        } else {
                            None
                        };
                        expect_attempt(
                            from,
                            AttemptEvent::Inquiry {
                                outcome,
                                is_final,
                                authenticated_and_matched,
                                definitive_no_credit,
                            },
                            expected,
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn dispatch_matrix_checks_collection_and_every_other_attempt() {
    for from in ATTEMPTS {
        for order in ORDERS {
            for intent in INTENTS {
                let check = |other_attempts: &[A], retired| {
                    let expected = (from == A::Created
                        && order == O::Open
                        && intent == I::Processing
                        && retired)
                        .then_some(A::Dispatched);
                    expect_attempt(
                        from,
                        AttemptEvent::Dispatch {
                            order,
                            intent,
                            other_attempts,
                        },
                        expected,
                    );
                };
                check(&[], true);
                for other in ATTEMPTS {
                    check(&[other], other == A::Failed);
                    check(&[other, A::Failed], other == A::Failed);
                    check(&[A::Failed, other], other == A::Failed);
                }
            }
        }
    }
}

#[test]
fn start_and_retry_matrix_checks_every_prior_attempt() {
    for order in ORDERS {
        for intent in INTENTS {
            let check = |prior_attempts: &[A], retired| {
                let expected = order == O::Open
                    && ((intent == I::Unpaid && prior_attempts.is_empty())
                        || (intent == I::Failed && retired));
                assert_eq!(
                    can_start_attempt(order, intent, prior_attempts),
                    expected,
                    "{order:?} {intent:?} {prior_attempts:?}"
                );
                let result = transition_intent(
                    intent,
                    IntentEvent::StartAttempt {
                        order,
                        prior_attempts,
                    },
                );
                if expected {
                    assert_eq!(result, Ok(I::Processing));
                } else {
                    assert!(result.is_err(), "{order:?} {intent:?} {prior_attempts:?}");
                }
            };
            check(&[], false);
            for prior in ATTEMPTS {
                let retired = prior == A::Failed;
                check(&[prior], retired);
                check(&[prior, A::Failed], retired);
                check(&[A::Failed, prior], retired);
            }
        }
    }
}

#[test]
fn intent_event_matrix() {
    let paid = transition_attempt(A::Unknown, inquiry(N::Succeeded)).unwrap();
    let failed = transition_attempt(A::Pending, inquiry(N::Failed)).unwrap();
    let pending = transition_attempt(A::Dispatched, AttemptEvent::ProviderPending).unwrap();
    let unknown = transition_attempt(A::Dispatched, AttemptEvent::OutcomeUnknown).unwrap();
    let dispatched = transition_attempt(
        A::Created,
        AttemptEvent::Dispatch {
            order: O::Open,
            intent: I::Processing,
            other_attempts: &[],
        },
    )
    .unwrap();

    for (from, action, resume, success, failure) in [
        (I::Unpaid, None, None, None, None),
        (
            I::Processing,
            Some(I::ActionRequired),
            None,
            Some(I::Paid),
            Some(I::Failed),
        ),
        (
            I::ActionRequired,
            None,
            Some(I::Processing),
            Some(I::Paid),
            Some(I::Failed),
        ),
        (I::Failed, None, None, None, None),
        (I::Paid, None, None, None, None),
    ] {
        for (event, expected) in [
            (IntentEvent::RequireAction, action),
            (IntentEvent::ResumeAfterAction, resume),
            (IntentEvent::AttemptResolved(paid), success),
            (IntentEvent::AttemptResolved(failed), failure),
            (IntentEvent::AttemptResolved(pending), None),
            (IntentEvent::AttemptResolved(unknown), None),
            (IntentEvent::AttemptResolved(dispatched), None),
        ] {
            let result = transition_intent(from, event);
            match expected {
                Some(next) => assert_eq!(result, Ok(next), "{from:?} {event:?}"),
                None => assert!(result.is_err(), "{from:?} {event:?}: {result:?}"),
            }
        }
    }
}

#[test]
fn order_event_matrix() {
    let credit = transition_attempt(A::Pending, inquiry(N::Succeeded)).unwrap();
    let failure = transition_attempt(A::Pending, inquiry(N::Failed)).unwrap();
    let pending = transition_attempt(A::Dispatched, AttemptEvent::ProviderPending).unwrap();
    let unknown = transition_attempt(A::Dispatched, AttemptEvent::OutcomeUnknown).unwrap();
    let dispatched = transition_attempt(
        A::Created,
        AttemptEvent::Dispatch {
            order: O::Open,
            intent: I::Processing,
            other_attempts: &[],
        },
    )
    .unwrap();

    for from in ORDERS {
        let expired = transition_order(from, OrderEvent::Expire);
        if from == O::Open {
            assert_eq!(
                expired,
                Ok(OrderTransition {
                    next: O::Expired,
                    late_credit: false
                })
            );
        } else {
            assert!(expired.is_err(), "{from:?}");
        }
        for fulfill_late in [false, true] {
            for attempt in [credit, failure, pending, unknown, dispatched] {
                let event = OrderEvent::CreditConfirmed {
                    attempt,
                    fulfill_late,
                };
                let result = transition_order(from, event);
                match (from, attempt.next(), fulfill_late) {
                    (O::Open, A::Succeeded, _) => {
                        assert_eq!(
                            result,
                            Ok(OrderTransition {
                                next: O::Closed,
                                late_credit: false
                            })
                        );
                    }
                    (O::Expired, A::Succeeded, false) => {
                        assert_eq!(
                            result,
                            Ok(OrderTransition {
                                next: O::Expired,
                                late_credit: true
                            })
                        );
                    }
                    (O::Expired, A::Succeeded, true) => {
                        assert_eq!(
                            result,
                            Ok(OrderTransition {
                                next: O::Closed,
                                late_credit: true
                            })
                        );
                    }
                    _ => assert!(result.is_err(), "{from:?} {event:?}: {result:?}"),
                }
            }
        }
    }
}

#[test]
fn unknown_blocks_fallback_until_inquiry_proves_no_credit() {
    let unknown = transition_attempt(A::Dispatched, AttemptEvent::OutcomeUnknown).unwrap();
    assert!(!can_start_attempt(
        O::Open,
        I::Failed,
        &[A::Failed, unknown.next()]
    ));

    let failure = transition_attempt(unknown.next(), inquiry(N::Failed)).unwrap();
    let intent = transition_intent(I::Processing, IntentEvent::AttemptResolved(failure)).unwrap();
    assert!(can_start_attempt(
        O::Open,
        intent,
        &[A::Failed, failure.next()]
    ));
}

#[test]
fn unknown_credit_after_expiry_can_be_paid_without_fulfilling() {
    let unknown = transition_attempt(A::Dispatched, AttemptEvent::OutcomeUnknown).unwrap();
    let order = transition_order(O::Open, OrderEvent::Expire).unwrap();
    let credit = transition_attempt(unknown.next(), inquiry(N::Succeeded)).unwrap();

    let paid = transition_intent(I::Processing, IntentEvent::AttemptResolved(credit)).unwrap();
    let order = transition_order(
        order.next,
        OrderEvent::CreditConfirmed {
            attempt: credit,
            fulfill_late: false,
        },
    )
    .unwrap();

    assert_eq!(paid, I::Paid);
    assert_eq!(
        order,
        OrderTransition {
            next: O::Expired,
            late_credit: true
        }
    );
    assert!(!can_start_attempt(order.next, paid, &[credit.next()]));
    assert!(transition_attempt(credit.next(), inquiry(N::Failed)).is_err());
}

#[test]
fn illegal_transition_reports_the_dimension_and_states() {
    assert_eq!(
        transition_attempt(A::Unknown, AttemptEvent::DefinitiveRejection),
        Err(InvalidStateTransition {
            dimension: "attempt",
            from: "UNKNOWN",
            to: "FAILED"
        }),
    );
}
