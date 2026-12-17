//! Pure payment rules. Application commands supply scoped state and verified evidence.

pub mod evidence;
pub mod orchestration;
pub mod recovery;
pub mod refund;
pub mod routing;

use crate::{AttemptStatus, IntentStatus, InvalidStateTransition, OrderStatus};

/// Server-side order expiry in UTC epoch seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderWindow {
    pub status: OrderStatus,
    pub expires_at: u64,
}

impl OrderWindow {
    pub fn at(self, now: u64) -> OrderStatus {
        if self.status == OrderStatus::Open && now >= self.expires_at {
            OrderStatus::Expired
        } else {
            self.status
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum AttemptEvent<'a> {
    /// The attempt and its stable operation ID must already be durable.
    Dispatch {
        order: OrderWindow,
        now: u64,
        intent: IntentStatus,
        other_attempts: &'a [AttemptStatus],
    },
    ProviderPending,
    OutcomeUnknown,
    /// An authenticated dispatch response classified as definitive no-credit.
    DefinitiveRejection,
    /// The original operation is proven unsent and is retired before any new attempt.
    ProvenNeverDispatched,
}

/// An accepted attempt transition. Pass it only to the order and intent owning the attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttemptTransition {
    next: AttemptStatus,
}

impl AttemptTransition {
    pub const fn next(self) -> AttemptStatus {
        self.next
    }
}

pub fn transition_attempt(
    current: AttemptStatus,
    event: AttemptEvent<'_>,
) -> Result<AttemptTransition, InvalidStateTransition> {
    use AttemptStatus as S;

    let (next, guard) = match event {
        AttemptEvent::Dispatch {
            order,
            now,
            intent,
            other_attempts,
        } => (
            S::Dispatched,
            order.at(now) == OrderStatus::Open
                && intent == IntentStatus::Processing
                && all_attempts_retired(other_attempts),
        ),
        AttemptEvent::ProviderPending => (S::Pending, true),
        AttemptEvent::OutcomeUnknown => (S::Unknown, true),
        AttemptEvent::DefinitiveRejection => (S::Failed, current == S::Dispatched),
        AttemptEvent::ProvenNeverDispatched => {
            (S::Failed, matches!(current, S::Created | S::Dispatched))
        }
    };

    if guard && current.can_transition_to(next) {
        Ok(AttemptTransition { next })
    } else {
        Err(invalid(
            "attempt",
            attempt_name(current),
            attempt_name(next),
        ))
    }
}

#[derive(Debug, Clone, Copy)]
pub enum IntentEvent<'a> {
    StartAttempt {
        order: OrderWindow,
        now: u64,
        prior_attempts: &'a [AttemptStatus],
    },
    RequireAction,
    ResumeAfterAction,
    AttemptResolved(AttemptTransition),
}

/// Evaluate under the same lock as the new attempt reservation, with every prior attempt.
pub fn can_start_attempt(
    order: OrderWindow,
    now: u64,
    intent: IntentStatus,
    prior_attempts: &[AttemptStatus],
) -> bool {
    start_is_allowed(order.at(now), intent, prior_attempts.iter().copied())
}

fn start_is_allowed(
    order: OrderStatus,
    intent: IntentStatus,
    mut prior_attempts: impl Iterator<Item = AttemptStatus>,
) -> bool {
    order == OrderStatus::Open
        && match intent {
            IntentStatus::Unpaid => prior_attempts.next().is_none(),
            IntentStatus::Failed => {
                prior_attempts.next() == Some(AttemptStatus::Failed)
                    && prior_attempts.all(|status| status == AttemptStatus::Failed)
            }
            _ => false,
        }
}

/// Only the recovery module can apply verified inquiry results to an attempt.
fn resolve_verified_attempt(
    current: AttemptStatus,
    next: AttemptStatus,
) -> Result<AttemptTransition, InvalidStateTransition> {
    use AttemptStatus as S;
    if matches!(current, S::Dispatched | S::Pending | S::Unknown)
        && matches!(next, S::Failed | S::Succeeded)
    {
        Ok(AttemptTransition { next })
    } else {
        Err(invalid(
            "attempt",
            attempt_name(current),
            attempt_name(next),
        ))
    }
}

pub fn transition_intent(
    current: IntentStatus,
    event: IntentEvent<'_>,
) -> Result<IntentStatus, InvalidStateTransition> {
    use IntentStatus as S;

    let (next, guard) = match event {
        IntentEvent::StartAttempt {
            order,
            now,
            prior_attempts,
        } => (
            S::Processing,
            can_start_attempt(order, now, current, prior_attempts),
        ),
        IntentEvent::RequireAction => (S::ActionRequired, current == S::Processing),
        // Resume the same attempt. The dispatch guard still applies to any send.
        IntentEvent::ResumeAfterAction => (S::Processing, current == S::ActionRequired),
        IntentEvent::AttemptResolved(attempt) => match attempt.next() {
            AttemptStatus::Succeeded => (S::Paid, is_collecting(current)),
            AttemptStatus::Failed => (S::Failed, is_collecting(current)),
            _ => return Err(invalid("intent", intent_name(current), "ATTEMPT_RESOLVED")),
        },
    };

    if guard && current.can_transition_to(next) {
        Ok(next)
    } else {
        Err(invalid("intent", intent_name(current), intent_name(next)))
    }
}

#[derive(Debug, Clone, Copy)]
pub enum OrderEvent {
    Expire,
    CreditConfirmed {
        attempt: AttemptTransition,
        fulfill_late: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderTransition {
    pub next: OrderStatus,
    pub late_credit: bool,
}

pub fn transition_order(
    order: OrderWindow,
    now: u64,
    event: OrderEvent,
) -> Result<OrderTransition, InvalidStateTransition> {
    use OrderStatus as S;

    let current = order.at(now);
    match (current, event) {
        (S::Expired, OrderEvent::Expire) if order.status == S::Open => Ok(OrderTransition {
            next: S::Expired,
            late_credit: false,
        }),
        (
            S::Open | S::Expired,
            OrderEvent::CreditConfirmed {
                attempt:
                    AttemptTransition {
                        next: AttemptStatus::Succeeded,
                    },
                fulfill_late,
            },
        ) => {
            let late_credit = current == S::Expired;
            Ok(OrderTransition {
                next: if late_credit && !fulfill_late {
                    S::Expired
                } else {
                    S::Closed
                },
                late_credit,
            })
        }
        (_, OrderEvent::Expire) => Err(invalid("order", order_name(current), "EXPIRED")),
        (_, OrderEvent::CreditConfirmed { .. }) => {
            Err(invalid("order", order_name(current), "CREDIT_CONFIRMED"))
        }
    }
}

fn is_collecting(intent: IntentStatus) -> bool {
    matches!(
        intent,
        IntentStatus::Processing | IntentStatus::ActionRequired
    )
}

fn all_attempts_retired(attempts: &[AttemptStatus]) -> bool {
    attempts
        .iter()
        .all(|status| *status == AttemptStatus::Failed)
}

fn invalid(
    dimension: &'static str,
    from: &'static str,
    to: &'static str,
) -> InvalidStateTransition {
    InvalidStateTransition {
        dimension,
        from,
        to,
    }
}

fn order_name(status: OrderStatus) -> &'static str {
    match status {
        OrderStatus::Open => "OPEN",
        OrderStatus::Expired => "EXPIRED",
        OrderStatus::Closed => "CLOSED",
    }
}

fn intent_name(status: IntentStatus) -> &'static str {
    match status {
        IntentStatus::Unpaid => "UNPAID",
        IntentStatus::Processing => "PROCESSING",
        IntentStatus::ActionRequired => "ACTION_REQUIRED",
        IntentStatus::Failed => "FAILED",
        IntentStatus::Paid => "PAID",
    }
}

fn attempt_name(status: AttemptStatus) -> &'static str {
    match status {
        AttemptStatus::Created => "CREATED",
        AttemptStatus::Dispatched => "DISPATCHED",
        AttemptStatus::Pending => "PENDING",
        AttemptStatus::Unknown => "UNKNOWN",
        AttemptStatus::Failed => "FAILED",
        AttemptStatus::Succeeded => "SUCCEEDED",
    }
}

#[cfg(test)]
mod tests;
