//! Policy-neutral fixed-amount payment link & last-slot reservation rules (`LNK-01` – `LNK-02`).

use core::fmt;

use crate::Money;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaymentLinkStatus {
    Active,
    Revoked,
}

impl PaymentLinkStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Revoked => "REVOKED",
        }
    }
}

/// Reservation lifecycle states.
///
/// Note: `VerifiedPaid` and `ReleasedFailed` are retained here as future domain
/// contract states only; persistence transitions to those terminal states are
/// deferred until integration with authoritative payment/evidence verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaymentLinkReservationStatus {
    Reserved,
    UnknownHeld,
    VerifiedPaid,
    ReleasedFailed,
}

impl PaymentLinkReservationStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "RESERVED",
            Self::UnknownHeld => "UNKNOWN_HELD",
            Self::VerifiedPaid => "VERIFIED_PAID",
            Self::ReleasedFailed => "RELEASED_FAILED",
        }
    }

    pub const fn holds_slot(self) -> bool {
        matches!(self, Self::Reserved | Self::UnknownHeld)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaymentLinkError {
    InvalidReferenceCode,
    InvalidAmount,
    InvalidMaxVerifiedPayments,
    Revoked,
    Expired,
    SlotLimitReached,
    InvalidReservationTransition {
        from: PaymentLinkReservationStatus,
        to: PaymentLinkReservationStatus,
    },
}

impl fmt::Display for PaymentLinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidReferenceCode => {
                f.write_str("payment link reference_code must not be blank")
            }
            Self::InvalidAmount => f.write_str("payment link amount must be strictly positive"),
            Self::InvalidMaxVerifiedPayments => {
                f.write_str("payment link max_verified_payments must be >= 1")
            }
            Self::Revoked => f.write_str("payment link is revoked"),
            Self::Expired => f.write_str("payment link is expired"),
            Self::SlotLimitReached => f.write_str("payment link slot limit reached"),
            Self::InvalidReservationTransition { from, to } => write!(
                f,
                "invalid link reservation transition: {} -> {}",
                from.as_str(),
                to.as_str()
            ),
        }
    }
}

impl std::error::Error for PaymentLinkError {}

/// Validates fixed-amount link creation inputs.
pub fn validate_link_creation(
    reference_code: &str,
    amount: Money,
    max_verified_payments: i32,
) -> Result<(), PaymentLinkError> {
    if reference_code.trim().is_empty() {
        return Err(PaymentLinkError::InvalidReferenceCode);
    }
    if amount.amount_minor() <= 0 {
        return Err(PaymentLinkError::InvalidAmount);
    }
    if max_verified_payments < 1 {
        return Err(PaymentLinkError::InvalidMaxVerifiedPayments);
    }
    Ok(())
}

/// Checks whether a link can accept a new slot reservation.
///
/// Active `Reserved` and `UnknownHeld` slots count against `max_verified_payments`
/// so `UNKNOWN` outcomes hold their slot until definitive resolution.
pub fn ensure_link_reservable(
    status: PaymentLinkStatus,
    is_expired: bool,
    max_verified_payments: i32,
    verified_paid_count: i32,
    active_reserved_count: i32,
) -> Result<(), PaymentLinkError> {
    if status == PaymentLinkStatus::Revoked {
        return Err(PaymentLinkError::Revoked);
    }
    if is_expired {
        return Err(PaymentLinkError::Expired);
    }
    if max_verified_payments < 1 || verified_paid_count < 0 || active_reserved_count < 0 {
        return Err(PaymentLinkError::InvalidMaxVerifiedPayments);
    }
    let committed = verified_paid_count.saturating_add(active_reserved_count);
    if committed >= max_verified_payments {
        return Err(PaymentLinkError::SlotLimitReached);
    }
    Ok(())
}

/// Enforces valid reservation transitions.
///
/// Note: there is no timeout-based release from `Reserved` or `UnknownHeld`;
/// only `VerifiedPaid` or `ReleasedFailed` (definitive no-credit failure)
/// resolves a held slot.
pub fn transition_reservation_status(
    from: PaymentLinkReservationStatus,
    to: PaymentLinkReservationStatus,
) -> Result<PaymentLinkReservationStatus, PaymentLinkError> {
    if from == to {
        return Ok(to);
    }
    match (from, to) {
        (PaymentLinkReservationStatus::Reserved, PaymentLinkReservationStatus::UnknownHeld)
        | (PaymentLinkReservationStatus::Reserved, PaymentLinkReservationStatus::VerifiedPaid)
        | (PaymentLinkReservationStatus::Reserved, PaymentLinkReservationStatus::ReleasedFailed)
        | (PaymentLinkReservationStatus::UnknownHeld, PaymentLinkReservationStatus::VerifiedPaid)
        | (
            PaymentLinkReservationStatus::UnknownHeld,
            PaymentLinkReservationStatus::ReleasedFailed,
        ) => Ok(to),
        _ => Err(PaymentLinkError::InvalidReservationTransition { from, to }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Currency;

    #[test]
    fn link_creation_and_last_slot_guards() {
        let amt = Money::new(50_000, Currency::Inr).expect("money");
        assert!(validate_link_creation("lnk-1", amt, 1).is_ok());
        assert_eq!(
            validate_link_creation("  ", amt, 1),
            Err(PaymentLinkError::InvalidReferenceCode)
        );
        assert_eq!(
            validate_link_creation("lnk-1", Money::new(0, Currency::Inr).expect("zero"), 1),
            Err(PaymentLinkError::InvalidAmount)
        );
        assert_eq!(
            validate_link_creation("lnk-1", amt, 0),
            Err(PaymentLinkError::InvalidMaxVerifiedPayments)
        );

        assert!(ensure_link_reservable(PaymentLinkStatus::Active, false, 2, 1, 0).is_ok());
        // Last slot held by UNKNOWN / active reservation blocks new reserve.
        assert_eq!(
            ensure_link_reservable(PaymentLinkStatus::Active, false, 2, 1, 1),
            Err(PaymentLinkError::SlotLimitReached)
        );
        assert_eq!(
            ensure_link_reservable(PaymentLinkStatus::Revoked, false, 2, 0, 0),
            Err(PaymentLinkError::Revoked)
        );
        assert_eq!(
            ensure_link_reservable(PaymentLinkStatus::Active, true, 2, 0, 0),
            Err(PaymentLinkError::Expired)
        );
    }

    #[test]
    fn unknown_held_only_resolves_to_paid_or_released_failed() {
        assert_eq!(
            transition_reservation_status(
                PaymentLinkReservationStatus::Reserved,
                PaymentLinkReservationStatus::UnknownHeld
            ),
            Ok(PaymentLinkReservationStatus::UnknownHeld)
        );
        assert_eq!(
            transition_reservation_status(
                PaymentLinkReservationStatus::UnknownHeld,
                PaymentLinkReservationStatus::VerifiedPaid
            ),
            Ok(PaymentLinkReservationStatus::VerifiedPaid)
        );
        assert_eq!(
            transition_reservation_status(
                PaymentLinkReservationStatus::UnknownHeld,
                PaymentLinkReservationStatus::ReleasedFailed
            ),
            Ok(PaymentLinkReservationStatus::ReleasedFailed)
        );
        assert!(
            transition_reservation_status(
                PaymentLinkReservationStatus::VerifiedPaid,
                PaymentLinkReservationStatus::ReleasedFailed
            )
            .is_err()
        );
        assert!(
            transition_reservation_status(
                PaymentLinkReservationStatus::ReleasedFailed,
                PaymentLinkReservationStatus::VerifiedPaid
            )
            .is_err()
        );
    }
}
