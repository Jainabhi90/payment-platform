use core::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OrderStatus {
    Open,
    Expired,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IntentStatus {
    Unpaid,
    Processing,
    ActionRequired,
    Failed,
    Paid,
}

impl IntentStatus {
    /// `PAID` is terminal for collection; refunds are tracked in `RefundStatus`.
    /// `FAILED -> PROCESSING` is permitted on a safe new attempt.
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (
                Self::Unpaid,
                Self::Processing | Self::ActionRequired | Self::Failed | Self::Paid
            ) | (
                Self::Processing,
                Self::ActionRequired | Self::Failed | Self::Paid
            ) | (
                Self::ActionRequired,
                Self::Processing | Self::Failed | Self::Paid
            ) | (Self::Failed, Self::Processing)
        )
    }

    pub const fn is_terminal_collection(self) -> bool {
        matches!(self, Self::Paid)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AttemptStatus {
    Created,
    Dispatched,
    Pending,
    Unknown,
    Failed,
    Succeeded,
}

impl AttemptStatus {
    /// Matches `docs/payment-lifecycle.md`:
    /// `UNKNOWN` and `PENDING` resolve only via authenticated final inquiry.
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Created, Self::Dispatched | Self::Failed)
                | (
                    Self::Dispatched,
                    Self::Pending | Self::Unknown | Self::Failed
                )
                | (Self::Pending, Self::Succeeded | Self::Failed)
                | (Self::Unknown, Self::Succeeded | Self::Failed)
        )
    }

    /// `UNKNOWN`, `PENDING`, `DISPATCHED`, or `SUCCEEDED` attempts block fallback
    /// to another provider to prevent double charges.
    pub const fn blocks_provider_fallback(self) -> bool {
        matches!(
            self,
            Self::Dispatched | Self::Pending | Self::Unknown | Self::Succeeded
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefundStatus {
    Requested,
    Submitting,
    Pending,
    Unknown,
    Succeeded,
    Failed,
    Rejected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SettlementStatus {
    Expected,
    Scheduled,
    Processing,
    PaidOut,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReconStatus {
    Open,
    Partial,
    Matched,
    Exception,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReviewCaseStatus {
    Open,
    Investigating,
    AwaitingEvidence,
    AwaitingApproval,
    Resolved,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidStateTransition {
    pub dimension: &'static str,
    pub from: &'static str,
    pub to: &'static str,
}

impl fmt::Display for InvalidStateTransition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid {} transition from {} to {}",
            self.dimension, self.from, self.to
        )
    }
}

impl std::error::Error for InvalidStateTransition {}
