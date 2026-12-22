use core::fmt;
use core::future::Future;

use crate::evidence::{EconomicEventIdentity, NormalizedEvidence, NormalizedOutcome};
use crate::id::{AccountId, AttemptId, JournalId, OperationId, OrderId, RefundId};
use crate::money::{Currency, Money};
use crate::tenant::{EnvironmentMode, TenantContext};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PortError {
    Validation(String),
    CapabilityUnsupported(String),
    Conflict(String),
    TemporarilyUnavailable(String),
    ProviderRejected { code: String, message: String },
    Internal(String),
}

impl fmt::Display for PortError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(msg) => write!(f, "validation error: {msg}"),
            Self::CapabilityUnsupported(msg) => write!(f, "capability unsupported: {msg}"),
            Self::Conflict(msg) => write!(f, "conflict: {msg}"),
            Self::TemporarilyUnavailable(msg) => write!(f, "temporarily unavailable: {msg}"),
            Self::ProviderRejected { code, message } => {
                write!(f, "provider rejected ({code}): {message}")
            }
            Self::Internal(msg) => write!(f, "internal error: {msg}"),
        }
    }
}

impl std::error::Error for PortError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderCapabilities {
    pub provider_key: String,
    pub supported_currencies: Vec<Currency>,
    pub min_amount: Money,
    pub max_amount: Money,
    pub supports_authenticated_inquiry: bool,
    pub supports_idempotent_initiation: bool,
    pub supports_refunds: bool,
    pub supports_payouts: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitiatePaymentCmd {
    pub tenant: TenantContext,
    pub order_id: OrderId,
    pub attempt_id: AttemptId,
    pub operation_id: OperationId,
    pub idempotency_key: String,
    pub amount: Money,
    pub order_ref: String,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InquirePaymentQuery {
    pub tenant: TenantContext,
    pub attempt_id: AttemptId,
    pub operation_id: OperationId,
    pub provider_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InitiateRefundCmd {
    pub tenant: TenantContext,
    pub refund_id: RefundId,
    pub operation_id: OperationId,
    pub idempotency_key: String,
    pub amount: Money,
    pub provider_payment_ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InquireRefundQuery {
    pub tenant: TenantContext,
    pub refund_id: RefundId,
    pub operation_id: OperationId,
    pub provider_refund_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedProviderResponse {
    pub outcome: NormalizedOutcome,
    pub is_final: bool,
    pub provider_ref: Option<String>,
    pub raw_code: Option<String>,
    pub mode: EnvironmentMode,
    pub observed_at_rfc3339: String,
    pub provider_timestamp_rfc3339: Option<String>,
    pub raw_sha256: [u8; 32],
}

/// Hexagonal port for payment provider adapters (`ADP-01`, `ADP-02`).
pub trait ProviderPort: Send + Sync {
    fn capabilities(&self) -> ProviderCapabilities;

    fn initiate_payment(
        &self,
        cmd: InitiatePaymentCmd,
    ) -> impl Future<Output = Result<NormalizedProviderResponse, PortError>> + Send;

    fn inquire_payment(
        &self,
        query: InquirePaymentQuery,
    ) -> impl Future<Output = Result<NormalizedEvidence, PortError>> + Send;

    fn initiate_refund(
        &self,
        cmd: InitiateRefundCmd,
    ) -> impl Future<Output = Result<NormalizedProviderResponse, PortError>> + Send;

    fn inquire_refund(
        &self,
        query: InquireRefundQuery,
    ) -> impl Future<Output = Result<NormalizedEvidence, PortError>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JournalDirection {
    Debit,
    Credit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalLineInput {
    pub account_id: AccountId,
    pub direction: JournalDirection,
    pub amount: Money,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LedgerValidationError {
    NilJournalId,
    NilEconomicEventId,
    InvalidTemplateVersion,
    NilAccountId,
    TooFewLines,
    ScopeMismatch,
    CurrencyMismatch,
    ZeroAmountLine,
    ArithmeticOverflow,
    UnbalancedJournal { debits: i128, credits: i128 },
}

impl fmt::Display for LedgerValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NilJournalId => f.write_str("journal ID must be non-nil"),
            Self::NilEconomicEventId => f.write_str("economic event ID must be non-nil"),
            Self::InvalidTemplateVersion => {
                f.write_str("journal template version must be a positive signed 32-bit integer")
            }
            Self::NilAccountId => f.write_str("posting account ID must be non-nil"),
            Self::TooFewLines => f.write_str("journal must have at least 2 posting lines"),
            Self::ScopeMismatch => {
                f.write_str("journal tenant/mode must match source economic event")
            }
            Self::CurrencyMismatch => f.write_str("all journal lines must share the same currency"),
            Self::ZeroAmountLine => f.write_str("journal posting line amount must be positive"),
            Self::ArithmeticOverflow => f.write_str("journal balance calculation overflow"),
            Self::UnbalancedJournal { debits, credits } => {
                write!(
                    f,
                    "journal is unbalanced: debits={debits}, credits={credits}"
                )
            }
        }
    }
}

impl std::error::Error for LedgerValidationError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalEntryInput {
    pub journal_id: JournalId,
    pub tenant: TenantContext,
    pub source_event: EconomicEventIdentity,
    pub lines: Vec<JournalLineInput>,
}

impl JournalEntryInput {
    /// Validates the posting input's identities, scope, and balanced lines.
    /// The writer must resolve each account within the journal's tenant, mode, currency and book.
    pub fn validate(&self) -> Result<(), LedgerValidationError> {
        if self.tenant.tenant_id() != self.source_event.tenant_id
            || self.tenant.mode() != self.source_event.mode
        {
            return Err(LedgerValidationError::ScopeMismatch);
        }
        if self.journal_id.as_uuid().is_nil() {
            return Err(LedgerValidationError::NilJournalId);
        }
        if self.source_event.event_id.as_uuid().is_nil() {
            return Err(LedgerValidationError::NilEconomicEventId);
        }
        let version = self.source_event.template_version;
        if version == 0 || i32::try_from(version).is_err() {
            return Err(LedgerValidationError::InvalidTemplateVersion);
        }
        if self.lines.len() < 2 {
            return Err(LedgerValidationError::TooFewLines);
        }
        let currency = self.lines[0].amount.currency();
        let mut debits: i128 = 0;
        let mut credits: i128 = 0;
        for line in &self.lines {
            if line.account_id.as_uuid().is_nil() {
                return Err(LedgerValidationError::NilAccountId);
            }
            if line.amount.currency() != currency {
                return Err(LedgerValidationError::CurrencyMismatch);
            }
            if line.amount.is_zero() {
                return Err(LedgerValidationError::ZeroAmountLine);
            }
            let minor = i128::from(line.amount.amount_minor());
            match line.direction {
                JournalDirection::Debit => {
                    debits = debits
                        .checked_add(minor)
                        .ok_or(LedgerValidationError::ArithmeticOverflow)?;
                }
                JournalDirection::Credit => {
                    credits = credits
                        .checked_add(minor)
                        .ok_or(LedgerValidationError::ArithmeticOverflow)?;
                }
            }
        }
        if debits != credits {
            return Err(LedgerValidationError::UnbalancedJournal { debits, credits });
        }
        Ok(())
    }
}

/// Hexagonal port for posting balanced journals inside an atomic database transaction.
pub trait LedgerTxPort: Send {
    fn post_journal(
        &mut self,
        entry: JournalEntryInput,
    ) -> impl Future<Output = Result<JournalId, PortError>> + Send;
}
