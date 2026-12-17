use crate::id::{EconomicEventId, EvidenceId, TenantId};
use crate::money::Money;
use crate::tenant::EnvironmentMode;

/// Namespace for claiming each provider credit identity once (`provider/account/mode`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EvidenceNamespace {
    pub provider: String,
    pub account_ref: String,
    pub mode: EnvironmentMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NormalizedOutcome {
    Pending,
    Unknown,
    Failed,
    Succeeded,
}

/// Canonical normalized evidence produced by a provider adapter inquiry/response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedEvidence {
    pub evidence_id: EvidenceId,
    pub provider_credit_id: String,
    pub namespace: EvidenceNamespace,
    pub outcome: NormalizedOutcome,
    pub is_final: bool,
    pub amount: Money,
    pub raw_sha256: [u8; 32],
    pub raw_code: Option<String>,
    pub provider_timestamp_rfc3339: Option<String>,
    pub observed_at_rfc3339: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EconomicEventKind {
    PaymentCaptured,
    PaymentExcessCredit,
    RefundSucceeded,
    SettlementPaidOut,
    AdjustmentPosted,
}

/// Unique economic event identity scoped by `(tenant_id, mode, event_id, template_version)`
/// to guarantee idempotent ledger postings (`LED-03`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EconomicEventIdentity {
    pub event_id: EconomicEventId,
    pub tenant_id: TenantId,
    pub mode: EnvironmentMode,
    pub kind: EconomicEventKind,
    pub template_version: u32,
}
