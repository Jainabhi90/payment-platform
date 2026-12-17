use crate::{NormalizedEvidence, NormalizedOutcome, OperationId, RefundId, TenantContext};

use super::super::evidence::{AuthenticationFailed, InquiryTimePolicy};
use super::{RefundOperation, canonical};

/// Only trusted adapters construct these from the exact authenticated wire bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefundInquiryClaims {
    pub tenant: TenantContext,
    pub refund_id: RefundId,
    pub operation_id: OperationId,
    pub original_payment_ref: String,
    pub source: String,
    pub key_id: String,
    pub signed_at: u64,
    pub currency_code: String,
    pub definitive_no_refund: bool,
    /// For success, provider_credit_id carries the provider's immutable refund transaction ID.
    pub evidence: NormalizedEvidence,
}

pub trait RefundAuthenticator {
    fn authenticate_refund(
        &self,
        expected: &RefundOperation,
        signed_response: &[u8],
    ) -> Result<RefundInquiryClaims, AuthenticationFailed>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefundEvidenceError {
    Authentication,
    Authority,
    Identity,
    Amount,
    Timestamp,
    Finality,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RefundInquiryObservation {
    Unresolved(NormalizedOutcome),
    Final(Box<VerifiedRefundInquiry>),
}

#[derive(Debug, PartialEq, Eq)]
pub struct VerifiedRefundInquiry {
    operation: RefundOperation,
    evidence: NormalizedEvidence,
    signed_at: u64,
    time: InquiryTimePolicy,
}

impl VerifiedRefundInquiry {
    pub fn evidence(&self) -> &NormalizedEvidence {
        &self.evidence
    }
    pub const fn signed_at(&self) -> u64 {
        self.signed_at
    }
    pub(super) fn matches_operation(&self, operation: &RefundOperation) -> bool {
        self.operation == *operation
    }
    pub(super) fn fresh_at(&self, now: u64) -> bool {
        self.time.now <= now && self.time.covers(self.signed_at, now)
    }
    pub(super) fn usable_for_call(&self, issued: u64, now: u64) -> bool {
        self.time.now >= issued && self.signed_at >= issued && self.fresh_at(now)
    }
}

pub fn verify_refund_inquiry(
    authenticator: &impl RefundAuthenticator,
    operation: &RefundOperation,
    time: InquiryTimePolicy,
    signed_response: &[u8],
) -> Result<RefundInquiryObservation, RefundEvidenceError> {
    use RefundEvidenceError as E;
    let claims = authenticator
        .authenticate_refund(operation, signed_response)
        .map_err(|_| E::Authentication)?;
    let command = operation.submission();
    if claims.source != operation.inquiry_source()
        || claims.key_id != operation.inquiry_key_id()
        || claims.evidence.namespace != operation.capture().claim().namespace
    {
        return Err(E::Authority);
    }
    if claims.tenant != command.tenant
        || claims.refund_id != command.refund_id
        || claims.operation_id != command.operation_id
        || claims.original_payment_ref != command.provider_payment_ref
    {
        return Err(E::Identity);
    }
    if claims.evidence.amount != command.amount
        || claims.currency_code != command.amount.currency().code()
    {
        return Err(E::Amount);
    }
    if !time.covers(claims.signed_at, time.now) {
        return Err(E::Timestamp);
    }
    match (
        claims.evidence.is_final,
        claims.evidence.outcome,
        claims.definitive_no_refund,
    ) {
        (false, outcome, false) => return Ok(RefundInquiryObservation::Unresolved(outcome)),
        (true, NormalizedOutcome::Succeeded, false)
            if canonical(&claims.evidence.provider_credit_id) => {}
        (true, NormalizedOutcome::Failed, true)
            if claims.evidence.provider_credit_id.is_empty() => {}
        _ => return Err(E::Finality),
    }
    Ok(RefundInquiryObservation::Final(Box::new(
        VerifiedRefundInquiry {
            operation: operation.clone(),
            evidence: claims.evidence,
            time,
            signed_at: claims.signed_at,
        },
    )))
}
