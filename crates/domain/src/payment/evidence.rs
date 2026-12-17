use crate::{
    AttemptId, EvidenceNamespace, Money, NormalizedEvidence, NormalizedOutcome, OperationId,
    OrderId, TenantContext,
};

/// Identity captured before dispatch and recovered from the authenticated inquiry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaymentIdentity {
    pub tenant: TenantContext,
    pub operation_id: OperationId,
    pub attempt_id: AttemptId,
    pub order_id: OrderId,
    pub order_reference: String,
    pub beneficiary: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedInquiry {
    pub payment: PaymentIdentity,
    pub namespace: EvidenceNamespace,
    pub amount: Money,
    pub source: String,
    pub key_id: String,
}

/// Claims alone have no authority to change a payment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InquiryClaims {
    pub payment: PaymentIdentity,
    pub evidence: NormalizedEvidence,
    pub source: String,
    pub key_id: String,
    pub signed_at: u64,
    /// Currency as declared in the signed response, before normalization.
    pub currency_code: String,
    pub definitive_no_credit: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthenticationFailed;

/// Trusted adapter boundary. Verify the signature over the exact bytes using the configured
/// source and key for this provider/account/mode, then decode the claims from those same bytes.
/// Compute the normalized evidence hash from those exact bytes. Never accept ingress hints here.
pub trait InquiryAuthenticator {
    fn authenticate(
        &self,
        expected: &ExpectedInquiry,
        signed_response: &[u8],
    ) -> Result<InquiryClaims, AuthenticationFailed>;
}

/// UTC epoch seconds. Providers use an inquiry envelope whose signature covers its timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InquiryTimePolicy {
    pub now: u64,
    pub max_age: u64,
    pub max_future_skew: u64,
}

impl InquiryTimePolicy {
    pub(super) fn covers(self, signed_at: u64, now: u64) -> bool {
        now.saturating_sub(signed_at) <= self.max_age
            && signed_at.saturating_sub(now) <= self.max_future_skew
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceError {
    Authentication,
    Source,
    Key,
    Timestamp,
    Tenant,
    Mode,
    Operation,
    Attempt,
    Order,
    OrderReference,
    Provider,
    Account,
    Beneficiary,
    Amount,
    Currency,
    Finality,
    CreditIdentity,
}

/// Authenticated inquiry that either requires further inquiry or definitively resolves an attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InquiryObservation {
    Unresolved,
    Final(Box<VerifiedFinalInquiry>),
}

/// Constructed only by authenticating and matching a final inquiry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedFinalInquiry {
    payment: PaymentIdentity,
    evidence: NormalizedEvidence,
    source: String,
    key_id: String,
    time: InquiryTimePolicy,
    signed_at: u64,
}

impl VerifiedFinalInquiry {
    pub fn payment(&self) -> &PaymentIdentity {
        &self.payment
    }

    pub fn evidence(&self) -> &NormalizedEvidence {
        &self.evidence
    }

    pub(super) fn usable_for_call(&self, issued_at: u64, now: u64) -> bool {
        self.time.now >= issued_at && self.signed_at >= issued_at && self.fresh_at(now)
    }

    pub(super) fn fresh_at(&self, now: u64) -> bool {
        self.time.now <= now && self.time.covers(self.signed_at, now)
    }

    pub(super) fn matches_expected(&self, expected: &ExpectedInquiry) -> bool {
        self.payment == expected.payment
            && self.evidence.namespace == expected.namespace
            && self.evidence.amount == expected.amount
            && self.source == expected.source
            && self.key_id == expected.key_id
    }
}

pub fn verify_inquiry(
    authenticator: &impl InquiryAuthenticator,
    expected: &ExpectedInquiry,
    time: InquiryTimePolicy,
    signed_response: &[u8],
) -> Result<InquiryObservation, EvidenceError> {
    let claims = authenticator
        .authenticate(expected, signed_response)
        .map_err(|_| EvidenceError::Authentication)?;
    let payment = &claims.payment;
    let target = &expected.payment;
    let evidence = &claims.evidence;

    let checks = [
        (
            !expected.source.trim().is_empty() && claims.source == expected.source,
            EvidenceError::Source,
        ),
        (
            !expected.key_id.trim().is_empty() && claims.key_id == expected.key_id,
            EvidenceError::Key,
        ),
        (
            time.covers(claims.signed_at, time.now),
            EvidenceError::Timestamp,
        ),
        (
            payment.tenant.tenant_id() == target.tenant.tenant_id(),
            EvidenceError::Tenant,
        ),
        (
            payment.tenant.mode() == target.tenant.mode()
                && evidence.namespace.mode == target.tenant.mode()
                && expected.namespace.mode == target.tenant.mode(),
            EvidenceError::Mode,
        ),
        (
            payment.operation_id == target.operation_id,
            EvidenceError::Operation,
        ),
        (
            payment.attempt_id == target.attempt_id,
            EvidenceError::Attempt,
        ),
        (payment.order_id == target.order_id, EvidenceError::Order),
        (
            !target.order_reference.trim().is_empty()
                && payment.order_reference == target.order_reference,
            EvidenceError::OrderReference,
        ),
        (
            !expected.namespace.provider.trim().is_empty()
                && evidence.namespace.provider == expected.namespace.provider,
            EvidenceError::Provider,
        ),
        (
            !expected.namespace.account_ref.trim().is_empty()
                && evidence.namespace.account_ref == expected.namespace.account_ref,
            EvidenceError::Account,
        ),
        (
            !target.beneficiary.trim().is_empty() && payment.beneficiary == target.beneficiary,
            EvidenceError::Beneficiary,
        ),
        (
            evidence.amount.currency() == expected.amount.currency()
                && claims.currency_code == expected.amount.currency().code(),
            EvidenceError::Currency,
        ),
        (
            !expected.amount.is_zero() && evidence.amount == expected.amount,
            EvidenceError::Amount,
        ),
    ];
    if let Some((_, error)) = checks.into_iter().find(|(passed, _)| !passed) {
        return Err(error);
    }

    match (
        evidence.is_final,
        evidence.outcome,
        claims.definitive_no_credit,
    ) {
        (false, _, false) => return Ok(InquiryObservation::Unresolved),
        (true, NormalizedOutcome::Succeeded, false) => {
            if evidence.provider_credit_id.trim().is_empty()
                || evidence.provider_credit_id.trim() != evidence.provider_credit_id
            {
                return Err(EvidenceError::CreditIdentity);
            }
        }
        (true, NormalizedOutcome::Failed, true) => {
            if !evidence.provider_credit_id.is_empty() {
                return Err(EvidenceError::CreditIdentity);
            }
        }
        _ => return Err(EvidenceError::Finality),
    }

    Ok(InquiryObservation::Final(Box::new(VerifiedFinalInquiry {
        payment: claims.payment,
        evidence: claims.evidence,
        source: claims.source,
        key_id: claims.key_id,
        time,
        signed_at: claims.signed_at,
    })))
}
