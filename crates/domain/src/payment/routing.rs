use std::collections::BTreeSet;

use crate::{
    AttemptId, AttemptStatus, EvidenceNamespace, IntentStatus, Money, OperationId, OrderId,
    ProviderCapabilities, TenantContext,
};

use super::evidence::{ExpectedInquiry, PaymentIdentity};
use super::{OrderWindow, start_is_allowed};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaymentMethod {
    UpiIntent,
    UpiQr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Health {
    Healthy,
    Degraded,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TieBreak {
    HealthThenFee,
    FeeThenHealth,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutePolicy {
    pub version: String,
    pub max_health_age: u64,
    pub tie_break: TieBreak,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteRequest {
    pub tenant: TenantContext,
    pub order_id: OrderId,
    pub attempt_id: AttemptId,
    pub operation_id: OperationId,
    pub method: PaymentMethod,
    pub amount: Money,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderCandidate {
    pub tenant: TenantContext,
    pub enabled: bool,
    pub account_ref: String,
    pub payment_methods: Vec<PaymentMethod>,
    pub capabilities: ProviderCapabilities,
    /// Lower priority values win.
    pub priority: u32,
    pub health: Health,
    pub health_observed_at: u64,
    pub fee: Money,
    pub fee_schedule_version: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriorRoute<'a> {
    pub status: AttemptStatus,
    pub attempt_id: AttemptId,
    pub operation_id: OperationId,
    pub provider_key: &'a str,
}

#[derive(Debug, Clone, Copy)]
pub struct RouteHistory<'a> {
    pub order: OrderWindow,
    pub intent: IntentStatus,
    /// Complete prior attempt history for the locked intent.
    pub prior: &'a [PriorRoute<'a>],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RankedCandidate {
    pub provider_key: String,
    pub account_ref: String,
    pub priority: u32,
    pub health: Health,
    pub health_observed_at: u64,
    pub fee: Money,
    pub fee_schedule_version: String,
    pub idempotent_initiation: bool,
}

/// Persist the complete decision before sending. Reuse it for the same attempt and operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteDecision {
    request: RouteRequest,
    policy: RoutePolicy,
    decided_at: u64,
    // Kept separately so selection remains total and the snapshot is never empty.
    chosen: RankedCandidate,
    alternatives: Vec<RankedCandidate>,
}

impl RouteDecision {
    /// Reload the original snapshot from trusted persistence without ranking current candidates.
    pub fn from_persisted(
        request: RouteRequest,
        policy: RoutePolicy,
        decided_at: u64,
        chosen: RankedCandidate,
        alternatives: Vec<RankedCandidate>,
    ) -> Self {
        Self {
            request,
            policy,
            decided_at,
            chosen,
            alternatives,
        }
    }

    pub const fn request(&self) -> RouteRequest {
        self.request
    }

    pub fn policy(&self) -> &RoutePolicy {
        &self.policy
    }

    pub const fn decided_at(&self) -> u64 {
        self.decided_at
    }

    pub fn chosen(&self) -> &RankedCandidate {
        &self.chosen
    }

    pub fn alternatives(&self) -> &[RankedCandidate] {
        &self.alternatives
    }

    /// The application supplies the stored beneficiary/reference and the configured inquiry
    /// authority. Keep the payment identity and namespace anchored to the original route.
    pub fn expected_inquiry(
        &self,
        order_reference: String,
        beneficiary: String,
        source: String,
        key_id: String,
    ) -> ExpectedInquiry {
        ExpectedInquiry {
            payment: PaymentIdentity {
                tenant: self.request.tenant,
                operation_id: self.request.operation_id,
                attempt_id: self.request.attempt_id,
                order_id: self.request.order_id,
                order_reference,
                beneficiary,
            },
            namespace: EvidenceNamespace {
                provider: self.chosen.provider_key.clone(),
                account_ref: self.chosen.account_ref.clone(),
                mode: self.request.tenant.mode(),
            },
            amount: self.request.amount,
            source,
            key_id,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteError {
    InvalidPolicy,
    StartBlocked,
    NoEligibleProvider,
    DuplicateProvider,
}

pub fn select_route(
    request: RouteRequest,
    policy: &RoutePolicy,
    history: RouteHistory<'_>,
    candidates: &[ProviderCandidate],
    now: u64,
) -> Result<RouteDecision, RouteError> {
    select_route_from(request, policy, history, candidates.iter(), now)
}

pub(super) fn select_route_from<'a>(
    request: RouteRequest,
    policy: &RoutePolicy,
    history: RouteHistory<'_>,
    candidates: impl IntoIterator<Item = &'a ProviderCandidate>,
    now: u64,
) -> Result<RouteDecision, RouteError> {
    if policy.version.trim().is_empty() {
        return Err(RouteError::InvalidPolicy);
    }

    if request.attempt_id.as_uuid().is_nil() || request.operation_id.as_uuid().is_nil() {
        return Err(RouteError::StartBlocked);
    }

    let prior = history.prior.iter().map(|attempt| attempt.status);
    if !start_is_allowed(history.order.at(now), history.intent, prior)
        || history.prior.iter().any(|attempt| {
            attempt.attempt_id == request.attempt_id
                || attempt.operation_id == request.operation_id
                || !canonical_identity(attempt.provider_key)
        })
    {
        return Err(RouteError::StartBlocked);
    }

    let used: BTreeSet<_> = history
        .prior
        .iter()
        .map(|route| route.provider_key)
        .collect();
    let mut seen = BTreeSet::new();
    let mut ranked = Vec::new();
    for candidate in candidates
        .into_iter()
        .filter(|candidate| eligible(candidate, request, policy, now))
    {
        let key = &candidate.capabilities.provider_key;
        if used.contains(key.as_str()) {
            continue;
        }
        if !seen.insert(key) {
            return Err(RouteError::DuplicateProvider);
        }
        ranked.push(RankedCandidate {
            provider_key: key.clone(),
            account_ref: candidate.account_ref.clone(),
            priority: candidate.priority,
            health: candidate.health,
            health_observed_at: candidate.health_observed_at,
            fee: candidate.fee,
            fee_schedule_version: candidate.fee_schedule_version.clone(),
            idempotent_initiation: candidate.capabilities.supports_idempotent_initiation,
        });
    }

    ranked.sort_unstable_by(|left, right| {
        let health = left.health.cmp(&right.health);
        let fee = left.fee.amount_minor().cmp(&right.fee.amount_minor());
        let tie = match policy.tie_break {
            TieBreak::HealthThenFee => health.then(fee),
            TieBreak::FeeThenHealth => fee.then(health),
        };
        left.priority
            .cmp(&right.priority)
            .then(tie)
            .then_with(|| left.provider_key.cmp(&right.provider_key))
    });
    let mut ranked = ranked.into_iter();
    let chosen = ranked.next().ok_or(RouteError::NoEligibleProvider)?;
    Ok(RouteDecision {
        request,
        policy: policy.clone(),
        decided_at: now,
        chosen,
        alternatives: ranked.collect(),
    })
}

fn eligible(
    candidate: &ProviderCandidate,
    request: RouteRequest,
    policy: &RoutePolicy,
    now: u64,
) -> bool {
    let capabilities = &candidate.capabilities;
    let currency = request.amount.currency();
    candidate.enabled
        && candidate.tenant == request.tenant
        && request.tenant.is_test()
        && canonical_identity(&capabilities.provider_key)
        && canonical_identity(&candidate.account_ref)
        && !candidate.fee_schedule_version.trim().is_empty()
        && candidate.payment_methods.contains(&request.method)
        && capabilities.supports_authenticated_inquiry
        && capabilities.supported_currencies.contains(&currency)
        && candidate.fee.currency() == currency
        && capabilities.min_amount.currency() == currency
        && capabilities.max_amount.currency() == currency
        && !request.amount.is_zero()
        && request.amount.amount_minor() >= capabilities.min_amount.amount_minor()
        && request.amount.amount_minor() <= capabilities.max_amount.amount_minor()
        && candidate.health != Health::Unavailable
        && now
            .checked_sub(candidate.health_observed_at)
            .is_some_and(|age| age <= policy.max_health_age)
}

pub(super) fn canonical_identity(value: &str) -> bool {
    !value.is_empty() && value == value.trim()
}
