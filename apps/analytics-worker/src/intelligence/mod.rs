//! Versioned, read-only FI calculations over authorized analytical snapshots.

mod engines;
mod finance;
mod sources;

use std::collections::BTreeMap;

pub use finance::{
    ClassificationSummary, ComparisonStatus, CostCohort, CostTotals, DelayBucket,
    ProcessingCostIntelligence, ReconLeg, ReconOutcome, ReconciliationIntelligence,
    SettlementDetails, SettlementIntelligence, Variance,
};

use bytes::Bytes;
use domain::{
    Currency, TenantContext, Uuid,
    payment::{
        OrderWindow,
        routing::{ProviderCandidate, RouteHistory, RoutePolicy, RouteRequest},
    },
};

use crate::{
    AnalyticsError as E, Completeness, Dataset, Limits, QueryMetadata, SnapshotManifest,
    query::{check_manifest, validate_identity},
};

pub const FI_DEFINITION_VERSION: u32 = 2;
pub const ROUTING_MIN_TERMINAL: u64 = 30;
pub const ROUTING_STRONG_TERMINAL: u64 = 100;
const MICROS_PER_SECOND: i64 = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    pub start: i64,
    pub end: i64,
}

impl Window {
    fn contains(self, time: i64) -> bool {
        (self.start..self.end).contains(&time)
    }

    fn previous(self) -> Option<Self> {
        let span = self.end.checked_sub(self.start)?;
        let start = self.start.checked_sub(span)?;
        (span > 0 && start > 0).then_some(Self {
            start,
            end: self.start,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unavailable {
    DatasetMissing(Dataset),
    PartialSnapshot,
    HistoricalFieldMissing,
    InsufficientSample,
    StaleSnapshot,
    NoEligibleProvider,
    OrderBlocked,
    RecoveryPolicyMissing,
    DuplicateEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Evidence<T> {
    Observed(T),
    Unavailable(Unavailable),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Volume {
    pub count: u64,
    pub amount_minor: i128,
}

impl Volume {
    fn add(&mut self, amount: i128) -> Result<(), E> {
        self.count = self.count.checked_add(1).ok_or(E::Data)?;
        self.amount_minor = self.amount_minor.checked_add(amount).ok_or(E::Data)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Cohort {
    pub rail: String,
    pub provider: String,
    pub account: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttemptCounts {
    pub created: u64,
    pub dispatched: u64,
    pub pending: u64,
    pub unknown: u64,
    pub failed: u64,
    pub succeeded: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaymentAnalytics {
    pub intent_statuses: Evidence<BTreeMap<&'static str, u64>>,
    pub orders: Evidence<OrderMetrics>,
    pub attempts: Evidence<BTreeMap<Cohort, AttemptCounts>>,
    pub evidence_claims: Evidence<Volume>,
    pub successful_refunds: Evidence<Volume>,
    pub failure_reasons: Evidence<()>,
    pub gross_captured: Evidence<Volume>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OrderMetrics {
    pub distinct_orders: u64,
    pub paid_orders: u64,
    pub ambiguous_orders: u64,
    pub unambiguous_paid_order_face_value_minor: i128,
}

/// Additional evidence comes from the trusted adapter, bound to the exact authorized view.
/// Do not populate these inputs with request JSON.
#[derive(Debug, Clone, Copy)]
pub struct SnapshotEvidence<'a, T> {
    pub scope: TenantContext,
    pub snapshot_id: Uuid,
    pub as_of: i64,
    pub values: &'a T,
}

impl<T> SnapshotEvidence<'_, T> {
    fn check(&self, manifest: &SnapshotManifest) -> Result<(), E> {
        if self.scope != manifest.scope {
            return Err(E::Scope);
        }
        if self.snapshot_id != manifest.snapshot_id || self.as_of != manifest.as_of {
            return Err(E::Manifest);
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct RoutingInput<'a> {
    pub request: RouteRequest,
    pub history: RouteHistory<'a>,
    pub provider_policy: &'a RoutePolicy,
    pub candidates: &'a [ProviderCandidate],
    /// Observed final outcome latency in milliseconds for each terminal attempt ID.
    pub latency: Option<SnapshotEvidence<'a, BTreeMap<Uuid, u32>>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confidence {
    Sampled,
    Strong,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteReason {
    pub provider: String,
    pub account: String,
    pub fee_schedule_version: String,
    pub fee_minor: i64,
    pub success_bps: u32,
    pub terminal_samples: u64,
    pub unresolved_samples: u64,
    pub mean_latency_ms: u32,
    pub score: u32,
    pub confidence: Confidence,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutingAdvice {
    pub order_id: Uuid,
    pub window: Window,
    pub rail: &'static str,
    pub amount_minor: i64,
    pub policy_version: String,
    pub valid_until: i64,
    /// Sorted best first. The operational route still needs fresh V1 validation.
    pub ranked: Vec<RouteReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnomalyPolicy {
    pub minimum_sample: u32,
    pub relative_change_bps: u32,
    pub rate_change_bps: u32,
    pub minimum_amount_change_minor: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Signal {
    EvidenceClaimVolume,
    AttemptFailureShare,
    SuccessfulRefundVolume,
    SuccessfulRefundAmount,
    SettlementFailureShare,
    FeeAmount,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Observation {
    /// Counts, minor units, or a fraction numerator according to the signal.
    pub value: i128,
    pub samples: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Anomaly {
    pub baseline: Observation,
    pub current: Observation,
    pub flagged: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct RecoveryPermission {
    pub order: OrderWindow,
    pub consented: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryAdvice {
    pub order_ids: Vec<Uuid>,
    pub eligible: Volume,
    /// A forecast requires a separately evaluated recovery model.
    pub estimated_recovered_minor: Evidence<i128>,
}

#[derive(Debug)]
pub struct Request<'a> {
    pub window: Window,
    /// Server clock in UTC epoch microseconds. Also used for snapshot freshness.
    pub now: i64,
    pub anomaly_policy: AnomalyPolicy,
    pub routing: Option<RoutingInput<'a>>,
    pub recovery: Option<SnapshotEvidence<'a, BTreeMap<Uuid, RecoveryPermission>>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub scope: TenantContext,
    pub metadata: QueryMetadata,
    pub fi_definition_version: u32,
    pub evaluated_at: i64,
    pub currency: Currency,
    pub window: Window,
    pub analytics: PaymentAnalytics,
    /// Unavailability leaves the existing V1 routing policy in force.
    pub routing: Option<Evidence<RoutingAdvice>>,
    pub anomaly_policy: AnomalyPolicy,
    pub anomalies: BTreeMap<Signal, Evidence<Anomaly>>,
    pub recovery: Evidence<RecoveryAdvice>,
    pub reconciliation: ReconciliationIntelligence,
    pub processing_cost: Evidence<ProcessingCostIntelligence>,
    pub settlement: SettlementIntelligence,
}

pub async fn evaluate(
    scope: TenantContext,
    query_id: Uuid,
    manifest: &SnapshotManifest,
    parts: &BTreeMap<[u8; 32], Bytes>,
    request: &Request<'_>,
    limits: Limits,
) -> Result<Report, E> {
    let deadline = tokio::time::Instant::now()
        .checked_add(limits.timeout)
        .ok_or(E::Timeout)?;
    validate_identity(scope, query_id, manifest)?;
    if let Some(routing) = &request.routing {
        if routing.request.tenant != scope {
            return Err(E::Scope);
        }
        if routing.candidates.len() > 64 || routing.history.prior.len() > limits.input_rows {
            return Err(E::InputLimit);
        }
        if let Some(latency) = &routing.latency {
            latency.check(manifest)?;
            if latency.values.len() > limits.input_rows {
                return Err(E::InputLimit);
            }
        }
    }
    if let Some(recovery) = &request.recovery {
        recovery.check(manifest)?;
        if recovery.values.len() > limits.input_rows {
            return Err(E::InputLimit);
        }
    }
    let previous = request.window.previous().ok_or(E::Data)?;
    if request.window.end > manifest.as_of || request.now < manifest.as_of {
        return Err(E::Data);
    }
    let policy = request.anomaly_policy;
    if policy.minimum_sample < 20
        || !(1..=10_000).contains(&policy.rate_change_bps)
        || !(1..=100_000).contains(&policy.relative_change_bps)
        || !(1..=domain::MAX_MONEY_MINOR).contains(&policy.minimum_amount_change_minor)
    {
        return Err(E::Data);
    }
    if !manifest.datasets.is_empty() || !parts.is_empty() {
        check_manifest(manifest, parts, limits)?;
    }
    let facts = sources::read(scope, query_id, manifest, parts, limits, deadline).await?;
    let analytics = engines::analytics(&facts, request.window)?;
    checkpoint(deadline).await?;
    let routing = request
        .routing
        .as_ref()
        .map(|input| engines::routing(&facts, manifest, request, input))
        .transpose()?;
    checkpoint(deadline).await?;
    let (processing_cost, fees) =
        facts
            .finance
            .costs(previous, request.window, manifest.completeness)?;
    checkpoint(deadline).await?;
    let anomalies = engines::anomalies(
        &facts,
        manifest.completeness,
        previous,
        request.window,
        policy,
        fees,
    )?;
    checkpoint(deadline).await?;
    let recovery = engines::recovery(&facts, manifest, request)?;
    checkpoint(deadline).await?;
    let reconciliation =
        facts
            .finance
            .reconciliation(request.window, manifest.as_of, manifest.completeness)?;
    checkpoint(deadline).await?;
    let settlement = facts.finance.settlements(
        facts.settlements.as_deref(),
        request.window,
        manifest.as_of,
        manifest.completeness,
    )?;
    sources::remaining(deadline)?;
    Ok(Report {
        scope,
        metadata: QueryMetadata {
            query_id,
            snapshot_id: manifest.snapshot_id,
            as_of: manifest.as_of,
            completeness: manifest.completeness,
            definition_version: manifest.definition_version,
        },
        fi_definition_version: FI_DEFINITION_VERSION,
        evaluated_at: request.now,
        currency: Currency::Inr,
        window: request.window,
        analytics,
        routing,
        anomaly_policy: policy,
        anomalies,
        recovery,
        reconciliation,
        processing_cost,
        settlement,
    })
}

async fn checkpoint(deadline: tokio::time::Instant) -> Result<(), E> {
    tokio::task::yield_now().await;
    sources::remaining(deadline)?;
    Ok(())
}
