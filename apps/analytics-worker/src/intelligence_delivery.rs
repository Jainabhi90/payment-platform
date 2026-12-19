//! Authenticated, snapshot-bound Financial Intelligence (FI) delivery & evidence adapters (A-V2-M4A / A-V2-M5A).

use std::collections::BTreeMap;
use std::path::Path;

use database::{AnalyticsExportRepository, ExportDataset};
use domain::payment::OrderWindow;
use domain::payment::routing::{ProviderCandidate, RoutePolicy, RouteRequest};
use domain::{OrderStatus, TenantContext, Uuid as DomainUuid};

use crate::export_pipeline::{SnapshotAssemblyLimits, assemble_authorized_snapshot_with_evidence};
use crate::intelligence::{
    self, AnomalyPolicy, Evidence, RecoveryPermission, Report, Request as FiRequest, RoutingInput,
    SnapshotEvidence, Unavailable, Window,
};
use crate::{AnalyticsError as E, Completeness, Limits, QueryMetadata};

/// Trusted server-side consent provider bound to `(scope, snapshot_id, as_of)`.
/// Never populate from unverified caller request JSON.
pub trait TrustedConsentProvider: Send + Sync {
    fn load_consented_orders(
        &self,
        scope: TenantContext,
        snapshot_id: DomainUuid,
        as_of: i64,
    ) -> Result<BTreeMap<DomainUuid, bool>, E>;
}

#[derive(Debug, Clone)]
pub struct RoutingDeliveryConfig<'a> {
    pub request: RouteRequest,
    pub history: domain::payment::routing::RouteHistory<'a>,
    pub provider_policy: &'a RoutePolicy,
    pub candidates: &'a [ProviderCandidate],
}

pub struct IntelligenceDeliveryRequest<'a> {
    pub snapshot_id: DomainUuid,
    pub query_id: DomainUuid,
    pub requested_datasets: Vec<ExportDataset>,
    pub window: Window,
    pub now_micros: i64,
    pub anomaly_policy: AnomalyPolicy,
    pub routing: Option<RoutingDeliveryConfig<'a>>,
    /// Trusted server-side consent source. When `None`, recovery consent is never fabricated.
    pub consent_provider: Option<&'a dyn TrustedConsentProvider>,
    pub limits: Limits,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnavailableReasonItem {
    pub field: &'static str,
    pub reason: Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntelligenceDeliveryResponse {
    pub scope: TenantContext,
    pub metadata: QueryMetadata,
    pub fi_definition_version: u32,
    pub completeness: Completeness,
    pub report: Report,
    pub unavailable_reasons: Vec<UnavailableReasonItem>,
}

/// Evaluates all eight read-only financial intelligence engines over an authenticated,
/// single-view `REPEATABLE READ` snapshot and snapshot-bound PostgreSQL evidence.
/// Never fabricates missing latency, consent, or gated teammate datasets.
pub async fn deliver_financial_intelligence(
    repo: &AnalyticsExportRepository,
    ctx: TenantContext,
    storage_dir: &Path,
    req: &IntelligenceDeliveryRequest<'_>,
) -> Result<IntelligenceDeliveryResponse, E> {
    let assembly_limits = SnapshotAssemblyLimits {
        max_input_rows: req.limits.input_rows,
        max_input_bytes: req.limits.input_bytes,
        max_assembly_bytes: req.limits.memory_bytes,
        max_parts: 256,
    };

    let (manifest, parts, raw_latencies, order_records) =
        assemble_authorized_snapshot_with_evidence(
            repo,
            ctx,
            req.snapshot_id,
            &req.requested_datasets,
            storage_dir,
            assembly_limits,
        )
        .await?;

    let mut attempt_latencies: BTreeMap<DomainUuid, u32> = BTreeMap::new();
    for (att_uuid, ms) in raw_latencies {
        attempt_latencies.insert(DomainUuid::from_bytes(*att_uuid.as_bytes()), ms);
    }

    let routing_input = req.routing.as_ref().map(|r| RoutingInput {
        request: r.request,
        history: r.history,
        provider_policy: r.provider_policy,
        candidates: r.candidates,
        latency: (!attempt_latencies.is_empty()).then_some(SnapshotEvidence {
            scope: ctx,
            snapshot_id: manifest.snapshot_id,
            as_of: manifest.as_of,
            values: &attempt_latencies,
        }),
    });

    let recovery_map: Option<BTreeMap<DomainUuid, RecoveryPermission>> = match req.consent_provider
    {
        Some(provider) => {
            let consents =
                provider.load_consented_orders(ctx, manifest.snapshot_id, manifest.as_of)?;
            let mut map = BTreeMap::new();
            for ord in &order_records {
                let order_id = DomainUuid::from_bytes(*ord.order_id.as_bytes());
                let Some(&consented) = consents.get(&order_id) else {
                    continue;
                };
                let status = match ord.status.as_str() {
                    "OPEN" => OrderStatus::Open,
                    "EXPIRED" => OrderStatus::Expired,
                    "CLOSED" => OrderStatus::Closed,
                    _ => continue,
                };
                let Ok(expires_at) = u64::try_from(ord.expires_at_micros / 1_000_000) else {
                    continue;
                };
                map.insert(
                    order_id,
                    RecoveryPermission {
                        order: OrderWindow { status, expires_at },
                        consented,
                    },
                );
            }
            Some(map)
        }
        None => None,
    };

    let fi_req = FiRequest {
        window: req.window,
        now: req.now_micros,
        anomaly_policy: req.anomaly_policy,
        routing: routing_input,
        recovery: recovery_map.as_ref().map(|values| SnapshotEvidence {
            scope: ctx,
            snapshot_id: manifest.snapshot_id,
            as_of: manifest.as_of,
            values,
        }),
    };

    let report =
        intelligence::evaluate(ctx, req.query_id, &manifest, &parts, &fi_req, req.limits).await?;

    let unavailable_reasons = collect_unavailable_reasons(&report);

    Ok(IntelligenceDeliveryResponse {
        scope: report.scope,
        metadata: report.metadata,
        fi_definition_version: report.fi_definition_version,
        completeness: report.metadata.completeness,
        report,
        unavailable_reasons,
    })
}

fn collect_unavailable_reasons(report: &Report) -> Vec<UnavailableReasonItem> {
    let mut out = Vec::new();
    if let Evidence::Unavailable(r) = report.analytics.intent_statuses {
        out.push(UnavailableReasonItem {
            field: "analytics.intent_statuses",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.analytics.orders {
        out.push(UnavailableReasonItem {
            field: "analytics.orders",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.analytics.attempts {
        out.push(UnavailableReasonItem {
            field: "analytics.attempts",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.analytics.evidence_claims {
        out.push(UnavailableReasonItem {
            field: "analytics.evidence_claims",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.analytics.successful_refunds {
        out.push(UnavailableReasonItem {
            field: "analytics.successful_refunds",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.analytics.failure_reasons {
        out.push(UnavailableReasonItem {
            field: "analytics.failure_reasons",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.analytics.gross_captured {
        out.push(UnavailableReasonItem {
            field: "analytics.gross_captured",
            reason: r,
        });
    }
    if let Some(Evidence::Unavailable(r)) = &report.routing {
        out.push(UnavailableReasonItem {
            field: "routing",
            reason: *r,
        });
    }
    for (sig, ev) in &report.anomalies {
        if let Evidence::Unavailable(r) = ev {
            let field = match sig {
                intelligence::Signal::EvidenceClaimVolume => "anomalies.evidence_claim_volume",
                intelligence::Signal::AttemptFailureShare => "anomalies.attempt_failure_share",
                intelligence::Signal::SuccessfulRefundVolume => {
                    "anomalies.successful_refund_volume"
                }
                intelligence::Signal::SuccessfulRefundAmount => {
                    "anomalies.successful_refund_amount"
                }
                intelligence::Signal::SettlementFailureShare => {
                    "anomalies.settlement_failure_share"
                }
                intelligence::Signal::FeeAmount => "anomalies.fee_amount",
            };
            out.push(UnavailableReasonItem { field, reason: *r });
        }
    }
    if let Evidence::Unavailable(r) = report.recovery {
        out.push(UnavailableReasonItem {
            field: "recovery",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.reconciliation.case_outcomes {
        out.push(UnavailableReasonItem {
            field: "reconciliation.case_outcomes",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.reconciliation.by_leg {
        out.push(UnavailableReasonItem {
            field: "reconciliation.by_leg",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.processing_cost {
        out.push(UnavailableReasonItem {
            field: "processing_cost",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.settlement.expected_by_provider {
        out.push(UnavailableReasonItem {
            field: "settlement.expected_by_provider",
            reason: r,
        });
    }
    if let Evidence::Unavailable(r) = report.settlement.observation_details {
        out.push(UnavailableReasonItem {
            field: "settlement.observation_details",
            reason: r,
        });
    }
    out
}
