#[path = "support/finance_intelligence.rs"]
mod finance_intelligence;
#[path = "support/fi_fixture.rs"]
mod fixture;

use std::collections::BTreeMap;

use analytics_worker::{
    AnalyticsError as E, Completeness, Dataset, Limits,
    intelligence::{
        Confidence, Evidence, RecoveryPermission, Signal, SnapshotEvidence, Unavailable, Volume,
        evaluate,
    },
};
use database::ExportDataset;
use domain::{
    AttemptId, AttemptStatus, EnvironmentMode, OperationId, OrderStatus, TenantContext,
    payment::{OrderWindow, routing::PriorRoute},
};
use fixture::*;

#[tokio::test]
async fn counts_orders_once_and_only_surfaces_consented_open_unpaid_exposure() {
    let mut snapshot = Snapshot::new();
    snapshot.append(
        ExportDataset::FactPaymentIntent,
        &[
            intent(1, 101, "UNPAID", CURRENT),
            intent(2, 102, "FAILED", CURRENT),
            intent(3, 103, "PAID", CURRENT),
            intent(4, 103, "FAILED", BASELINE),
            intent(5, 105, "UNPAID", CURRENT),
            intent(6, 106, "UNPAID", CURRENT),
            intent(7, 107, "UNPAID", CURRENT),
            intent(8, 108, "UNPAID", CURRENT),
            intent(9, 109, "UNPAID", CURRENT),
            intent(10, 110, "PAID", CURRENT),
            intent(11, 111, "FAILED", CURRENT),
        ],
    );
    snapshot.append(
        ExportDataset::FactPaymentAttempt,
        &[
            attempt(1, 2, 301, "first", "FAILED", CURRENT),
            attempt(2, 2, 302, "second", "FAILED", CURRENT),
            attempt(3, 5, 303, "first", "UNKNOWN", BASELINE),
            attempt(4, 7, 304, "first", "FAILED", CURRENT),
            attempt(5, 8, 304, "first", "FAILED", CURRENT),
        ],
    );
    snapshot.append(
        ExportDataset::FactMoneyEvent,
        &[
            claim(1, 3, CURRENT),
            claim(2, 3, CURRENT),
            claim(3, 6, BASELINE),
        ],
    );
    snapshot.append(
        ExportDataset::FactRefund,
        &[
            refund(1, 9, "UNKNOWN", CURRENT),
            refund(2, 10, "SUCCEEDED", CURRENT),
        ],
    );
    let mut permissions = (101..=111)
        .map(|order| {
            (
                id(order),
                RecoveryPermission {
                    order: OrderWindow {
                        status: OrderStatus::Open,
                        expires_at: 1_800_000_001,
                    },
                    consented: true,
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    permissions.get_mut(&id(111)).unwrap().consented = false;
    // Even with consent and in-window activity, an expired order is excluded.
    permissions.get_mut(&id(108)).unwrap().order.expires_at = 1_800_000_000;
    let mut req = request();
    req.recovery = Some(SnapshotEvidence {
        scope: scope(),
        snapshot_id: id(99),
        as_of: AS_OF,
        values: &permissions,
    });
    let result = evaluate(
        scope(),
        id(100),
        &snapshot.manifest,
        &snapshot.parts,
        &req,
        Limits::default(),
    )
    .await
    .unwrap();

    let Evidence::Observed(orders) = result.analytics.orders else {
        panic!("order metrics unavailable")
    };
    assert_eq!(
        (
            orders.distinct_orders,
            orders.paid_orders,
            orders.ambiguous_orders
        ),
        (10, 2, 1)
    );
    assert_eq!(
        orders.unambiguous_paid_order_face_value_minor,
        999_999_999_999_999
    );
    assert_eq!(
        result.analytics.evidence_claims,
        Evidence::Observed(Volume {
            count: 2,
            amount_minor: 1_999_999_999_999_998
        })
    );
    assert_eq!(
        result.analytics.successful_refunds,
        Evidence::Observed(Volume {
            count: 1,
            amount_minor: 10
        })
    );
    assert_eq!(
        result.analytics.gross_captured,
        Evidence::Unavailable(Unavailable::HistoricalFieldMissing)
    );
    let Evidence::Observed(recovery) = result.recovery else {
        panic!("recovery unavailable")
    };
    assert_eq!(recovery.order_ids, [id(101), id(102)]);
    assert_eq!(
        recovery.eligible,
        Volume {
            count: 2,
            amount_minor: 1_999_999_999_999_998
        }
    );
    assert_eq!(
        recovery.estimated_recovered_minor,
        Evidence::Unavailable(Unavailable::HistoricalFieldMissing)
    );
    assert_eq!(result.metadata.query_id, id(100));
    assert_eq!(result.metadata.snapshot_id, id(99));
    assert_eq!(result.metadata.as_of, AS_OF);
}

#[tokio::test]
async fn scores_only_eligible_and_represented_routes_with_an_exact_independent_score() {
    let mut snapshot = Snapshot::new();
    let intents = (1..=200)
        .map(|row| intent(row, 1000 + row, "PAID", CURRENT))
        .collect::<Vec<_>>();
    let attempts = (1..=200)
        .map(|row| {
            let (provider, failed) = if row <= 100 {
                ("first", row <= 5)
            } else {
                ("second", row <= 120)
            };
            attempt(
                row,
                row,
                2000 + row,
                provider,
                if failed { "FAILED" } else { "SUCCEEDED" },
                CURRENT,
            )
        })
        .collect::<Vec<_>>();
    let latency = (1..=200)
        .map(|row| (id(row), if row <= 100 { 1_000 } else { 500 }))
        .collect::<BTreeMap<_, _>>();
    snapshot.append(ExportDataset::FactPaymentIntent, &intents);
    snapshot.append(ExportDataset::FactPaymentAttempt, &attempts);

    let mut disabled = candidate("disabled", 0);
    disabled.enabled = false;
    let mut stale = candidate("stale", 0);
    stale.health_observed_at -= 31;
    let mut unsupported = candidate("unsupported", 0);
    unsupported.capabilities.supports_authenticated_inquiry = false;
    let mut other_tenant = candidate("foreign", 0);
    other_tenant.tenant = TenantContext::new(scope().tenant_id(), EnvironmentMode::Live);
    let mut candidates = vec![
        candidate("second", 0),
        disabled,
        candidate("first", AMOUNT / 10 + 1),
        stale,
        unsupported,
        other_tenant,
    ];
    let policy = policy();
    let mut req = request();
    req.routing = Some(routing(&candidates, &policy, &latency));
    let result = evaluate(
        scope(),
        id(100),
        &snapshot.manifest,
        &snapshot.parts,
        &req,
        Limits::default(),
    )
    .await
    .unwrap();
    let Some(Evidence::Observed(advice)) = &result.routing else {
        panic!("missing route {:?}", result.routing)
    };
    assert_eq!(advice.valid_until, AS_OF + 31_000_000);
    assert_eq!(
        advice
            .ranked
            .iter()
            .map(|reason| (reason.provider.as_str(), reason.score))
            .collect::<Vec<_>>(),
        [("first", 9150), ("second", 8650)]
    );
    assert_eq!(advice.ranked[0].terminal_samples, 100);
    assert_eq!(advice.ranked[0].success_bps, 9500);
    assert_eq!(advice.ranked[0].mean_latency_ms, 1000);
    assert_eq!(advice.ranked[0].confidence, Confidence::Strong);

    candidates.reverse();
    let mut req = request();
    req.routing = Some(routing(&candidates, &policy, &latency));
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &req,
            Limits::default()
        )
        .await
        .unwrap(),
        result
    );

    let prior = [PriorRoute {
        status: AttemptStatus::Unknown,
        attempt_id: AttemptId::from_bytes([44; 16]),
        operation_id: OperationId::from_bytes([45; 16]),
        provider_key: "first",
    }];
    req.routing.as_mut().unwrap().history.prior = &prior;
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &req,
            Limits::default()
        )
        .await
        .unwrap()
        .routing,
        Some(Evidence::Unavailable(Unavailable::OrderBlocked))
    );
    req.routing.as_mut().unwrap().history.prior = &[];
    req.routing.as_mut().unwrap().latency = None;
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &req,
            Limits::default()
        )
        .await
        .unwrap()
        .routing,
        Some(Evidence::Unavailable(Unavailable::HistoricalFieldMissing))
    );
    req.routing = Some(routing(&candidates, &policy, &latency));
    req.now += 900_000_000;
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &req,
            Limits::default()
        )
        .await
        .unwrap()
        .routing,
        Some(Evidence::Unavailable(Unavailable::StaleSnapshot))
    );
}

#[tokio::test]
async fn detects_a_shift_with_equal_windows_and_suppresses_sparse_signals() {
    let mut snapshot = Snapshot::new();
    let attempts = (1..=40)
        .map(|row| {
            let failed = row <= 5 || (21..=35).contains(&row);
            attempt(
                row,
                row,
                row + 100,
                "first",
                if failed { "FAILED" } else { "SUCCEEDED" },
                if row <= 20 { BASELINE } else { CURRENT },
            )
        })
        .collect::<Vec<_>>();
    snapshot.append(ExportDataset::FactPaymentAttempt, &attempts);
    let refunds = (1..=40)
        .map(|row| {
            // The current window has zero successful refunds, including one at the excluded end.
            refund(
                row,
                row,
                "SUCCEEDED",
                if row <= 20 {
                    BASELINE
                } else {
                    "2027-01-15 08:00:00+00"
                },
            )
        })
        .collect::<Vec<_>>();
    snapshot.append(ExportDataset::FactRefund, &refunds);
    snapshot.append(ExportDataset::FactMoneyEvent, &[claim(1, 1, BASELINE)]);
    let req = request();
    let result = evaluate(
        scope(),
        id(101),
        &snapshot.manifest,
        &snapshot.parts,
        &req,
        Limits::default(),
    )
    .await
    .unwrap();
    let Evidence::Observed(failure) = result.anomalies[&Signal::AttemptFailureShare] else {
        panic!("expected rate")
    };
    assert_eq!(
        (
            failure.baseline.value,
            failure.baseline.samples,
            failure.current.value,
            failure.current.samples,
            failure.flagged
        ),
        (5, 20, 15, 20, true)
    );
    for signal in [
        Signal::SuccessfulRefundVolume,
        Signal::SuccessfulRefundAmount,
    ] {
        let Evidence::Observed(refunds) = result.anomalies[&signal] else {
            panic!("expected refund anomaly")
        };
        assert_eq!(
            (
                refunds.baseline.samples,
                refunds.current.samples,
                refunds.flagged
            ),
            (20, 0, true)
        );
    }
    assert_eq!(
        result.anomalies[&Signal::EvidenceClaimVolume],
        Evidence::Unavailable(Unavailable::InsufficientSample)
    );
    assert_eq!(
        result.anomalies[&Signal::SettlementFailureShare],
        Evidence::Unavailable(Unavailable::DatasetMissing(Dataset::Settlements))
    );

    snapshot.manifest.completeness = Completeness::Partial;
    let partial = evaluate(
        scope(),
        id(101),
        &snapshot.manifest,
        &snapshot.parts,
        &req,
        Limits::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        partial.anomalies[&Signal::AttemptFailureShare],
        Evidence::Unavailable(Unavailable::PartialSnapshot)
    );
    assert_eq!(
        partial.recovery,
        Evidence::Unavailable(Unavailable::PartialSnapshot)
    );
    assert!(matches!(partial.analytics.attempts, Evidence::Observed(_)));
}

#[tokio::test]
async fn missing_and_empty_sources_differ_and_scope_and_quotas_fail_closed() {
    let mut snapshot = Snapshot::new();
    snapshot.append(ExportDataset::FactPaymentIntent, &[]);
    let req = request();
    let result = evaluate(
        scope(),
        id(100),
        &snapshot.manifest,
        &snapshot.parts,
        &req,
        Limits::default(),
    )
    .await
    .unwrap();
    assert!(
        matches!(result.analytics.orders, Evidence::Observed(metrics) if metrics.distinct_orders == 0)
    );
    assert_eq!(
        result.recovery,
        Evidence::Unavailable(Unavailable::DatasetMissing(Dataset::PaymentAttempts))
    );
    let foreign = TenantContext::new(scope().tenant_id(), EnvironmentMode::Live);
    assert_eq!(
        evaluate(
            foreign,
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &req,
            Limits::default()
        )
        .await
        .unwrap_err(),
        E::Scope
    );

    let mut req = request();
    let permissions = BTreeMap::new();
    req.recovery = Some(SnapshotEvidence {
        scope: scope(),
        snapshot_id: id(100),
        as_of: AS_OF,
        values: &permissions,
    });
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &req,
            Limits::default()
        )
        .await
        .unwrap_err(),
        E::Manifest
    );
    let req = request();
    snapshot.append(
        ExportDataset::FactPaymentIntent,
        &[intent(1, 5, "UNPAID", CURRENT)],
    );
    snapshot.append(
        ExportDataset::FactPaymentAttempt,
        &[attempt(1, 1, 6, "first", "UNKNOWN", CURRENT)],
    );
    let limits = Limits {
        result_rows: 1,
        ..Limits::default()
    };
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &req,
            limits
        )
        .await
        .unwrap_err(),
        E::RowLimit
    );
}

#[tokio::test]
async fn stable_settlement_cohorts_do_not_raise_an_alert_and_missing_fees_are_unknown() {
    use std::sync::Arc;

    use analytics_worker::{DatasetManifest, SCHEMA_VERSION, encode_part, schema};
    use arrow::{
        array::{Decimal128Array, StringArray, TimestampMicrosecondArray},
        record_batch::RecordBatch,
    };

    let mut snapshot = Snapshot::new();
    let batch = RecordBatch::try_new(
        schema(Dataset::Settlements),
        vec![
            Arc::new(StringArray::from(vec![scope().tenant_id().to_string(); 40])),
            Arc::new(StringArray::from(vec!["test"; 40])),
            Arc::new(StringArray::from(
                (1..=40).map(|row| id(row).to_string()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec!["first"; 40])),
            Arc::new(StringArray::from(
                (0..40)
                    .map(|row| if row % 20 < 3 { "FAILED" } else { "PAID_OUT" })
                    .collect::<Vec<_>>(),
            )),
            Arc::new(
                Decimal128Array::from(vec![i128::from(AMOUNT); 40])
                    .with_precision_and_scale(28, 0)
                    .unwrap(),
            ),
            Arc::new(StringArray::from(vec!["INR"; 40])),
            Arc::new(
                TimestampMicrosecondArray::from(
                    (0..40)
                        .map(|row| {
                            if row < 20 {
                                AS_OF - 90_000_000
                            } else {
                                AS_OF - 30_000_000
                            }
                        })
                        .collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
        ],
    )
    .unwrap();
    let part = encode_part(scope(), Dataset::Settlements, &[batch]).unwrap();
    snapshot
        .parts
        .insert(part.manifest().sha256, part.bytes().clone());
    snapshot.manifest.datasets.push(DatasetManifest {
        dataset: Dataset::Settlements,
        schema_version: SCHEMA_VERSION,
        parts: vec![part.manifest().clone()],
    });
    let result = evaluate(
        scope(),
        id(123),
        &snapshot.manifest,
        &snapshot.parts,
        &request(),
        Limits::default(),
    )
    .await
    .unwrap();
    let Evidence::Observed(settlement) = result.anomalies[&Signal::SettlementFailureShare] else {
        panic!("missing settlement rate")
    };
    assert_eq!(settlement.baseline, settlement.current);
    assert_eq!(
        (
            settlement.current.value,
            settlement.current.samples,
            settlement.flagged
        ),
        (3, 20, false)
    );
    assert_eq!(
        result.anomalies[&Signal::FeeAmount],
        Evidence::Unavailable(Unavailable::DatasetMissing(Dataset::ProcessingCosts))
    );
}

#[tokio::test]
async fn an_out_of_window_claim_blocks_both_advisories_for_a_touched_unpaid_order() {
    use domain::OrderId;

    let mut snapshot = Snapshot::new();
    snapshot.append(
        ExportDataset::FactPaymentIntent,
        &[intent(1, 111, "UNPAID", CURRENT)],
    );
    snapshot.append(ExportDataset::FactPaymentAttempt, &[]);
    snapshot.append(ExportDataset::FactMoneyEvent, &[claim(1, 1, BASELINE)]);
    snapshot.append(ExportDataset::FactRefund, &[]);
    let permissions = BTreeMap::from([(
        id(111),
        RecoveryPermission {
            order: OrderWindow {
                status: OrderStatus::Open,
                expires_at: 1_800_000_001,
            },
            consented: true,
        },
    )]);
    let candidates = [candidate("first", 1), candidate("second", 2)];
    let policy = policy();
    let latency = BTreeMap::new();
    let mut route = routing(&candidates, &policy, &latency);
    route.request.order_id = OrderId::from_bytes(111_u128.to_be_bytes());
    let mut req = request();
    req.routing = Some(route);
    req.recovery = Some(SnapshotEvidence {
        scope: scope(),
        snapshot_id: id(99),
        as_of: AS_OF,
        values: &permissions,
    });
    let report = evaluate(
        scope(),
        id(100),
        &snapshot.manifest,
        &snapshot.parts,
        &req,
        Limits::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        report.analytics.evidence_claims,
        Evidence::Observed(Volume::default())
    );
    assert_eq!(
        report.routing,
        Some(Evidence::Unavailable(Unavailable::OrderBlocked))
    );
    let Evidence::Observed(recovery) = report.recovery else {
        panic!("recovery unavailable")
    };
    assert!(recovery.order_ids.is_empty());
    assert_eq!(recovery.eligible, Volume::default());
}
