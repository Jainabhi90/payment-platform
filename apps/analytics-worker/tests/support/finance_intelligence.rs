use std::sync::Arc;

use analytics_worker::{
    AnalyticsError as E, Completeness, Dataset, DatasetManifest, Limits, SCHEMA_VERSION,
    encode_part,
    intelligence::{
        ComparisonStatus, DelayBucket, Evidence, ReconLeg, ReconOutcome, Signal, Unavailable,
        Volume, evaluate,
    },
    schema,
};
use arrow::{
    array::{ArrayRef, Decimal128Array, StringArray, TimestampMicrosecondArray},
    datatypes::DataType,
    record_batch::RecordBatch,
};
use domain::{EnvironmentMode, TenantContext};

use super::fixture::{AS_OF, Snapshot, id, request, scope};

#[derive(Clone)]
enum Cell {
    Text(String),
    Money(i128),
    Time(i64),
    Null,
}

fn text(value: impl ToString) -> Cell {
    Cell::Text(value.to_string())
}

const CURRENT: i64 = AS_OF - 30_000_000;
const BASELINE: i64 = AS_OF - 90_000_000;

fn append(snapshot: &mut Snapshot, dataset: Dataset, rows: &[Vec<Cell>]) {
    let schema = schema(dataset);
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![
            scope().tenant_id().to_string();
            rows.len()
        ])),
        Arc::new(StringArray::from(vec!["test"; rows.len()])),
    ];
    for (index, field) in schema.fields().iter().skip(2).enumerate() {
        let values = rows.iter().map(|row| &row[index]);
        let array: ArrayRef = match field.data_type() {
            DataType::Utf8 => Arc::new(StringArray::from_iter(values.map(|value| match value {
                Cell::Text(text) => Some(text.as_str()),
                Cell::Null => None,
                _ => panic!("expected text"),
            }))),
            DataType::Decimal128(28, 0) => Arc::new(
                Decimal128Array::from_iter(values.map(|value| match value {
                    Cell::Money(amount) => Some(*amount),
                    Cell::Null => None,
                    _ => panic!("expected money"),
                }))
                .with_precision_and_scale(28, 0)
                .unwrap(),
            ),
            DataType::Timestamp(_, _) => Arc::new(
                TimestampMicrosecondArray::from_iter(values.map(|value| match value {
                    Cell::Time(time) => Some(*time),
                    Cell::Null => None,
                    _ => panic!("expected time"),
                }))
                .with_timezone("UTC"),
            ),
            kind => panic!("unsupported test column {kind:?}"),
        };
        columns.push(array);
    }
    let batch = RecordBatch::try_new(schema, columns).unwrap();
    let part = encode_part(scope(), dataset, &[batch]).unwrap();
    snapshot
        .parts
        .insert(part.manifest().sha256, part.bytes().clone());
    if let Some(table) = snapshot
        .manifest
        .datasets
        .iter_mut()
        .find(|table| table.dataset == dataset)
    {
        table.parts.push(part.manifest().clone());
    } else {
        snapshot.manifest.datasets.push(DatasetManifest {
            dataset,
            schema_version: SCHEMA_VERSION,
            parts: vec![part.manifest().clone()],
        });
    }
}

fn comparison(
    row: u64,
    leg: &str,
    key: u64,
    observed: Option<(&str, i128)>,
    expected: Cell,
    due: Cell,
    at: i64,
) -> Vec<Cell> {
    use Cell::*;
    let (reference, amount, observed_at) = observed.map_or((Null, Null, Null), |(key, amount)| {
        (text(key), Money(amount), Time(at - 1))
    });
    vec![
        text(id(row)),
        text(leg),
        text("bank"),
        text("acct"),
        text(id(key)),
        reference,
        expected,
        amount,
        text("INR"),
        due,
        observed_at,
        Time(at),
    ]
}

#[tokio::test]
async fn both_reconciliation_legs_quarantine_replays_and_report_exact_independent_variance() {
    use Cell::*;
    let mut snapshot = Snapshot::new();
    let payment = "PAYMENT_TO_PROVIDER";
    let bank = "SETTLEMENT_TO_BANK";
    let prior = comparison(
        9,
        payment,
        9,
        Some(("replayed", 900)),
        Money(900),
        Null,
        BASELINE,
    );
    append(&mut snapshot, Dataset::ReconComparisons, &[prior]);
    append(
        &mut snapshot,
        Dataset::ReconComparisons,
        &[
            comparison(
                1,
                payment,
                1,
                Some(("clean", 100)),
                Money(100),
                Time(AS_OF),
                CURRENT,
            ),
            comparison(
                2,
                payment,
                2,
                Some(("short", 105)),
                Money(120),
                Null,
                CURRENT,
            ),
            comparison(3, payment, 3, Some(("orphan", 30)), Null, Null, CURRENT),
            comparison(4, payment, 4, None, Money(400), Time(AS_OF), CURRENT),
            comparison(5, payment, 5, None, Money(80), Time(AS_OF - 1), CURRENT),
            comparison(6, payment, 6, None, Money(55), Null, CURRENT),
            comparison(
                7,
                payment,
                7,
                Some(("replayed", 900)),
                Money(900),
                Null,
                CURRENT,
            ),
            comparison(
                8,
                bank,
                7,
                Some(("replayed", 200)),
                Money(200),
                Time(CURRENT - 2),
                CURRENT,
            ),
            comparison(10, bank, 10, Some(("over", 111)), Money(100), Null, CURRENT),
        ],
    );
    let outcomes = [
        "CLEAN_MATCH",
        "TIMING_OPEN",
        "SETTLEMENT_LATE",
        "FEE_TAX_VARIANCE",
        "AMOUNT_VARIANCE",
        "MISSING_SETTLEMENT",
        "MISSING_PAYMENT",
        "DUPLICATE",
        "REFUND_MISMATCH",
        "DISPUTE_UNPOSTED",
        "SETTLEMENT_FAILED",
        "REVERSAL_OVERDUE",
        "SOURCE_DATA_INVALID",
    ];
    append(
        &mut snapshot,
        Dataset::ReconCases,
        &outcomes
            .iter()
            .enumerate()
            .map(|(index, outcome)| {
                let observed = match *outcome {
                    "CLEAN_MATCH" => Money(100),
                    "AMOUNT_VARIANCE" => Money(120),
                    "DUPLICATE" | "SOURCE_DATA_INVALID" => Money(999),
                    _ => Null,
                };
                vec![
                    text(id(u64::try_from(index).unwrap() + 1)),
                    text("OPEN"),
                    text(outcome),
                    Money(100),
                    observed,
                    text("INR"),
                    Time(CURRENT),
                ]
            })
            .collect::<Vec<_>>(),
    );
    let report = evaluate(
        scope(),
        id(100),
        &snapshot.manifest,
        &snapshot.parts,
        &request(),
        Limits::default(),
    )
    .await
    .unwrap();
    let Evidence::Observed(legs) = &report.reconciliation.by_leg else {
        panic!("missing comparison legs")
    };
    let payment = &legs[&ReconLeg::PaymentToProvider];
    for classification in [
        ComparisonStatus::Matched,
        ComparisonStatus::AmountVariance,
        ComparisonStatus::MissingExpectation,
        ComparisonStatus::TimingOpen,
        ComparisonStatus::MissingObservation,
        ComparisonStatus::DueDateUnavailable,
        ComparisonStatus::Duplicate,
    ] {
        assert_eq!(payment.classifications[&classification], 1);
    }
    assert_eq!(
        (
            payment.variance.pairs,
            payment.variance.expected_minor,
            payment.variance.observed_minor,
            payment.variance.signed_minor,
            payment.variance.absolute_minor
        ),
        (2, 220, 205, -15, 15)
    );
    assert_eq!(
        payment.without_observation,
        Volume {
            count: 3,
            amount_minor: 535
        }
    );
    let bank = &legs[&ReconLeg::SettlementToBank];
    assert_eq!(bank.classifications[&ComparisonStatus::LateMatch], 1);
    assert_eq!(bank.variance.signed_minor, 11);
    assert_eq!(
        payment.unexpected_observation,
        Volume {
            count: 1,
            amount_minor: 30
        }
    );
    let Evidence::Observed(cases) = &report.reconciliation.case_outcomes else {
        panic!("missing case outcomes")
    };
    assert_eq!(cases.classifications.len(), 13);
    assert_eq!(cases.classifications[&ReconOutcome::Duplicate], 1);
    assert_eq!((cases.variance.pairs, cases.variance.signed_minor), (2, 20));
    snapshot.manifest.datasets.reverse();
    snapshot
        .manifest
        .datasets
        .iter_mut()
        .for_each(|table| table.parts.reverse());
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &request(),
            Limits::default()
        )
        .await
        .unwrap(),
        report
    );
}

fn cost(
    id_num: u64,
    operation: u64,
    schedule: &str,
    [gross, fee, tax]: [i128; 3],
    at: i64,
) -> Vec<Cell> {
    use Cell::*;
    vec![
        text(id(id_num)),
        text(id(operation)),
        text("upi_intent"),
        text("bank"),
        text("acct"),
        text(schedule),
        Money(gross),
        Money(fee),
        Money(tax),
        text("INR"),
        Time(at),
    ]
}

#[tokio::test]
async fn cost_breakdown_feeds_the_same_fee_anomaly_and_replays_withhold_the_signal() {
    let mut snapshot = Snapshot::new();
    let mut rows = (1..=40)
        .map(|index| {
            let (fee, tax, at) = if index <= 20 {
                (10, 3, BASELINE)
            } else {
                (25, 4, CURRENT)
            };
            cost(index, index, "contract-v1", [1000, fee, tax], at)
        })
        .collect::<Vec<_>>();
    rows.push(cost(41, 41, "contract-v2", [1, 3, 1], CURRENT));
    append(&mut snapshot, Dataset::ProcessingCosts, &rows);
    let report = evaluate(
        scope(),
        id(100),
        &snapshot.manifest,
        &snapshot.parts,
        &request(),
        Limits::default(),
    )
    .await
    .unwrap();
    let Evidence::Observed(costs) = &report.processing_cost else {
        panic!("missing costs")
    };
    assert_eq!(
        (
            costs.total.processed.count,
            costs.total.processed.amount_minor
        ),
        (21, 20_001)
    );
    assert_eq!(
        (
            costs.total.fee_minor,
            costs.total.tax_minor,
            costs.total.total_cost_minor,
            costs.total.net_after_processing_minor
        ),
        (503, 81, 584, 19_417)
    );
    assert_eq!(costs.total.effective_cost_bps(), Some(291));
    assert_eq!(
        costs
            .by_cohort
            .values()
            .map(|row| row.net_after_processing_minor)
            .sum::<i128>(),
        19_417
    );
    let Evidence::Observed(fees) = report.anomalies[&Signal::FeeAmount] else {
        panic!("missing fee signal")
    };
    assert_eq!(
        (
            fees.baseline.value,
            fees.current.value,
            fees.current.samples,
            fees.flagged
        ),
        (200, 503, 21, true)
    );
    append(
        &mut snapshot,
        Dataset::ProcessingCosts,
        &[cost(42, 21, "changed-version", [1000, 999, 10], BASELINE)],
    );
    let revised = evaluate(
        scope(),
        id(100),
        &snapshot.manifest,
        &snapshot.parts,
        &request(),
        Limits::default(),
    )
    .await
    .unwrap();
    let Evidence::Observed(costs) = revised.processing_cost else {
        panic!("missing costs")
    };
    assert_eq!(
        (
            costs.duplicate_rows,
            costs.total.fee_minor,
            costs.total.tax_minor
        ),
        (1, 478, 77)
    );
    assert_eq!(
        revised.anomalies[&Signal::FeeAmount],
        Evidence::Unavailable(Unavailable::DuplicateEvidence)
    );
}

fn settlement(row: u64, amount: i128, status: &str) -> Vec<Cell> {
    vec![
        text(id(row)),
        text("bank"),
        text(status),
        Cell::Money(amount),
        text("INR"),
        Cell::Time(CURRENT - 20_000_000),
    ]
}

fn payout(
    row: u64,
    settlement: u64,
    bank: &str,
    credit: Option<(&str, i128)>,
    provider: Cell,
    charges: Option<[i128; 3]>,
) -> Vec<Cell> {
    use Cell::*;
    let (reference, received, at) = credit.map_or((Null, Null, Null), |(key, value)| {
        (text(key), Money(value), Time(CURRENT + 1))
    });
    let charges = charges.map_or([Null, Null, Null], |amounts| amounts.map(Money));
    vec![
        text(id(row)),
        text(id(settlement)),
        text(bank),
        reference,
        provider,
        received,
        charges[0].clone(),
        charges[1].clone(),
        charges[2].clone(),
        text("INR"),
        Time(CURRENT),
        at,
        Time(CURRENT + 2),
    ]
}

#[tokio::test]
async fn settlement_uses_bank_evidence_for_variance_and_reconciles_gross_to_net_with_costs() {
    use Cell::*;
    let mut snapshot = Snapshot::new();
    append(
        &mut snapshot,
        Dataset::Settlements,
        &[
            settlement(1, 100, "PAID_OUT"),
            settlement(2, 200, "PROCESSING"),
            settlement(3, 300, "PAID_OUT"),
            settlement(4, 400, "EXPECTED"),
            settlement(5, 500, "PROCESSING"),
            settlement(6, 600, "PROCESSING"),
            settlement(7, 40, "PAID_OUT"),
        ],
    );
    append(
        &mut snapshot,
        Dataset::SettlementObservations,
        &[
            payout(
                1,
                1,
                "main",
                Some(("credit-1", 95)),
                Money(97),
                Some([130, 25, 5]),
            ),
            payout(2, 2, "main", None, Money(200), None),
            payout(3, 3, "main", None, Null, None),
            payout(5, 5, "main", Some(("duplicate", 500)), Null, None),
            payout(6, 6, "main", Some(("duplicate", 600)), Null, None),
            payout(7, 7, "secondary", Some(("duplicate", 40)), Null, None),
        ],
    );
    append(
        &mut snapshot,
        Dataset::ProcessingCosts,
        &[cost(1, 99, "contract-v1", [130, 25, 5], CURRENT)],
    );
    let report = evaluate(
        scope(),
        id(100),
        &snapshot.manifest,
        &snapshot.parts,
        &request(),
        Limits::default(),
    )
    .await
    .unwrap();
    let Evidence::Observed(detail) = report.settlement.observation_details else {
        panic!("missing settlement details")
    };
    let Evidence::Observed(expected) = report.settlement.expected_by_provider else {
        panic!("missing expected totals")
    };
    assert_eq!(
        expected["bank"],
        Volume {
            count: 7,
            amount_minor: 2140
        }
    );
    assert_eq!(
        detail.bank_credited,
        Volume {
            count: 2,
            amount_minor: 135
        }
    );
    assert_eq!(detail.expected_vs_bank.signed_minor, -5);
    assert_eq!(detail.provider_vs_bank.signed_minor, -2);
    assert_eq!(
        detail.overdue_expected,
        Volume {
            count: 1,
            amount_minor: 200
        }
    );
    assert_eq!(
        detail.credited_delay[&DelayBucket::UpToOneDay].amount_minor,
        135
    );
    assert_eq!(
        detail.outstanding_age[&DelayBucket::UpToOneDay].amount_minor,
        200
    );
    assert_eq!(
        (
            detail.paid_status_without_bank_credit,
            detail.duplicate_rows,
            detail.excluded_settlements,
            detail.missing_observation_rows
        ),
        (1, 2, 2, 1)
    );
    let Evidence::Observed(costs) = report.processing_cost else {
        panic!("missing costs")
    };
    assert_eq!(detail.gross_to_net, costs.total);
    assert_eq!(detail.gross_to_net.net_after_processing_minor, 100);
}

#[tokio::test]
async fn finance_gates_incomplete_inputs_and_rejects_malformed_or_cross_mode_sources() {
    use Cell::*;
    let mut snapshot = Snapshot::new();
    append(
        &mut snapshot,
        Dataset::ProcessingCosts,
        &[cost(1, 1, "contract-v1", [100, 20, 3], CURRENT)],
    );
    snapshot.manifest.completeness = Completeness::Partial;
    let partial = evaluate(
        scope(),
        id(100),
        &snapshot.manifest,
        &snapshot.parts,
        &request(),
        Limits::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        partial.processing_cost,
        Evidence::Unavailable(Unavailable::PartialSnapshot)
    );
    assert_eq!(
        partial.anomalies[&Signal::FeeAmount],
        Evidence::Unavailable(Unavailable::PartialSnapshot)
    );
    assert_eq!(
        partial.reconciliation.by_leg,
        Evidence::Unavailable(Unavailable::DatasetMissing(Dataset::ReconComparisons))
    );
    assert_eq!(
        partial.settlement.observation_details,
        Evidence::Unavailable(Unavailable::DatasetMissing(Dataset::Settlements))
    );
    let live = TenantContext::new(scope().tenant_id(), EnvironmentMode::Live);
    snapshot.manifest.scope = live;
    assert_eq!(
        evaluate(
            live,
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &request(),
            Limits::default()
        )
        .await
        .unwrap_err(),
        E::Scope
    );
    snapshot.manifest.scope = scope();
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &request(),
            Limits {
                result_bytes: 1,
                ..Limits::default()
            }
        )
        .await
        .unwrap_err(),
        E::ByteLimit
    );

    let mut snapshot = Snapshot::new();
    append(
        &mut snapshot,
        Dataset::Settlements,
        &[settlement(1, 100, "PAID_OUT")],
    );
    append(
        &mut snapshot,
        Dataset::SettlementObservations,
        &[payout(
            1,
            1,
            "main",
            Some(("credit", 100)),
            Null,
            Some([130, 20, 5]),
        )],
    );
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &request(),
            Limits::default()
        )
        .await
        .unwrap_err(),
        E::Data
    );
    let mut malformed = Snapshot::new();
    let mut future = comparison(
        1,
        "PAYMENT_TO_PROVIDER",
        1,
        Some(("credit", 100)),
        Money(100),
        Null,
        CURRENT,
    );
    future[10] = Time(CURRENT + 1);
    append(&mut malformed, Dataset::ReconComparisons, &[future]);
    assert_eq!(
        evaluate(
            scope(),
            id(100),
            &malformed.manifest,
            &malformed.parts,
            &request(),
            Limits::default()
        )
        .await
        .unwrap_err(),
        E::Data
    );
}
