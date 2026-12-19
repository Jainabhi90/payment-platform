#[path = "../tests/support/fi_fixture.rs"]
mod fixture;

use std::{
    collections::BTreeMap,
    env,
    time::{Duration, Instant},
};

use analytics_worker::{
    Limits,
    intelligence::{Evidence, RecoveryPermission, Signal, SnapshotEvidence, Volume, evaluate},
};
use database::ExportDataset;
use domain::{OrderStatus, payment::OrderWindow};
use fixture::*;

const PART_ROWS: u64 = 10_000;
const WARM_RUNS: usize = 7;

fn synthetic_snapshot(size: u64) -> Snapshot {
    let mut snapshot = Snapshot::new();
    let part_rows = if size > 250_000 { 50_000 } else { PART_ROWS };
    for start in (1..=size).step_by(usize::try_from(part_rows).unwrap()) {
        let end = (start + part_rows - 1).min(size);
        let when = |row| if row % 2 == 0 { CURRENT } else { BASELINE };
        let linked_credit = |row| if row % 4 == 0 { row - 1 } else { row };
        let intents = (start..=end)
            .map(|row| {
                intent(
                    row,
                    size + row,
                    if row % 4 == 0 { "UNPAID" } else { "PAID" },
                    when(row),
                )
            })
            .collect::<Vec<_>>();
        snapshot.append(ExportDataset::FactPaymentIntent, &intents);
        let attempts = (start..=end)
            .map(|row| {
                attempt(
                    row,
                    row,
                    row,
                    if row % 4 < 2 { "first" } else { "second" },
                    if row % 4 == 0 { "FAILED" } else { "SUCCEEDED" },
                    when(row),
                )
            })
            .collect::<Vec<_>>();
        snapshot.append(ExportDataset::FactPaymentAttempt, &attempts);
        let claims = (start..=end)
            .map(|row| claim(row, linked_credit(row), when(row)))
            .collect::<Vec<_>>();
        snapshot.append(ExportDataset::FactMoneyEvent, &claims);
        let refunds = (start..=end)
            .map(|row| refund(row, linked_credit(row), "SUCCEEDED", when(row)))
            .collect::<Vec<_>>();
        snapshot.append(ExportDataset::FactRefund, &refunds);
    }
    snapshot
}

async fn measure(total_rows: u64) {
    let size = total_rows / 4;
    let start = Instant::now();
    let snapshot = synthetic_snapshot(size);
    let encode = start.elapsed();
    let bytes: usize = snapshot.parts.values().map(|part| part.len()).sum();
    let candidates = [candidate("first", 1), candidate("second", 1)];
    let policy = policy();
    let latency = (2..=size)
        .step_by(2)
        .map(|row| (id(row), 500))
        .collect::<BTreeMap<_, _>>();
    let permissions = BTreeMap::from([(
        id(size * 2),
        RecoveryPermission {
            order: OrderWindow {
                status: OrderStatus::Open,
                expires_at: 1_800_000_100,
            },
            consented: true,
        },
    )]);
    let mut req = request();
    req.routing = Some(routing(&candidates, &policy, &latency));
    req.recovery = Some(SnapshotEvidence {
        scope: scope(),
        snapshot_id: id(99),
        as_of: AS_OF,
        values: &permissions,
    });
    let rows = usize::try_from(total_rows).unwrap();
    let large = total_rows == 10_000_000;
    let limits = Limits {
        timeout: Duration::from_secs(120),
        input_bytes: bytes,
        input_rows: rows,
        result_rows: rows,
        result_bytes: if large { 3 } else { 1 } * 1024 * 1024 * 1024,
        memory_bytes: if large { 10 } else { 1 } * 1024 * 1024 * 1024,
    };
    let mut samples = [Duration::ZERO; WARM_RUNS + 1];
    for sample in &mut samples {
        let start = Instant::now();
        let report = evaluate(
            scope(),
            id(100),
            &snapshot.manifest,
            &snapshot.parts,
            &req,
            limits,
        )
        .await
        .unwrap();
        *sample = start.elapsed();
        assert_eq!(
            report.analytics.evidence_claims,
            Evidence::Observed(Volume {
                count: size / 2,
                amount_minor: i128::from(AMOUNT) * i128::from(size / 2),
            })
        );
        assert_eq!(
            report.analytics.successful_refunds,
            Evidence::Observed(Volume {
                count: size / 2,
                amount_minor: i128::from(10 * (size / 2)),
            })
        );
        let Some(Evidence::Observed(route)) = report.routing else {
            panic!("missing route")
        };
        assert_eq!(route.ranked[0].provider, "second");
        assert_eq!(route.ranked[0].terminal_samples, size / 4);
        let Evidence::Observed(failure) = report.anomalies[&Signal::AttemptFailureShare] else {
            panic!("missing anomaly")
        };
        assert_eq!(
            (failure.baseline.value, failure.current.value),
            (0, i128::from(size / 4))
        );
        assert!(failure.flagged);
        let Evidence::Observed(recovery) = report.recovery else {
            panic!("missing recovery")
        };
        assert_eq!(recovery.order_ids, [id(size * 2)]);
        assert_eq!(recovery.eligible.amount_minor, i128::from(AMOUNT));
    }
    let (first, warm) = samples.split_first_mut().unwrap();
    warm.sort_unstable();
    println!(
        "rows={total_rows} parts={} parquet_bytes={bytes} encode_ms={} first_ms={} warm_p50_ms={} warm_p95_ms={} warm_samples_ms={:?}",
        snapshot.parts.len(),
        encode.as_millis(),
        first.as_millis(),
        warm[WARM_RUNS / 2].as_millis(),
        warm[WARM_RUNS - 1].as_millis(),
        warm.iter().map(Duration::as_millis).collect::<Vec<_>>()
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let sizes = env::args()
        .skip(1)
        .map(|size| size.parse().unwrap())
        .collect::<Vec<_>>();
    assert!(!sizes.is_empty(), "pass 100000, 1000000, or 10000000");
    println!(
        "arch={} os={} debug_assertions={}",
        env::consts::ARCH,
        env::consts::OS,
        cfg!(debug_assertions)
    );
    for size in sizes {
        assert!(matches!(size, 100_000 | 1_000_000 | 10_000_000));
        measure(size).await;
    }
}
