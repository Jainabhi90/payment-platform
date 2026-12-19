use std::{
    collections::BTreeMap,
    env,
    sync::Arc,
    time::{Duration, Instant},
};

use analytics_worker::{
    Completeness, Dataset, DatasetManifest, Limits, SCHEMA_VERSION, SnapshotManifest, encode_part,
    query, schema,
};
use arrow::{
    array::{ArrayRef, Decimal128Array, Int64Array, StringArray, TimestampMicrosecondArray},
    ipc::reader::StreamReader,
    record_batch::RecordBatch,
};
use domain::{EnvironmentMode, MAX_MONEY_MINOR, TenantContext, TenantId, Uuid};

const AS_OF: i64 = 1_800_000_000_000_000;
const DATASET: Dataset = Dataset::MoneyEvents;
const PROVIDERS: [&str; 4] = ["synthetic-a", "synthetic-b", "synthetic-c", "synthetic-d"];
const PART_ROWS: usize = 10_000;
const BATCH_ROWS: usize = 1_024;
const RUNS: usize = 3;

fn facts(scope: TenantContext, start: usize, end: usize) -> RecordBatch {
    let rows = end - start;
    let text = |value: &str| Arc::new(StringArray::from(vec![value; rows])) as ArrayRef;
    let amounts = (start..end).map(|row| {
        if row % 4 == 3 {
            -i128::from(MAX_MONEY_MINOR)
        } else {
            i128::from(MAX_MONEY_MINOR)
        }
    });
    RecordBatch::try_new(
        schema(DATASET),
        vec![
            text(&scope.tenant_id().to_string()),
            text(scope.mode().as_str()),
            Arc::new(StringArray::from_iter_values((start..end).map(|row| {
                Uuid::from_bytes(((row as u128) + 1).to_be_bytes()).to_string()
            }))),
            text("SYNTHETIC_MONEY_EVENT"),
            text(&Uuid::from_bytes([5; 16]).to_string()),
            text(&Uuid::from_bytes([6; 16]).to_string()),
            Arc::new(StringArray::from_iter_values(
                (start..end).map(|row| PROVIDERS[row % 4]),
            )),
            text("synthetic-account"),
            Arc::new(
                Decimal128Array::from_iter_values(amounts)
                    .with_precision_and_scale(28, 0)
                    .unwrap(),
            ),
            text("INR"),
            Arc::new(TimestampMicrosecondArray::from(vec![AS_OF; rows]).with_timezone("UTC")),
        ],
    )
    .unwrap()
}

async fn baseline(rows: usize) {
    let scope = TenantContext::new(TenantId::from_bytes([1; 16]), EnvironmentMode::Test);
    let snapshot_id = Uuid::from_bytes([2; 16]);
    let build_start = Instant::now();
    let mut dataset = DatasetManifest {
        dataset: DATASET,
        schema_version: SCHEMA_VERSION,
        parts: Vec::new(),
    };
    let mut files = BTreeMap::new();
    for start in (0..rows).step_by(PART_ROWS) {
        let end = rows.min(start + PART_ROWS);
        let batches = (start..end)
            .step_by(BATCH_ROWS)
            .map(|batch_start| facts(scope, batch_start, end.min(batch_start + BATCH_ROWS)))
            .collect::<Vec<_>>();
        let part = encode_part(scope, DATASET, &batches).unwrap();
        let manifest = part.manifest();
        assert!(
            files
                .insert(manifest.sha256, part.bytes().clone())
                .is_none()
        );
        dataset.parts.push(manifest.clone());
    }
    let encode = build_start.elapsed();
    let input_bytes = files.values().map(|part| part.len()).sum::<usize>();
    let manifest = SnapshotManifest {
        scope,
        snapshot_id,
        as_of: AS_OF,
        completeness: Completeness::Complete,
        definition_version: 1,
        datasets: vec![dataset],
    };
    let mut elapsed = [Duration::ZERO; RUNS];
    let mut result_bytes = 0;
    for (run, sample) in elapsed.iter_mut().enumerate() {
        let query_id = Uuid::from_bytes([u8::try_from(run).unwrap() + 10; 16]);
        let start = Instant::now();
        let result = query(
            scope,
            query_id,
            "SELECT provider_key, COUNT(*) AS event_count, SUM(amount_minor) AS total_minor
             FROM fact_money_event GROUP BY provider_key ORDER BY provider_key",
            &manifest,
            &files,
            Limits {
                timeout: Duration::from_secs(120),
                input_bytes,
                input_rows: rows,
                memory_bytes: 768 * 1024 * 1024,
                ..Limits::default()
            },
        )
        .await
        .unwrap();
        *sample = start.elapsed();
        assert_eq!(result.row_count, 4);
        assert_eq!(result.metadata.query_id, query_id);
        assert_eq!(result.metadata.snapshot_id, snapshot_id);
        assert_eq!(result.metadata.as_of, AS_OF);
        assert_eq!(result.metadata.completeness, Completeness::Complete);
        assert_eq!(result.metadata.definition_version, 1);
        let mut results = 0;
        for batch in StreamReader::try_new(result.arrow_ipc.as_ref(), None).unwrap() {
            let batch = batch.unwrap();
            let providers = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let counts = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let totals = batch
                .column(2)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                assert_eq!(providers.value(row), PROVIDERS[results]);
                assert_eq!(usize::try_from(counts.value(row)).unwrap(), rows / 4);
                let expected = i128::from(counts.value(row)) * i128::from(MAX_MONEY_MINOR);
                assert_eq!(
                    totals.value(row),
                    if results == 3 { -expected } else { expected }
                );
                results += 1;
            }
        }
        assert_eq!(results, PROVIDERS.len());
        result_bytes = result.arrow_ipc.len();
    }
    elapsed.sort_unstable();
    let median = elapsed[RUNS / 2];
    println!(
        "rows={rows} files={} input_bytes={input_bytes} result_bytes={result_bytes} encode_ms={} query_ms={:?} median_ms={} rows_per_sec={:.0}",
        files.len(),
        encode.as_millis(),
        elapsed.map(|d| d.as_millis()),
        median.as_millis(),
        rows as f64 / median.as_secs_f64()
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let sizes: Vec<_> = env::args().skip(1).collect();
    assert!(
        !sizes.is_empty(),
        "provide 100000 and/or 1000000 as arguments"
    );
    println!(
        "arch={} os={} debug_assertions={}",
        env::consts::ARCH,
        env::consts::OS,
        cfg!(debug_assertions)
    );
    for rows in sizes {
        let rows = rows.parse().unwrap();
        assert!(matches!(rows, 100_000 | 1_000_000));
        baseline(rows).await;
    }
}
