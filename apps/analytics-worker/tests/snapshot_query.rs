use std::{collections::BTreeMap, fmt::Write, sync::Arc, time::Duration};

use analytics_worker::{
    AnalyticsError as E, Completeness, Dataset, DatasetManifest, Limits, MAX_PART_BYTES,
    MAX_PART_ROWS, PartManifest, QueryResult, SCHEMA_VERSION, SnapshotManifest, encode_part, query,
    schema, validate_batch, visit_part,
};
use arrow::{
    array::{ArrayRef, Decimal128Array, Int64Array, StringArray, TimestampMicrosecondArray},
    datatypes::{DataType, Field, Schema},
    ipc::reader::StreamReader,
    record_batch::RecordBatch,
};
use bytes::Bytes;
use domain::{EnvironmentMode, MAX_MONEY_MINOR, TenantContext, TenantId, Uuid};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use sha2::{Digest, Sha256};

fn scope(seed: u8, mode: EnvironmentMode) -> TenantContext {
    TenantContext::new(TenantId::from_bytes([seed; 16]), mode)
}

fn sandbox() -> TenantContext {
    scope(1, EnvironmentMode::Test)
}
fn id(seed: u8) -> Uuid {
    Uuid::from_bytes([seed; 16])
}
const AS_OF: i64 = 1_800_000_000_000_000;

fn facts(scope: TenantContext, dataset: Dataset, amounts: &[i128]) -> RecordBatch {
    let rows = amounts.len();
    let strings = |value: &str| -> ArrayRef { Arc::new(StringArray::from(vec![value; rows])) };
    let decimal = |values: &[i128]| -> ArrayRef {
        Arc::new(
            Decimal128Array::from_iter_values(values.iter().copied())
                .with_precision_and_scale(28, 0)
                .unwrap(),
        )
    };
    let timestamp = || -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(vec![AS_OF; rows]).with_timezone("UTC"))
    };
    let mut columns = vec![
        strings(&scope.tenant_id().to_string()),
        strings(scope.mode().as_str()),
        Arc::new(StringArray::from(
            (1..=rows)
                .map(|i| Uuid::from_bytes(u128::try_from(i).unwrap().to_be_bytes()).to_string())
                .collect::<Vec<_>>(),
        )),
    ];
    columns.extend(match dataset {
        Dataset::PaymentIntents => vec![
            strings(&id(44).to_string()),
            strings("PAID"),
            decimal(amounts),
            strings("INR"),
            decimal(&vec![0; rows]),
            decimal(&vec![0; rows]),
            Arc::new(Int64Array::from(vec![1; rows])),
            timestamp(),
        ],
        Dataset::MoneyEvents => vec![
            strings("PAYMENT_CAPTURE_CONFIRMED"),
            strings(&id(44).to_string()),
            strings(&id(45).to_string()),
            strings("bank-a"),
            strings("account-a"),
            decimal(amounts),
            strings("INR"),
            timestamp(),
        ],
        Dataset::PaymentAttempts => vec![
            strings(&id(44).to_string()),
            strings(&id(45).to_string()),
            strings("UPI"),
            strings("bank-a"),
            strings("account-a"),
            strings("SUCCEEDED"),
            Arc::new(Int64Array::from(vec![1; rows])),
            timestamp(),
        ],
        Dataset::Refunds => vec![
            strings(&id(44).to_string()),
            strings(&id(45).to_string()),
            strings(&id(46).to_string()),
            strings("bank-a"),
            strings("account-a"),
            decimal(amounts),
            strings("INR"),
            strings("SUCCEEDED"),
            Arc::new(Int64Array::from(vec![1; rows])),
            timestamp(),
        ],
        _ => panic!("unsupported test fixture"),
    });
    RecordBatch::try_new(schema(dataset), columns).unwrap()
}

fn snapshot(
    scope: TenantContext,
    dataset: Dataset,
    amounts: &[i128],
) -> (SnapshotManifest, BTreeMap<[u8; 32], Bytes>) {
    let encoded = encode_part(scope, dataset, &[facts(scope, dataset, amounts)]).unwrap();
    let manifest = SnapshotManifest {
        scope,
        snapshot_id: id(99),
        as_of: AS_OF,
        completeness: Completeness::Partial,
        definition_version: 3,
        datasets: vec![DatasetManifest {
            dataset,
            schema_version: SCHEMA_VERSION,
            parts: vec![encoded.manifest().clone()],
        }],
    };
    (
        manifest,
        BTreeMap::from([(encoded.manifest().sha256, encoded.bytes().clone())]),
    )
}

fn batches(result: &QueryResult) -> Vec<RecordBatch> {
    StreamReader::try_new(result.arrow_ipc.as_ref(), None)
        .unwrap()
        .map(|batch| batch.unwrap())
        .collect()
}

#[test]
fn schemas_are_versioned_and_money_rejects_invalid_forms() {
    for dataset in [
        Dataset::PaymentIntents,
        Dataset::PaymentAttempts,
        Dataset::MoneyEvents,
        Dataset::Refunds,
        Dataset::Settlements,
        Dataset::ReconCases,
        Dataset::ProviderPolicies,
        Dataset::Merchants,
        Dataset::ExportBatches,
    ] {
        let schema = schema(dataset);
        assert_eq!(schema.metadata()["analytics.dataset"], dataset.name());
        assert_eq!(schema.metadata()["analytics.schema_version"], "1");
        assert_eq!(schema.fields()[0].name(), "tenant_id");
        assert_eq!(schema.fields()[1].name(), "mode");
        let empty = RecordBatch::new_empty(schema);
        let encoded = encode_part(sandbox(), dataset, &[empty]).unwrap();
        assert_eq!(encoded.manifest().row_count, 0);
    }
    let dataset = Dataset::PaymentIntents;
    for invalid in [-1, i128::from(MAX_MONEY_MINOR) + 1] {
        assert_eq!(
            validate_batch(sandbox(), dataset, &facts(sandbox(), dataset, &[invalid])),
            Err(E::Data)
        );
    }
    let correct = facts(sandbox(), dataset, &[1]);
    let mut fields = correct.schema().fields().to_vec();
    fields[5] = Arc::new(Field::new("amount_minor", DataType::Float64, false));
    let mut columns = correct.columns().to_vec();
    columns[5] = Arc::new(arrow::array::Float64Array::from(vec![1.0]));
    let wrong = RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            correct.schema().metadata().clone(),
        )),
        columns,
    )
    .unwrap();
    assert_eq!(validate_batch(sandbox(), dataset, &wrong), Err(E::Schema));
}

#[tokio::test]
async fn parquet_and_query_preserve_minor_units_above_f64_exact_range() {
    let dataset = Dataset::MoneyEvents;
    let maximum = i128::from(MAX_MONEY_MINOR);
    let amounts = vec![maximum; 2049];
    let (manifest, parts) = snapshot(sandbox(), dataset, &amounts);
    let expected = maximum * 2049;
    let part = &manifest.datasets[0].parts[0];
    assert_eq!(part.row_count, 2049);
    assert_eq!(part.totals["amount_minor"], expected);
    let result = query(
        sandbox(),
        id(10),
        "SELECT SUM(amount_minor) AS total FROM fact_money_event",
        &manifest,
        &parts,
        Limits::default(),
    )
    .await
    .unwrap();
    assert_eq!(result.metadata.query_id, id(10));
    assert_eq!(result.metadata.snapshot_id, id(99));
    assert_eq!(result.metadata.as_of, AS_OF);
    assert_eq!(result.metadata.completeness, Completeness::Partial);
    assert_eq!(result.metadata.definition_version, 3);
    assert_eq!(result.row_count, 1);
    let decoded = batches(&result);
    let money = decoded[0]
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert_eq!(money.value(0), expected);
    let signed = facts(sandbox(), dataset, &[maximum, -maximum, -25]);
    assert_eq!(
        validate_batch(sandbox(), dataset, &signed).unwrap()["amount_minor"],
        -25
    );
}

#[tokio::test]
async fn queries_require_the_authorized_tenant_mode_and_validated_rows() {
    let dataset = Dataset::PaymentIntents;
    let t1 = sandbox();
    let t2 = scope(2, EnvironmentMode::Test);
    let live = scope(1, EnvironmentMode::Live);
    let (one, bytes_one) = snapshot(t1, dataset, &[7]);
    let (two, bytes_two) = snapshot(t2, dataset, &[8, 8]);
    let (synthetic_live, live_bytes) = snapshot(live, dataset, &[1]);
    let sql = "SELECT COUNT(*) FROM fact_payment_intent";
    let (a, b) = tokio::join!(
        query(t1, id(10), sql, &one, &bytes_one, Limits::default()),
        query(t2, id(11), sql, &two, &bytes_two, Limits::default()),
    );
    for (result, expected) in [(a, 1), (b, 2)] {
        let batch = batches(&result.unwrap());
        assert_eq!(
            batch[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            expected
        );
    }
    assert!(matches!(
        query(t2, id(10), sql, &one, &bytes_one, Limits::default()).await,
        Err(E::Scope)
    ));
    assert!(matches!(
        query(
            t1,
            id(10),
            sql,
            &synthetic_live,
            &live_bytes,
            Limits::default()
        )
        .await,
        Err(E::Scope)
    ));
    let wrong_manifest = SnapshotManifest { scope: t1, ..two };
    assert!(matches!(
        query(
            t1,
            id(10),
            sql,
            &wrong_manifest,
            &bytes_two,
            Limits::default()
        )
        .await,
        Err(E::Scope)
    ));
}

#[tokio::test]
async fn snapshot_checks_schema_digest_row_count_and_totals() {
    let (baseline, parts) = snapshot(sandbox(), Dataset::PaymentIntents, &[5]);
    let sql = "SELECT * FROM fact_payment_intent";
    for change in [
        |m: &mut SnapshotManifest| m.datasets[0].schema_version += 1,
        |m: &mut SnapshotManifest| m.datasets[0].parts[0].row_count += 1,
        |m: &mut SnapshotManifest| m.datasets[0].parts[0].file_size_bytes -= 1,
        |m: &mut SnapshotManifest| {
            m.datasets[0].parts[0]
                .totals
                .insert("amount_minor".into(), 6);
        },
        |m: &mut SnapshotManifest| {
            let parts = &mut m.datasets[0].parts;
            parts.push(parts[0].clone());
        },
    ] {
        let mut manifest = baseline.clone();
        change(&mut manifest);
        assert!(matches!(
            query(sandbox(), id(10), sql, &manifest, &parts, Limits::default()).await,
            Err(E::Manifest)
        ));
    }
    let mut corrupted = parts.clone();
    *corrupted.values_mut().next().unwrap() = Bytes::from_static(b"invalid parquet");
    assert!(matches!(
        query(
            sandbox(),
            id(10),
            sql,
            &baseline,
            &corrupted,
            Limits::default()
        )
        .await,
        Err(E::Manifest)
    ));
}

#[tokio::test]
async fn sql_rejects_writes_external_sources_and_non_exact_expressions() {
    let (manifest, parts) = snapshot(sandbox(), Dataset::PaymentIntents, &[1]);
    for sql in [
        "CREATE TABLE x AS SELECT * FROM fact_payment_intent",
        "CREATE EXTERNAL TABLE x STORED AS PARQUET LOCATION 'file:///tmp/fixture.parquet'",
        "INSERT INTO fact_payment_intent SELECT * FROM fact_payment_intent",
        "UPDATE fact_payment_intent SET amount_minor = 1",
        "DELETE FROM fact_payment_intent",
        "DROP TABLE fact_payment_intent",
        "COPY fact_payment_intent TO '/tmp/analytics-fixture'",
        "SET datafusion.execution.target_partitions = 8",
        "SELECT * INTO another_table FROM fact_payment_intent",
        "SELECT * FROM missing_fact",
        "SELECT * FROM information_schema.tables",
        "SELECT * FROM other.public.fact_payment_intent",
        "SELECT * FROM fact_payment_intent a JOIN fact_refund b ON a.intent_id = b.intent_id",
        "SELECT * FROM '/tmp/fixture.parquet'",
        "SELECT * FROM \"https://example.test/snapshot.parquet\"",
        "SELECT * FROM read_parquet('/tmp/fixture.parquet')",
        "SELECT * FROM generate_series(1, 10000000)",
        "SELECT * FROM fact_payment_intent a CROSS JOIN fact_payment_intent b",
        "SELECT * FROM fact_payment_intent a JOIN fact_payment_intent b ON a.amount_minor < b.amount_minor",
        "SELECT CAST(amount_minor AS DOUBLE) FROM fact_payment_intent",
        "SELECT amount_minor / 3 FROM fact_payment_intent",
        "SELECT AVG(amount_minor) FROM fact_payment_intent",
        "SELECT SUM(version) FROM fact_payment_intent",
        "SELECT SUM(amount_minor + 99999999999999999999999999999999999999.0) FROM fact_payment_intent",
        "SELECT COUNT(*) FROM fact_payment_intent GROUP BY CUBE(intent_id, status)",
        "SELECT COUNT(*) FROM fact_payment_intent GROUP BY ROLLUP(intent_id, status)",
        "SELECT COUNT(*) FROM fact_payment_intent GROUP BY GROUPING SETS ((status), ())",
        "SELECT COUNT(*) FROM fact_payment_intent GROUP BY status WITH CUBE",
        "SELECT * FROM fact_payment_intent WHERE intent_id = (SELECT intent_id FROM fact_payment_intent LIMIT 1)",
        "SELECT * FROM fact_payment_intent TABLESAMPLE (1 PERCENT)",
        "SELECT * FROM fact_payment_intent; SELECT * FROM fact_payment_intent",
        "WITH x AS (DELETE FROM fact_payment_intent RETURNING *) SELECT * FROM x",
    ] {
        assert!(
            matches!(
                query(sandbox(), id(10), sql, &manifest, &parts, Limits::default()).await,
                Err(E::QueryRejected)
            ),
            "{sql}"
        );
    }
    let too_deep = format!(
        "SELECT {}amount_minor{} FROM fact_payment_intent",
        "(".repeat(20),
        ")".repeat(20)
    );
    assert!(matches!(
        query(
            sandbox(),
            id(10),
            &too_deep,
            &manifest,
            &parts,
            Limits::default()
        )
        .await,
        Err(E::QueryRejected)
    ));
    let ordered = query(sandbox(), id(10),
        "SELECT a.intent_id, SUM(a.amount_minor) AS total FROM fact_payment_intent a JOIN fact_payment_intent b ON a.intent_id = b.intent_id WHERE a.amount_minor >= 1 GROUP BY a.intent_id ORDER BY total DESC LIMIT 1",
        &manifest, &parts, Limits::default()).await.unwrap();
    assert_eq!(ordered.row_count, 1);
}

#[tokio::test]
async fn limits_fail_without_returning_partial_ipc() {
    let (manifest, parts) = snapshot(sandbox(), Dataset::PaymentIntents, &[1, 2, 3]);
    let sql = "SELECT amount_minor FROM fact_payment_intent";
    for (limits, reason) in [
        (
            Limits {
                result_rows: 2,
                ..Limits::default()
            },
            E::RowLimit,
        ),
        (
            Limits {
                result_bytes: 1,
                ..Limits::default()
            },
            E::ByteLimit,
        ),
        (
            Limits {
                input_bytes: 1,
                ..Limits::default()
            },
            E::InputLimit,
        ),
        (
            Limits {
                input_rows: 2,
                ..Limits::default()
            },
            E::InputLimit,
        ),
        (
            Limits {
                memory_bytes: 1,
                ..Limits::default()
            },
            E::MemoryLimit,
        ),
        (
            Limits {
                timeout: Duration::ZERO,
                ..Limits::default()
            },
            E::Timeout,
        ),
        (
            Limits {
                timeout: Duration::from_nanos(1),
                ..Limits::default()
            },
            E::Timeout,
        ),
    ] {
        let result = query(sandbox(), id(10), sql, &manifest, &parts, limits).await;
        assert_eq!(result.unwrap_err(), reason);
    }
    let limited = query(
        sandbox(),
        id(10),
        "SELECT amount_minor FROM fact_payment_intent LIMIT 1",
        &manifest,
        &parts,
        Limits {
            result_rows: 1,
            ..Limits::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(limited.row_count, 1);
    let exact = query(
        sandbox(),
        id(10),
        "SELECT amount_minor FROM fact_payment_intent LIMIT 1",
        &manifest,
        &parts,
        Limits {
            result_bytes: limited.arrow_ipc.len(),
            ..Limits::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(exact.arrow_ipc.len(), limited.arrow_ipc.len());
}

#[tokio::test]
async fn individually_valid_incremental_parts_cannot_duplicate_a_snapshot_fact() {
    let dataset = Dataset::PaymentIntents;
    let (mut manifest, mut files) = snapshot(sandbox(), dataset, &[20]);
    let original = facts(sandbox(), dataset, &[30]);
    let mut revised = original.columns().to_vec();
    revised[original.schema().index_of("version").unwrap()] = Arc::new(Int64Array::from(vec![2]));
    let revised = RecordBatch::try_new(original.schema(), revised).unwrap();
    let later = encode_part(sandbox(), dataset, &[revised]).unwrap();
    assert_ne!(
        manifest.datasets[0].parts[0].sha256,
        later.manifest().sha256
    );
    files.insert(later.manifest().sha256, later.bytes().clone());
    manifest.datasets[0].parts.push(later.manifest().clone());
    assert!(matches!(
        query(
            sandbox(),
            id(10),
            "SELECT SUM(amount_minor) FROM fact_payment_intent",
            &manifest,
            &files,
            Limits::default()
        )
        .await,
        Err(E::Manifest)
    ));
    let original = facts(sandbox(), dataset, &[20]);
    let replayed = encode_part(sandbox(), dataset, &[original.clone(), original]).unwrap();
    manifest.datasets[0].parts = vec![replayed.manifest().clone()];
    files = BTreeMap::from([(replayed.manifest().sha256, replayed.bytes().clone())]);
    assert_eq!(
        query(
            sandbox(),
            id(10),
            "SELECT COUNT(*) FROM fact_payment_intent",
            &manifest,
            &files,
            Limits::default()
        )
        .await
        .unwrap_err(),
        E::Manifest
    );
}

#[test]
fn export_intents_reject_overcommitted_refunded_and_reserved_minor_units() {
    let original = facts(sandbox(), Dataset::PaymentIntents, &[10]);
    let mut columns = original.columns().to_vec();
    columns[7] = Arc::new(
        Decimal128Array::from(vec![8])
            .with_precision_and_scale(28, 0)
            .unwrap(),
    );
    columns[8] = Arc::new(
        Decimal128Array::from(vec![3])
            .with_precision_and_scale(28, 0)
            .unwrap(),
    );
    let invalid = RecordBatch::try_new(original.schema(), columns).unwrap();
    assert_eq!(
        validate_batch(sandbox(), Dataset::PaymentIntents, &invalid),
        Err(E::Data)
    );
}

#[test]
fn all_export_receipts_round_trip_against_the_query_schemas() {
    for (dataset, columns) in [
        (
            Dataset::PaymentIntents,
            "tenant_id mode intent_id order_id status amount_minor currency refunded_minor reserved_refund_minor version updated_at",
        ),
        (
            Dataset::PaymentAttempts,
            "tenant_id mode attempt_id intent_id operation_id rail provider_key account_ref status version updated_at",
        ),
        (
            Dataset::MoneyEvents,
            "tenant_id mode event_id kind intent_id operation_id provider_key account_ref amount_minor currency claimed_at",
        ),
        (
            Dataset::Refunds,
            "tenant_id mode refund_id intent_id attempt_id operation_id provider_key account_ref amount_minor currency status version updated_at",
        ),
    ] {
        let actual = schema(dataset);
        assert!(
            actual
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .eq(columns.split_whitespace())
        );
    }
    for (dataset, amount, sums) in [
        (
            Dataset::PaymentIntents,
            11,
            BTreeMap::from([("INR".to_owned(), 11)]),
        ),
        (Dataset::PaymentAttempts, 0, BTreeMap::new()),
        (
            Dataset::MoneyEvents,
            -19,
            BTreeMap::from([("INR".to_owned(), -19)]),
        ),
        (Dataset::Refunds, 7, BTreeMap::from([("INR".to_owned(), 7)])),
    ] {
        let original = facts(sandbox(), dataset, &[amount]);
        let part = encode_part(sandbox(), dataset, std::slice::from_ref(&original)).unwrap();
        let mut sha = String::new();
        for byte in Sha256::digest(part.bytes()).iter() {
            write!(sha, "{byte:02x}").unwrap();
        }
        let size = i64::try_from(part.bytes().len()).unwrap();
        let receipt = PartManifest::from_export_receipt(dataset, &sha, size, 1, &sums).unwrap();
        assert_eq!(&receipt, part.manifest());
        visit_part(
            sandbox(),
            dataset,
            &receipt,
            part.bytes().clone(),
            |batch| {
                assert_eq!(batch, original);
                Ok(())
            },
        )
        .unwrap();
        let wrong = BTreeMap::from([("USD".to_owned(), amount)]);
        assert_eq!(
            PartManifest::from_export_receipt(dataset, &sha, size, 1, &wrong),
            Err(E::Manifest)
        );
        assert_eq!(
            PartManifest::from_export_receipt(dataset, &"g".repeat(64), size, 1, &sums),
            Err(E::Manifest)
        );
        assert_eq!(
            PartManifest::from_export_receipt(dataset, &sha, size, -1, &sums),
            Err(E::Manifest)
        );
        assert_eq!(
            PartManifest::from_export_receipt(
                dataset,
                &sha,
                size,
                i64::try_from(MAX_PART_ROWS + 1).unwrap(),
                &sums
            ),
            Err(E::InputLimit)
        );
        assert_eq!(
            PartManifest::from_export_receipt(
                dataset,
                &sha,
                i64::try_from(MAX_PART_BYTES + 1).unwrap(),
                1,
                &sums
            ),
            Err(E::InputLimit)
        );
    }
}

#[test]
fn parquet_round_trip_checks_batches_with_different_boundaries_and_empty_parts() {
    let dataset = Dataset::Refunds;
    let original = facts(sandbox(), dataset, &vec![3; 2_100]);
    let part = encode_part(
        sandbox(),
        dataset,
        &[
            original.slice(0, 23),
            original.slice(23, 0),
            original.slice(23, 2_077),
        ],
    )
    .unwrap();
    let mut sizes = Vec::new();
    visit_part(
        sandbox(),
        dataset,
        part.manifest(),
        part.bytes().clone(),
        |batch| {
            sizes.push(batch.num_rows());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(sizes, [1024, 1024, 52]);
    assert_eq!(part.manifest().totals["amount_minor"], 6_300);
    let empty = encode_part(sandbox(), dataset, &[]).unwrap();
    assert_eq!(empty.manifest().row_count, 0);
    assert_eq!(empty.manifest().totals["amount_minor"], 0);
    visit_part(
        sandbox(),
        dataset,
        empty.manifest(),
        empty.bytes().clone(),
        |_| panic!("empty part returned rows"),
    )
    .unwrap();
}

#[tokio::test]
async fn a_matching_digest_does_not_make_malformed_or_oversized_parquet_valid() {
    let dataset = Dataset::PaymentIntents;
    let (baseline, parts) = snapshot(sandbox(), dataset, &[10, 20]);
    let encoded = &parts[&baseline.datasets[0].parts[0].sha256];
    let mut bad_magic = encoded.to_vec();
    bad_magic[0] = 0;
    let mut impossible_footer = encoded.to_vec();
    let footer = impossible_footer.len() - 8;
    impossible_footer[footer..footer + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut bad_footer = encoded.to_vec();
    let footer_len = u32::from_le_bytes(bad_footer[footer..footer + 4].try_into().unwrap());
    bad_footer[footer - usize::try_from(footer_len).unwrap()..footer].fill(0);
    let original = facts(sandbox(), dataset, &[10, 20]);
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(true)
        .build();
    let mut dictionary =
        ArrowWriter::try_new(Vec::new(), original.schema(), Some(properties)).unwrap();
    dictionary.write(&original).unwrap();
    let oversized = vec![0; MAX_PART_BYTES + 1];
    for (data, reason) in [
        (bad_magic, E::Parquet),
        (impossible_footer, E::Parquet),
        (bad_footer, E::Parquet),
        (dictionary.into_inner().unwrap(), E::Parquet),
        (oversized, E::InputLimit),
    ] {
        let mut manifest = baseline.clone();
        let part = &mut manifest.datasets[0].parts[0];
        part.sha256 = Sha256::digest(&data).into();
        part.file_size_bytes = data.len();
        let files = BTreeMap::from([(part.sha256, Bytes::from(data))]);
        assert_eq!(
            query(
                sandbox(),
                id(10),
                "SELECT * FROM fact_payment_intent",
                &manifest,
                &files,
                Limits::default()
            )
            .await
            .unwrap_err(),
            reason
        );
    }
}

#[tokio::test]
async fn snapshot_metadata_and_watermark_bind_all_datasets_to_the_query() {
    let (mut manifest, _) = snapshot(sandbox(), Dataset::PaymentIntents, &[11]);
    let intent = facts(sandbox(), Dataset::PaymentIntents, &[11]);
    let mut columns = intent.columns().to_vec();
    columns[intent.schema().index_of("updated_at").unwrap()] =
        Arc::new(TimestampMicrosecondArray::from(vec![AS_OF - 1]).with_timezone("UTC"));
    let intent = RecordBatch::try_new(intent.schema(), columns).unwrap();
    let part = encode_part(sandbox(), Dataset::PaymentIntents, &[intent]).unwrap();
    manifest.datasets[0].parts = vec![part.manifest().clone()];
    let mut parts = BTreeMap::from([(part.manifest().sha256, part.bytes().clone())]);
    let (mut events, event_parts) = snapshot(sandbox(), Dataset::MoneyEvents, &[-5]);
    manifest.datasets.append(&mut events.datasets);
    parts.extend(event_parts);
    manifest.completeness = Completeness::Complete;
    let sql = "SELECT SUM(amount_minor) FROM fact_payment_intent";
    let result = query(sandbox(), id(10), sql, &manifest, &parts, Limits::default())
        .await
        .unwrap();
    assert_eq!(
        result.metadata,
        analytics_worker::QueryMetadata {
            query_id: id(10),
            snapshot_id: manifest.snapshot_id,
            as_of: AS_OF,
            completeness: Completeness::Complete,
            definition_version: manifest.definition_version,
        }
    );
    manifest.as_of -= 1;
    assert_eq!(
        query(sandbox(), id(10), sql, &manifest, &parts, Limits::default())
            .await
            .unwrap_err(),
        E::Manifest
    );
    manifest.as_of = AS_OF;
    let mut missing = parts.clone();
    missing.remove(&manifest.datasets[1].parts[0].sha256);
    assert_eq!(
        query(
            sandbox(),
            id(10),
            sql,
            &manifest,
            &missing,
            Limits::default()
        )
        .await
        .unwrap_err(),
        E::Manifest
    );
    manifest.datasets.pop();
    assert_eq!(
        query(sandbox(), id(10), sql, &manifest, &parts, Limits::default())
            .await
            .unwrap_err(),
        E::Manifest
    );
}

#[tokio::test]
async fn output_limits_abort_an_equijoin_that_multiplies_rows() {
    let (manifest, parts) = snapshot(sandbox(), Dataset::PaymentIntents, &vec![1; 256]);
    let sql = "SELECT a.intent_id, b.intent_id AS paired FROM fact_payment_intent a
        JOIN fact_payment_intent b ON a.amount_minor = b.amount_minor";
    let result = query(
        sandbox(),
        id(10),
        sql,
        &manifest,
        &parts,
        Limits {
            result_rows: 2_049,
            ..Limits::default()
        },
    )
    .await;
    assert_eq!(result.unwrap_err(), E::RowLimit);
    let sorted = format!("{sql} ORDER BY b.intent_id, a.intent_id");
    let result = query(
        sandbox(),
        id(10),
        &sorted,
        &manifest,
        &parts,
        Limits {
            memory_bytes: 1024 * 1024,
            ..Limits::default()
        },
    )
    .await;
    assert_eq!(result.unwrap_err(), E::MemoryLimit);
}

#[tokio::test]
async fn aggregates_reject_a_join_with_an_unrepresentable_cardinality_bound() {
    let (manifest, parts) = snapshot(sandbox(), Dataset::PaymentIntents, &vec![1; 2_100]);
    let mut sql = "SELECT COUNT(*), SUM(a.amount_minor) FROM fact_payment_intent a".to_owned();
    for alias in ['b', 'c', 'd', 'e', 'f'] {
        write!(
            sql,
            " JOIN fact_payment_intent {alias} ON a.amount_minor = {alias}.amount_minor"
        )
        .unwrap();
    }
    assert_eq!(
        query(
            sandbox(),
            id(10),
            &sql,
            &manifest,
            &parts,
            Limits::default()
        )
        .await
        .unwrap_err(),
        E::QueryRejected
    );
}
