use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use analytics_worker::export_pipeline::{
    SnapshotAssemblyLimits, SnapshotRequest, assemble_authorized_snapshot,
    assemble_authorized_snapshot_with_limits, build_record_batch,
    compact_latest_revisions_multipart, export_next_batch_to_parquet, query_authorized_snapshot,
};
use analytics_worker::{
    AnalyticsError, Completeness, Dataset, DatasetManifest, Limits, MAX_PART_ROWS, SCHEMA_VERSION,
    SnapshotManifest, query,
};
use arrow::array::Decimal128Array;
use arrow::ipc::reader::StreamReader;
use contracts::{EventType, PaymentRail};
use database::{
    AnalyticsExportRepository, DbError, ExportDataset, ExtractBatchConfig, OutboxEnqueuerPort,
    PaymentRepository, SandboxProviderConfig, SqlxLedgerTxPort, ValidatedFileReceiptInput,
    begin_scoped_tx, connect_analytics_export_pool, connect_runtime_pool,
};
use domain::{
    AttemptStatus, Currency, EnvironmentMode, EvidenceId, EvidenceNamespace, JournalEntryInput,
    JournalId, Money, NormalizedEvidence, NormalizedOutcome, PortError, TenantContext, TenantId,
    Uuid as DomainUuid,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Transaction};

struct MockLedger {
    calls: AtomicUsize,
}

impl SqlxLedgerTxPort for MockLedger {
    async fn post_journal_in_tx<'a>(
        &'a self,
        _tx: &'a mut Transaction<'static, Postgres>,
        _entry: JournalEntryInput,
    ) -> Result<JournalId, PortError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(JournalId::from_bytes([9u8; 16]))
    }
}

struct MockOutbox {
    calls: AtomicUsize,
}

impl OutboxEnqueuerPort<Transaction<'static, Postgres>> for MockOutbox {
    async fn enqueue_event<'a>(
        &'a self,
        _tx: &'a mut Transaction<'static, Postgres>,
        _ctx: &'a TenantContext,
        _event_type: EventType,
        _aggregate_id: &'a str,
        _aggregate_version: i64,
        _payload_json: &'a str,
    ) -> Result<(), PortError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

async fn seed_test_tenant(pool: &sqlx::PgPool, slug_prefix: &str) -> TenantContext {
    let mut tx = pool.begin().await.expect("begin seed");
    let id: Uuid = sqlx::query_scalar("SELECT gen_random_uuid()")
        .fetch_one(&mut *tx)
        .await
        .expect("gen uuid");
    sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
        .bind(id.to_string())
        .execute(&mut *tx)
        .await
        .expect("set tenant");
    sqlx::query(
        "INSERT INTO app.tenants (id, slug, name, status, mode)
         VALUES ($1, $2 || '-' || replace($1::text, '-', ''), $3, 'active', 'test')",
    )
    .bind(id)
    .bind(slug_prefix)
    .bind(format!("Test {slug_prefix}"))
    .execute(&mut *tx)
    .await
    .expect("seed tenant");
    tx.commit().await.expect("commit seed");

    TenantContext::new(TenantId::from_bytes(*id.as_bytes()), EnvironmentMode::Test)
}

fn extract_json_str(raw: &str, key: &str) -> String {
    let needle = format!("\"{key}\":\"");
    let start = raw.find(&needle).expect("json key") + needle.len();
    let end = raw[start..].find('"').expect("json end") + start;
    raw[start..end].to_owned()
}

async fn seed_captured_payment_with_refund(
    pool: &sqlx::PgPool,
    repo: &PaymentRepository,
    ctx: &TenantContext,
    tag: &str,
    amount_minor: i64,
    refund_minor: i64,
) -> Uuid {
    repo.upsert_sandbox_provider(
        ctx,
        &SandboxProviderConfig {
            provider_key: "sandbox_bank_a".to_owned(),
            account_ref: "acct_a".to_owned(),
            enabled: true,
            priority: 10,
            health: "HEALTHY".to_owned(),
            fee_minor: 50,
            supports_refunds: true,
        },
    )
    .await
    .expect("upsert provider");

    let ord_res = repo
        .create_order(
            ctx,
            &format!("df-ord-{tag}"),
            &format!("h-ord-{tag}"),
            &format!("ord-{tag}"),
            Money::new(amount_minor, Currency::Inr).expect("money"),
        )
        .await
        .expect("create order");
    let intent_id = extract_json_str(&ord_res.raw_json, "intent_id");
    let intent_uuid = Uuid::parse_str(&intent_id).expect("intent uuid");

    let att_res = repo
        .prepare_attempt(
            ctx,
            &intent_id,
            &format!("df-att-{tag}"),
            &format!("h-att-{tag}"),
            PaymentRail::UpiIntent,
            "sandbox_bank_a",
        )
        .await
        .expect("prepare attempt");
    let att_id = extract_json_str(&att_res.raw_json, "id");
    let att_uuid = Uuid::parse_str(&att_id).expect("att uuid");
    let snap = repo
        .get_attempt_snapshot(ctx, att_uuid)
        .await
        .expect("snapshot");

    repo.transition_attempt_status(ctx, &att_id, AttemptStatus::Dispatched, "dispatch")
        .await
        .expect("dispatch");
    repo.transition_attempt_status(ctx, &att_id, AttemptStatus::Unknown, "unknown")
        .await
        .expect("unknown");

    let mut ev_bytes = *att_uuid.as_bytes();
    ev_bytes[0] ^= 0x11;
    let mut j_bytes = *att_uuid.as_bytes();
    j_bytes[0] ^= 0x22;
    let mut ee_bytes = *att_uuid.as_bytes();
    ee_bytes[0] ^= 0x33;

    let pay_ev = NormalizedEvidence {
        evidence_id: EvidenceId::from_bytes(ev_bytes),
        provider_credit_id: format!("fb-df-pay-{}", snap.operation_id),
        namespace: EvidenceNamespace {
            provider: "sandbox_bank_a".to_owned(),
            account_ref: "acct_a".to_owned(),
            mode: EnvironmentMode::Test,
        },
        outcome: NormalizedOutcome::Succeeded,
        is_final: true,
        amount: Money::new(amount_minor, Currency::Inr).expect("money"),
        raw_sha256: [0x12u8; 32],
        raw_code: Some("00".to_owned()),
        observed_at_rfc3339: "2026-12-17T00:00:00Z".to_owned(),
        provider_timestamp_rfc3339: Some("2026-12-17T00:00:00Z".to_owned()),
    };

    let ledger = MockLedger {
        calls: AtomicUsize::new(0),
    };
    let outbox = MockOutbox {
        calls: AtomicUsize::new(0),
    };
    repo.confirm_verified_payment_tx(
        ctx,
        &intent_id,
        &att_id,
        &pay_ev,
        JournalEntryInput {
            journal_id: JournalId::from_bytes(j_bytes),
            tenant: *ctx,
            source_event: domain::EconomicEventIdentity {
                event_id: domain::EconomicEventId::from_bytes(ee_bytes),
                tenant_id: ctx.tenant_id(),
                mode: ctx.mode(),
                kind: domain::EconomicEventKind::PaymentCaptured,
                template_version: 1,
            },
            lines: Vec::new(),
        },
        "{}",
        &ledger,
        &outbox,
    )
    .await
    .expect("confirm payment");

    if refund_minor > 0 {
        let ref_res = repo
            .create_refund(
                ctx,
                &intent_id,
                &format!("df-ref-{tag}"),
                &format!("h-ref-{tag}"),
                Money::new(refund_minor, Currency::Inr).expect("refund money"),
                "customer_request",
                1,
            )
            .await
            .expect("create refund");
        let ref_id = extract_json_str(&ref_res.raw_json, "id");
        let mut tx = begin_scoped_tx(pool, ctx).await.expect("tx refund");
        sqlx::query(
            "UPDATE app.refunds SET status = 'SUCCEEDED', version = version + 1 WHERE id = $1",
        )
        .bind(Uuid::parse_str(&ref_id).expect("ref uuid"))
        .execute(&mut *tx)
        .await
        .expect("mark refund succeeded");
        tx.commit().await.expect("commit refund");
    }

    intent_uuid
}

fn read_single_decimal_sum(arrow_ipc: &[u8]) -> i128 {
    let reader = StreamReader::try_new(arrow_ipc, None).expect("ipc reader");
    let mut total = 0_i128;
    for batch in reader {
        let batch = batch.expect("batch");
        if batch.num_rows() == 0 {
            continue;
        }
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("decimal128 sum");
        total += col.value(0);
    }
    total
}

struct TempStorageDir(PathBuf);

impl TempStorageDir {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "{prefix}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        fs::create_dir_all(&dir).expect("create temp storage");
        Self(dir)
    }
}

impl Drop for TempStorageDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn pg_to_arrow_parquet_datafusion_end_to_end() {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping pg_to_datafusion integration test");
            return;
        }
    };

    let runtime_pool = connect_runtime_pool(&database_url)
        .await
        .expect("runtime pool");
    let export_pool = match std::env::var("ANALYTICS_EXPORT_DATABASE_URL") {
        Ok(url) => connect_analytics_export_pool(&url)
            .await
            .expect("analytics export pool"),
        Err(_) if std::env::var("CI").is_ok() => {
            panic!("ANALYTICS_EXPORT_DATABASE_URL must be set in CI");
        }
        Err(_) => runtime_pool.clone(),
    };

    let pay_repo = PaymentRepository::new(runtime_pool.clone());
    let export_repo = AnalyticsExportRepository::new(export_pool);
    let storage = TempStorageDir::new("pp-v2-m3a");
    let cfg = ExtractBatchConfig::default();

    let ctx_a = seed_test_tenant(&runtime_pool, "v2-df-a").await;
    let ctx_b = seed_test_tenant(&runtime_pool, "v2-df-b").await;
    let ctx_c = seed_test_tenant(&runtime_pool, "v2-df-c").await;

    let intent_a1 =
        seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_a, "a1", 10_000, 2_000)
            .await;
    seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_a, "a2", 25_000, 5_000).await;
    seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_b, "b1", 99_000, 1_000).await;

    // 1. Incomplete dataset must NEVER be labeled COMPLETE.
    let snap_id = DomainUuid::from_bytes([0x11; 16]);
    let q_id = DomainUuid::from_bytes([0x22; 16]);
    let (partial_snap, _) = assemble_authorized_snapshot(
        &export_repo,
        ctx_a,
        snap_id,
        &[ExportDataset::FactPaymentIntent],
        &storage.0,
    )
    .await
    .expect("partial snapshot");
    assert_eq!(partial_snap.completeness, Completeness::Partial);

    // 2. Export all 4 datasets for tenant A and tenant B through PostgreSQL -> Arrow -> Parquet.
    for ds in [
        ExportDataset::FactPaymentIntent,
        ExportDataset::FactPaymentAttempt,
        ExportDataset::FactMoneyEvent,
        ExportDataset::FactRefund,
    ] {
        assert!(
            export_next_batch_to_parquet(&export_repo, ctx_a, ds, &cfg, &storage.0)
                .await
                .expect("export a")
                .is_some()
        );
        assert!(
            export_next_batch_to_parquet(&export_repo, ctx_b, ds, &cfg, &storage.0)
                .await
                .expect("export b")
                .is_some()
        );
    }

    // Gated dataset requested -> snapshot must still be Partial, never Complete.
    let (gated_snap, _) = assemble_authorized_snapshot(
        &export_repo,
        ctx_a,
        snap_id,
        &[
            ExportDataset::FactPaymentIntent,
            ExportDataset::FactSettlement,
        ],
        &storage.0,
    )
    .await
    .expect("gated snapshot");
    assert_eq!(gated_snap.completeness, Completeness::Partial);

    // All 4 non-gated datasets exported -> Complete!
    let (full_snap, _) = assemble_authorized_snapshot(
        &export_repo,
        ctx_a,
        snap_id,
        &[
            ExportDataset::FactPaymentIntent,
            ExportDataset::FactPaymentAttempt,
            ExportDataset::FactMoneyEvent,
            ExportDataset::FactRefund,
        ],
        &storage.0,
    )
    .await
    .expect("complete snapshot");
    assert_eq!(full_snap.completeness, Completeness::Complete);

    // 3. Query DataFusion for tenant A intents & refunds.
    let res_a = query_authorized_snapshot(
        &export_repo,
        ctx_a,
        SnapshotRequest {
            snapshot_id: snap_id,
            requested: &[ExportDataset::FactPaymentIntent, ExportDataset::FactRefund],
            storage_dir: &storage.0,
        },
        q_id,
        "SELECT SUM(amount_minor) AS total FROM fact_payment_intent",
        Limits::default(),
    )
    .await
    .expect("query a intents");
    assert_eq!(res_a.metadata.completeness, Completeness::Complete);
    assert_eq!(read_single_decimal_sum(&res_a.arrow_ipc), 35_000);

    let res_a_ref = query_authorized_snapshot(
        &export_repo,
        ctx_a,
        SnapshotRequest {
            snapshot_id: snap_id,
            requested: &[ExportDataset::FactRefund],
            storage_dir: &storage.0,
        },
        q_id,
        "SELECT SUM(amount_minor) AS total FROM fact_refund",
        Limits::default(),
    )
    .await
    .expect("query a refunds");
    assert_eq!(read_single_decimal_sum(&res_a_ref.arrow_ipc), 7_000);

    // Cross-tenant isolation: tenant B sees only 99_000.
    let res_b = query_authorized_snapshot(
        &export_repo,
        ctx_b,
        SnapshotRequest {
            snapshot_id: snap_id,
            requested: &[ExportDataset::FactPaymentIntent],
            storage_dir: &storage.0,
        },
        q_id,
        "SELECT SUM(amount_minor) AS total FROM fact_payment_intent",
        Limits::default(),
    )
    .await
    .expect("query b intents");
    assert_eq!(read_single_decimal_sum(&res_b.arrow_ipc), 99_000);

    // 4. Late-committing transaction (backdated updated_at) is exported and queried in DataFusion.
    let late_id =
        seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_a, "late", 15_000, 0)
            .await;
    let mut tx_late = begin_scoped_tx(&runtime_pool, &ctx_a)
        .await
        .expect("tx late");
    sqlx::query(
        "UPDATE app.payment_intents SET updated_at = now() - interval '1 hour' WHERE id = $1",
    )
    .bind(late_id)
    .execute(&mut *tx_late)
    .await
    .expect("backdate");
    tx_late.commit().await.expect("commit backdate");

    export_next_batch_to_parquet(
        &export_repo,
        ctx_a,
        ExportDataset::FactPaymentIntent,
        &cfg,
        &storage.0,
    )
    .await
    .expect("export late")
    .expect("late batch");

    let res_a_late = query_authorized_snapshot(
        &export_repo,
        ctx_a,
        SnapshotRequest {
            snapshot_id: snap_id,
            requested: &[ExportDataset::FactPaymentIntent],
            storage_dir: &storage.0,
        },
        q_id,
        "SELECT SUM(amount_minor) AS total FROM fact_payment_intent",
        Limits::default(),
    )
    .await
    .expect("query after late");
    assert_eq!(read_single_decimal_sum(&res_a_late.arrow_ipc), 50_000);

    // 5. Latest-revision fact semantics: bumping version on intent_a1 does NOT double-count in DataFusion.
    let mut tx_rev = begin_scoped_tx(&runtime_pool, &ctx_a)
        .await
        .expect("tx rev");
    sqlx::query("UPDATE app.payment_intents SET version = version + 1 WHERE id = $1")
        .bind(intent_a1)
        .execute(&mut *tx_rev)
        .await
        .expect("bump version");
    tx_rev.commit().await.expect("commit bump");

    export_next_batch_to_parquet(
        &export_repo,
        ctx_a,
        ExportDataset::FactPaymentIntent,
        &cfg,
        &storage.0,
    )
    .await
    .expect("export rev")
    .expect("rev batch");

    let res_a_rev = query_authorized_snapshot(
        &export_repo,
        ctx_a,
        SnapshotRequest {
            snapshot_id: snap_id,
            requested: &[ExportDataset::FactPaymentIntent],
            storage_dir: &storage.0,
        },
        q_id,
        "SELECT SUM(amount_minor) AS total FROM fact_payment_intent",
        Limits::default(),
    )
    .await
    .expect("query after rev");
    assert_eq!(read_single_decimal_sum(&res_a_rev.arrow_ipc), 50_000);

    // 6. Lease-generation fencing & interrupted export recovery + concurrent exporters on tenant C.
    for (i, amt) in [10_000_i64, 20_000, 30_000, 40_000].into_iter().enumerate() {
        seed_captured_payment_with_refund(
            &runtime_pool,
            &pay_repo,
            &ctx_c,
            &format!("c{i}"),
            amt,
            0,
        )
        .await;
    }

    let staged = export_repo
        .extract_and_stage_batch(&ctx_c, ExportDataset::FactPaymentIntent, &cfg)
        .await
        .expect("stage c")
        .expect("staged c");
    let new_gen = export_repo
        .bump_lease_generation(&ctx_c, staged.batch_id, "new-owner")
        .await
        .expect("bump lease");
    assert_eq!(new_gen, 2);

    // Stale worker with lease_generation = 1 must be fenced out!
    let stale_receipt = ValidatedFileReceiptInput {
        batch_id: staged.batch_id,
        file_uri: "file:///tmp/unused.parquet".to_owned(),
        file_sha256: "a".repeat(64),
        file_size_bytes: 100,
        row_count: staged.row_count,
        currency_sums: staged.currency_sums.clone(),
        canonical_rows_sha256: staged.checksum_sha256.clone(),
    };
    assert!(matches!(
        export_repo
            .record_validated_file_receipt_fenced(&ctx_c, &stale_receipt, 1)
            .await,
        Err(DbError::InvalidState(_))
    ));

    // Recover interrupted staged batch, then run two concurrent exporters to Parquet + DataFusion.
    assert_eq!(
        export_repo
            .recover_interrupted_exports(&ctx_c, ExportDataset::FactPaymentIntent)
            .await
            .expect("recover c"),
        1
    );

    let (e1, e2) = tokio::join!(
        export_next_batch_to_parquet(
            &export_repo,
            ctx_c,
            ExportDataset::FactPaymentIntent,
            &cfg,
            &storage.0,
        ),
        export_next_batch_to_parquet(
            &export_repo,
            ctx_c,
            ExportDataset::FactPaymentIntent,
            &cfg,
            &storage.0,
        ),
    );
    let _ = (e1.expect("c1"), e2.expect("c2"));

    let res_c = query_authorized_snapshot(
        &export_repo,
        ctx_c,
        SnapshotRequest {
            snapshot_id: snap_id,
            requested: &[ExportDataset::FactPaymentIntent],
            storage_dir: &storage.0,
        },
        q_id,
        "SELECT SUM(amount_minor) AS total FROM fact_payment_intent",
        Limits::default(),
    )
    .await
    .expect("query c");
    assert_eq!(read_single_decimal_sum(&res_c.arrow_ipc), 100_000);

    // 7. Corrupt Parquet file detection: corrupting 1 byte on disk fails snapshot assembly.
    let parts = export_repo
        .list_published_parts(&ctx_c, ExportDataset::FactPaymentIntent)
        .await
        .expect("list parts");
    let corrupt_path = parts[0]
        .file_uri
        .strip_prefix("file://")
        .expect("file:// uri");
    let mut bytes = fs::read(corrupt_path).expect("read parquet");
    bytes[0] ^= 0xff;
    fs::write(corrupt_path, bytes).expect("corrupt parquet");

    let corrupt_err = assemble_authorized_snapshot(
        &export_repo,
        ctx_c,
        snap_id,
        &[ExportDataset::FactPaymentIntent],
        &storage.0,
    )
    .await;
    assert_eq!(corrupt_err.unwrap_err(), AnalyticsError::Manifest);

    // 8. Oversized input budget rejection (pre-read file size & row budget).
    let over_err = assemble_authorized_snapshot_with_limits(
        &export_repo,
        ctx_a,
        snap_id,
        &[ExportDataset::FactPaymentIntent],
        &storage.0,
        SnapshotAssemblyLimits {
            max_input_rows: 1,
            max_input_bytes: 16 * 1024 * 1024,
            max_assembly_bytes: 64 * 1024 * 1024,
            max_parts: 256,
        },
    )
    .await;
    assert_eq!(over_err.unwrap_err(), AnalyticsError::InputLimit);

    let preread_err = assemble_authorized_snapshot_with_limits(
        &export_repo,
        ctx_a,
        snap_id,
        &[ExportDataset::FactPaymentIntent],
        &storage.0,
        SnapshotAssemblyLimits {
            max_input_rows: 100_000,
            max_input_bytes: 1,
            max_assembly_bytes: 64 * 1024 * 1024,
            max_parts: 256,
        },
    )
    .await;
    assert_eq!(preread_err.unwrap_err(), AnalyticsError::InputLimit);

    let asm_mem_err = assemble_authorized_snapshot_with_limits(
        &export_repo,
        ctx_a,
        snap_id,
        &[ExportDataset::FactPaymentIntent],
        &storage.0,
        SnapshotAssemblyLimits {
            max_input_rows: 100_000,
            max_input_bytes: 16 * 1024 * 1024,
            max_assembly_bytes: 1,
            max_parts: 256,
        },
    )
    .await;
    assert_eq!(asm_mem_err.unwrap_err(), AnalyticsError::MemoryLimit);

    // 9. Memory limit rejection in DataFusion.
    let mem_err = query_authorized_snapshot(
        &export_repo,
        ctx_a,
        SnapshotRequest {
            snapshot_id: snap_id,
            requested: &[ExportDataset::FactPaymentIntent],
            storage_dir: &storage.0,
        },
        q_id,
        "SELECT SUM(amount_minor) AS total FROM fact_payment_intent",
        Limits {
            memory_bytes: 1024,
            ..Limits::default()
        },
    )
    .await;
    assert_eq!(mem_err.unwrap_err(), AnalyticsError::MemoryLimit);

    // 10. Concurrent snapshot assembly + truthful completeness under in-flight STAGED/PUBLISHED/new-commit.
    let ctx_d = seed_test_tenant(&runtime_pool, "v2-df-d").await;
    seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_d, "d1", 12_000, 0).await;
    let d_staged = export_repo
        .extract_and_stage_batch(&ctx_d, ExportDataset::FactPaymentIntent, &cfg)
        .await
        .expect("stage d")
        .expect("d staged");
    // While STAGED (not yet PUBLISHED), snapshot must be Partial.
    let (d_partial_snap, _) = assemble_authorized_snapshot(
        &export_repo,
        ctx_d,
        snap_id,
        &[ExportDataset::FactPaymentIntent],
        &storage.0,
    )
    .await
    .expect("d partial");
    assert_eq!(d_partial_snap.completeness, Completeness::Partial);

    // Concurrent lease-generation race: bump lease generation while stale worker attempts fenced receipt.
    let race_input = ValidatedFileReceiptInput {
        batch_id: d_staged.batch_id,
        file_uri: "file:///tmp/unused.parquet".to_owned(),
        file_sha256: "b".repeat(64),
        file_size_bytes: 128,
        row_count: d_staged.row_count,
        currency_sums: d_staged.currency_sums.clone(),
        canonical_rows_sha256: d_staged.checksum_sha256.clone(),
    };
    let (bump_res, race_receipt_res) = tokio::join!(
        export_repo.bump_lease_generation(&ctx_d, d_staged.batch_id, "winner"),
        export_repo.record_validated_file_receipt_fenced(&ctx_d, &race_input, 1),
    );
    let bumped_gen = bump_res.expect("bump d");
    assert_eq!(bumped_gen, 2);
    if race_receipt_res.is_ok() {
        // Receipt won the race at gen=1 -> VALIDATED batch is preserved, publish directly at gen=2.
        assert_eq!(
            export_repo
                .recover_interrupted_exports(&ctx_d, ExportDataset::FactPaymentIntent)
                .await
                .expect("recover d"),
            0
        );
        export_repo
            .publish_export_manifest_fenced(&ctx_d, d_staged.batch_id, 2)
            .await
            .expect("publish d at gen 2");
    } else {
        // Bump won the race -> receipt at gen=1 was fenced out; recover & re-export cleanly.
        assert_eq!(
            export_repo
                .recover_interrupted_exports(&ctx_d, ExportDataset::FactPaymentIntent)
                .await
                .expect("recover d"),
            1
        );
        export_next_batch_to_parquet(
            &export_repo,
            ctx_d,
            ExportDataset::FactPaymentIntent,
            &cfg,
            &storage.0,
        )
        .await
        .expect("export d")
        .expect("d published");
        let (d_complete_snap, _) = assemble_authorized_snapshot(
            &export_repo,
            ctx_d,
            snap_id,
            &[ExportDataset::FactPaymentIntent],
            &storage.0,
        )
        .await
        .expect("d complete");
        assert_eq!(d_complete_snap.completeness, Completeness::Complete);
    }

    // Concurrent snapshot assembly while exporting/committing remains consistent.
    let (s1, s2, _) = tokio::join!(
        assemble_authorized_snapshot(
            &export_repo,
            ctx_a,
            snap_id,
            &[ExportDataset::FactPaymentIntent],
            &storage.0,
        ),
        assemble_authorized_snapshot(
            &export_repo,
            ctx_a,
            snap_id,
            &[ExportDataset::FactPaymentIntent],
            &storage.0,
        ),
        seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_a, "conc-snap", 5_000, 0),
    );
    let (snap1, _) = s1.expect("concurrent snap 1");
    let (snap2, _) = s2.expect("concurrent snap 2");
    assert!(!snap1.datasets.is_empty());
    assert!(!snap2.datasets.is_empty());

    // 11. Unsafe storage path (symlink) rejection.
    #[cfg(unix)]
    {
        let a_parts = export_repo
            .list_published_parts(&ctx_a, ExportDataset::FactPaymentIntent)
            .await
            .expect("list a parts");
        let real_path = a_parts[0]
            .file_uri
            .strip_prefix("file://")
            .expect("file uri");
        let real_bytes = fs::read(real_path).expect("read real");
        let outside_file = storage
            .0
            .parent()
            .expect("parent")
            .join("outside_symlink_target.parquet");
        fs::write(&outside_file, &real_bytes).expect("write outside");
        fs::remove_file(real_path).expect("remove real");
        std::os::unix::fs::symlink(&outside_file, real_path).expect("symlink");

        let sym_err = assemble_authorized_snapshot(
            &export_repo,
            ctx_a,
            snap_id,
            &[ExportDataset::FactPaymentIntent],
            &storage.0,
        )
        .await;
        assert_eq!(sym_err.unwrap_err(), AnalyticsError::Scope);
        let _ = fs::remove_file(&outside_file);
    }
}

#[tokio::test]
async fn multipart_parquet_exceeding_65536_rows_and_conflicting_revisions() {
    let scope = TenantContext::new(TenantId::from_bytes([0x44; 16]), EnvironmentMode::Test);
    let tenant_uuid = Uuid::from_bytes([0x44; 16]);
    let total_rows = MAX_PART_ROWS + 4_464; // 70,000 rows (> 65,536)

    let mut rows = Vec::with_capacity(total_rows);
    for i in 0..total_rows {
        let mut id_bytes = [0u8; 16];
        id_bytes[8..16].copy_from_slice(&(i as u64 + 1).to_be_bytes());
        rows.push(database::ExportedFactRow::PaymentIntent {
            intent_id: Uuid::from_bytes(id_bytes),
            order_id: Uuid::from_bytes([0x55; 16]),
            tenant_id: tenant_uuid,
            mode: "test".to_owned(),
            status: "PAID".to_owned(),
            amount_minor: 100,
            currency: "INR".to_owned(),
            refunded_minor: 0,
            reserved_refund_minor: 0,
            version: 1,
            updated_at: "2026-12-19 00:00:00+00".to_owned(),
        });
    }

    let b1 = build_record_batch(scope, ExportDataset::FactPaymentIntent, &rows[..40_000])
        .expect("batch 1");
    let b2 = build_record_batch(scope, ExportDataset::FactPaymentIntent, &rows[40_000..])
        .expect("batch 2");

    let parts = compact_latest_revisions_multipart(scope, Dataset::PaymentIntents, &[b1, b2])
        .expect("multipart encode");
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0].manifest().row_count, MAX_PART_ROWS);
    assert_eq!(parts[1].manifest().row_count, 4_464);

    let mut parts_map = std::collections::BTreeMap::new();
    let mut manifests = Vec::new();
    for p in &parts {
        parts_map.insert(p.manifest().sha256, p.bytes().clone());
        manifests.push(p.manifest().clone());
    }
    let snapshot = SnapshotManifest {
        scope,
        snapshot_id: DomainUuid::from_bytes([0x66; 16]),
        as_of: 1_800_000_000_000_000,
        completeness: Completeness::Complete,
        definition_version: SCHEMA_VERSION,
        datasets: vec![DatasetManifest {
            dataset: Dataset::PaymentIntents,
            schema_version: SCHEMA_VERSION,
            parts: manifests,
        }],
    };
    let res = query(
        scope,
        DomainUuid::from_bytes([0x77; 16]),
        "SELECT SUM(amount_minor) AS total FROM fact_payment_intent",
        &snapshot,
        &parts_map,
        Limits::default(),
    )
    .await
    .expect("query 70k rows");
    assert_eq!(read_single_decimal_sum(&res.arrow_ipc), 7_000_000);

    // Conflicting duplicate revision (same intent_id + version=1, different amount_minor) must fail.
    let mut dup_row = rows[0].clone();
    if let database::ExportedFactRow::PaymentIntent { amount_minor, .. } = &mut dup_row {
        *amount_minor = 999;
    }
    let b_orig =
        build_record_batch(scope, ExportDataset::FactPaymentIntent, &rows[..1]).expect("orig");
    let b_conf =
        build_record_batch(scope, ExportDataset::FactPaymentIntent, &[dup_row]).expect("conf");
    let err = compact_latest_revisions_multipart(scope, Dataset::PaymentIntents, &[b_orig, b_conf]);
    assert_eq!(err.unwrap_err(), AnalyticsError::Data);
}
