use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use contracts::{EventType, PaymentRail};
use database::{
    AnalyticsExportRepository, DbError, ExportDataset, ExportedFactBatch, ExtractBatchConfig,
    OutboxEnqueuerPort, PaymentRepository, SandboxProviderConfig, SqlxLedgerTxPort,
    ValidatedFileReceiptInput, begin_scoped_tx, connect_analytics_export_pool,
    connect_runtime_pool,
};
use domain::{
    AttemptStatus, Currency, EnvironmentMode, EvidenceId, EvidenceNamespace, JournalEntryInput,
    JournalId, Money, NormalizedEvidence, NormalizedOutcome, PortError, TenantContext, TenantId,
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
            &format!("exp-ord-{tag}"),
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
            &format!("exp-att-{tag}"),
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
        provider_credit_id: format!("fb-exp-pay-{}", snap.operation_id),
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
                &format!("exp-ref-{tag}"),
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

fn receipt_for_batch(batch: &ExportedFactBatch, tag: &str) -> ValidatedFileReceiptInput {
    ValidatedFileReceiptInput {
        batch_id: batch.batch_id,
        file_uri: format!("parquet://sandbox/{}/{}.parquet", tag, batch.batch_id),
        file_sha256: "a".repeat(64),
        file_size_bytes: 1024 + batch.row_count * 128,
        row_count: batch.row_count,
        currency_sums: batch.currency_sums.clone(),
        canonical_rows_sha256: batch.checksum_sha256.clone(),
    }
}

#[tokio::test]
async fn v2_analytical_export_completeness_concurrency_receipts_and_recovery() {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping analytics_export_pg integration test");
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
    let export_repo = AnalyticsExportRepository::new(export_pool.clone());
    let cfg = ExtractBatchConfig::default();

    let ctx_a = seed_test_tenant(&runtime_pool, "v2-m2-a").await;
    let ctx_b = seed_test_tenant(&runtime_pool, "v2-m2-b").await;
    let ctx_c = seed_test_tenant(&runtime_pool, "v2-m2-c").await;

    // 1. Gated datasets remain explicitly rejected.
    assert!(matches!(
        export_repo
            .extract_and_stage_batch(&ctx_a, ExportDataset::FactSettlement, &cfg)
            .await,
        Err(DbError::InvalidState(_))
    ));
    assert!(matches!(
        export_repo
            .extract_and_stage_batch(&ctx_a, ExportDataset::FactReconCase, &cfg)
            .await,
        Err(DbError::InvalidState(_))
    ));

    // 2. Least-privilege check on app_readonly: SELECT only, zero writes on OLTP tables.
    for oltp_table in [
        "app.orders",
        "app.payment_intents",
        "app.payment_attempts",
        "app.evidence_claims",
        "app.refunds",
        "app.refund_evidence_claims",
        "app.payment_transitions",
    ] {
        let can_select: bool =
            sqlx::query_scalar("SELECT has_table_privilege('app_readonly', $1, 'SELECT')")
                .bind(oltp_table)
                .fetch_one(&export_pool)
                .await
                .expect("select priv");
        let can_write: bool = sqlx::query_scalar(
            "SELECT has_table_privilege('app_readonly', $1, 'INSERT, UPDATE, DELETE')",
        )
        .bind(oltp_table)
        .fetch_one(&export_pool)
        .await
        .expect("write priv");
        assert!(can_select, "app_readonly must have SELECT on {oltp_table}");
        assert!(
            !can_write,
            "app_readonly must have ZERO write privileges on {oltp_table}"
        );
    }

    // 3. Seed committed facts for tenant A and tenant B.
    let intent_a1 =
        seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_a, "m2-a1", 10_000, 2_000)
            .await;
    seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_a, "m2-a2", 25_000, 5_000)
        .await;
    seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_b, "m2-b1", 99_000, 1_000)
        .await;

    // 4. Publication requires durable validated file receipt first, and rejects tampered receipts.
    let batch_a1 = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactPaymentIntent, &cfg)
        .await
        .expect("extract a1")
        .expect("batch a1");
    assert_eq!(batch_a1.row_count, 2);
    assert_eq!(batch_a1.currency_sums.get("INR").copied(), Some(35_000));

    assert!(matches!(
        export_repo
            .publish_export_manifest_fenced(&ctx_a, batch_a1.batch_id, batch_a1.lease_generation)
            .await,
        Err(DbError::InvalidState(_))
    ));

    let mut bad_receipt = receipt_for_batch(&batch_a1, "a1");
    bad_receipt.currency_sums = BTreeMap::from([("INR".to_owned(), 99_999)]);
    assert!(matches!(
        export_repo
            .record_validated_file_receipt_fenced(&ctx_a, &bad_receipt, batch_a1.lease_generation)
            .await,
        Err(DbError::InvalidState(_))
    ));

    // Stale worker passing wrong lease_generation cannot record receipt.
    assert!(matches!(
        export_repo
            .record_validated_file_receipt_fenced(
                &ctx_a,
                &receipt_for_batch(&batch_a1, "a1"),
                batch_a1.lease_generation + 99,
            )
            .await,
        Err(DbError::InvalidState(_))
    ));

    let valid_receipt = export_repo
        .record_validated_file_receipt_fenced(
            &ctx_a,
            &receipt_for_batch(&batch_a1, "a1"),
            batch_a1.lease_generation,
        )
        .await
        .expect("record valid receipt");
    assert_eq!(valid_receipt.row_count, 2);

    // Stale worker passing wrong lease_generation cannot publish manifest.
    assert!(matches!(
        export_repo
            .publish_export_manifest_fenced(
                &ctx_a,
                batch_a1.batch_id,
                batch_a1.lease_generation + 99
            )
            .await,
        Err(DbError::InvalidState(_))
    ));

    // Idempotent publication returns same manifest without double-counting checkpoint.
    let pub1 = export_repo
        .publish_export_manifest_fenced(&ctx_a, batch_a1.batch_id, batch_a1.lease_generation)
        .await
        .expect("publish 1");
    let pub2 = export_repo
        .publish_export_manifest_fenced(&ctx_a, batch_a1.batch_id, batch_a1.lease_generation)
        .await
        .expect("publish 2 idempotent");
    assert_eq!(pub1.manifest.manifest_id, pub2.manifest.manifest_id);

    // Checkpoint monotonicity check: backwards sequence must fail.
    let mut tx_cp = begin_scoped_tx(&export_pool, &ctx_a).await.expect("tx cp");
    let cp_back = sqlx::query(
        "UPDATE app.export_checkpoints SET last_published_seq = 0
         WHERE tenant_id = $1 AND mode = $2::app.environment_mode AND dataset = 'fact_payment_intent'",
    )
    .bind(Uuid::from_bytes(*ctx_a.tenant_id().as_bytes()))
    .bind(ctx_a.mode().as_str())
    .execute(&mut *tx_cp)
    .await;
    assert!(cp_back.is_err(), "checkpoint cannot move backwards");
    tx_cp.rollback().await.expect("rollback cp");

    // 5. Late-committing transaction with backdated updated_at (1 hour BEFORE batch 1) MUST still be discovered!
    let late_intent =
        seed_captured_payment_with_refund(&runtime_pool, &pay_repo, &ctx_a, "m2-late", 15_000, 0)
            .await;
    let mut tx_backdate = begin_scoped_tx(&runtime_pool, &ctx_a)
        .await
        .expect("tx backdate");
    sqlx::query(
        "UPDATE app.payment_intents SET updated_at = now() - interval '1 hour' WHERE id = $1",
    )
    .bind(late_intent)
    .execute(&mut *tx_backdate)
    .await
    .expect("backdate updated_at");
    tx_backdate.commit().await.expect("commit backdate");

    let late_batch = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactPaymentIntent, &cfg)
        .await
        .expect("extract late")
        .expect("late-committing row must not be skipped");
    assert_eq!(late_batch.row_count, 1);
    assert_eq!(late_batch.currency_sums.get("INR").copied(), Some(15_000));
    export_repo
        .record_validated_file_receipt_fenced(
            &ctx_a,
            &receipt_for_batch(&late_batch, "late"),
            late_batch.lease_generation,
        )
        .await
        .expect("receipt late");
    export_repo
        .publish_export_manifest_fenced(&ctx_a, late_batch.batch_id, late_batch.lease_generation)
        .await
        .expect("publish late");

    // 6. Revision-aware export: bumping intent_a1 version exports the new revision,
    //    and stale revision claims cannot overwrite a newer published revision.
    let mut tx_rev = begin_scoped_tx(&runtime_pool, &ctx_a)
        .await
        .expect("tx rev");
    sqlx::query("UPDATE app.payment_intents SET version = version + 1 WHERE id = $1")
        .bind(intent_a1)
        .execute(&mut *tx_rev)
        .await
        .expect("bump version");
    tx_rev.commit().await.expect("commit bump");

    let rev_batch = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactPaymentIntent, &cfg)
        .await
        .expect("extract new revision")
        .expect("new revision batch");
    assert_eq!(rev_batch.row_count, 1);
    assert_eq!(rev_batch.currency_sums.get("INR").copied(), Some(10_000));
    export_repo
        .record_validated_file_receipt_fenced(
            &ctx_a,
            &receipt_for_batch(&rev_batch, "rev"),
            rev_batch.lease_generation,
        )
        .await
        .expect("receipt rev");
    export_repo
        .publish_export_manifest_fenced(&ctx_a, rev_batch.batch_id, rev_batch.lease_generation)
        .await
        .expect("publish rev");

    // 7. Crash recovery: STAGED batch without receipt is recovered; VALIDATED batch with receipt is preserved.
    let ref_batch = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactRefund, &cfg)
        .await
        .expect("extract refunds")
        .expect("refund batch");
    assert_eq!(ref_batch.row_count, 2);
    assert_eq!(ref_batch.currency_sums.get("INR").copied(), Some(7_000));

    let recovered = export_repo
        .recover_interrupted_exports(&ctx_a, ExportDataset::FactRefund)
        .await
        .expect("recover staged");
    assert_eq!(recovered, 1);

    let ref_retry = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactRefund, &cfg)
        .await
        .expect("re-extract refunds")
        .expect("refund batch retry");
    assert_eq!(ref_retry.row_count, 2);
    assert_eq!(ref_retry.currency_sums.get("INR").copied(), Some(7_000));
    export_repo
        .record_validated_file_receipt_fenced(
            &ctx_a,
            &receipt_for_batch(&ref_retry, "ref"),
            ref_retry.lease_generation,
        )
        .await
        .expect("receipt ref");

    // Recovering after VALIDATED must NOT release claims!
    let recovered_after_receipt = export_repo
        .recover_interrupted_exports(&ctx_a, ExportDataset::FactRefund)
        .await
        .expect("recover validated");
    assert_eq!(recovered_after_receipt, 0);
    export_repo
        .publish_export_manifest_fenced(&ctx_a, ref_retry.batch_id, ref_retry.lease_generation)
        .await
        .expect("publish ref");

    // 8. Concurrent exporters on tenant C: 4 intents, two concurrent bounded extractors (max_rows=4)
    //    must claim disjoint sets with zero duplicates and exact total 100_000.
    for (i, amt) in [10_000_i64, 20_000, 30_000, 40_000].into_iter().enumerate() {
        seed_captured_payment_with_refund(
            &runtime_pool,
            &pay_repo,
            &ctx_c,
            &format!("m2-c{i}"),
            amt,
            0,
        )
        .await;
    }

    let cfg_1 = ExtractBatchConfig {
        max_rows: 4,
        lease_owner: "exporter-1".to_owned(),
        lease_seconds: 120,
    };
    let cfg_2 = ExtractBatchConfig {
        max_rows: 4,
        lease_owner: "exporter-2".to_owned(),
        lease_seconds: 120,
    };
    let (res_1, res_2) = tokio::join!(
        export_repo.extract_and_stage_batch(&ctx_c, ExportDataset::FactPaymentIntent, &cfg_1),
        export_repo.extract_and_stage_batch(&ctx_c, ExportDataset::FactPaymentIntent, &cfg_2),
    );
    let b1 = res_1.expect("concurrent 1");
    let b2 = res_2.expect("concurrent 2");
    let total_rows =
        b1.as_ref().map_or(0, |b| b.row_count) + b2.as_ref().map_or(0, |b| b.row_count);
    let total_inr = b1
        .as_ref()
        .and_then(|b| b.currency_sums.get("INR").copied())
        .unwrap_or(0)
        + b2.as_ref()
            .and_then(|b| b.currency_sums.get("INR").copied())
            .unwrap_or(0);
    assert_eq!(
        total_rows, 4,
        "concurrent exporters must claim all 4 rows once"
    );
    assert_eq!(
        total_inr, 100_000,
        "concurrent exporters must preserve exact sum"
    );

    // 9. Cross-tenant isolation: tenant B sees only its own 99_000 intent and 1_000 refund.
    let b_intents = export_repo
        .extract_and_stage_batch(&ctx_b, ExportDataset::FactPaymentIntent, &cfg)
        .await
        .expect("b intents")
        .expect("b batch");
    assert_eq!(b_intents.row_count, 1);
    assert_eq!(b_intents.currency_sums.get("INR").copied(), Some(99_000));
}
