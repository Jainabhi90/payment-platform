use std::sync::atomic::{AtomicUsize, Ordering};

use contracts::{EventType, PaymentRail};
use database::{
    AnalyticsExportRepository, DbError, ExportDataset, OutboxEnqueuerPort, PaymentRepository,
    SandboxProviderConfig, SqlxLedgerTxPort, begin_scoped_tx, connect_runtime_pool,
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
) {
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
    sqlx::query("UPDATE app.refunds SET status = 'SUCCEEDED', version = version + 1 WHERE id = $1")
        .bind(Uuid::parse_str(&ref_id).expect("ref uuid"))
        .execute(&mut *tx)
        .await
        .expect("mark refund succeeded");
    tx.commit().await.expect("commit refund");
}

#[tokio::test]
async fn v2_analytical_export_watermarks_isolation_and_crash_recovery() {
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

    let pool = connect_runtime_pool(&database_url).await.expect("pool");
    let pay_repo = PaymentRepository::new(pool.clone());
    let export_repo = AnalyticsExportRepository::new(pool.clone());

    // 1. Unavailable settlement / reconciliation datasets are explicitly gated.
    let ctx_a = seed_test_tenant(&pool, "v2-exp-a").await;
    let ctx_b = seed_test_tenant(&pool, "v2-exp-b").await;

    assert!(matches!(
        export_repo
            .extract_and_stage_batch(&ctx_a, ExportDataset::FactSettlement, 0)
            .await,
        Err(DbError::InvalidState(_))
    ));
    assert!(matches!(
        export_repo
            .extract_and_stage_batch(&ctx_a, ExportDataset::FactReconCase, 0)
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
                .fetch_one(&pool)
                .await
                .expect("select priv");
        let can_write: bool = sqlx::query_scalar(
            "SELECT has_table_privilege('app_readonly', $1, 'INSERT, UPDATE, DELETE')",
        )
        .bind(oltp_table)
        .fetch_one(&pool)
        .await
        .expect("write priv");
        assert!(can_select, "app_readonly must have SELECT on {oltp_table}");
        assert!(
            !can_write,
            "app_readonly must have ZERO write privileges on {oltp_table}"
        );
    }

    // 3. Seed committed financial facts for tenant A (two intents: 10_000 + 25_000, refunds: 2_000 + 5_000)
    //    and tenant B (99_000, refund 1_000) to test isolation.
    seed_captured_payment_with_refund(&pool, &pay_repo, &ctx_a, "a1", 10_000, 2_000).await;
    seed_captured_payment_with_refund(&pool, &pay_repo, &ctx_a, "a2", 25_000, 5_000).await;
    seed_captured_payment_with_refund(&pool, &pay_repo, &ctx_b, "b1", 99_000, 1_000).await;

    // 4. Completeness watermark lag check: safe_lag_seconds = 60 excludes freshly committed rows.
    let lagged = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactPaymentIntent, 60)
        .await
        .expect("lagged extract");
    assert!(
        lagged.is_none(),
        "safe_lag_seconds=60 must exclude uncommitted/too-fresh window"
    );

    // 5. Crash-safe recovery & deduplication on FactPaymentIntent:
    //    Stage a batch, do NOT publish manifest, recover interrupted exports, and verify:
    //    - checkpoint did NOT advance
    //    - re-running extract_and_stage_batch extracts the exact same rows without duplicates
    let crashed_batch = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactPaymentIntent, 0)
        .await
        .expect("stage before crash")
        .expect("batch present");
    assert_eq!(crashed_batch.row_count, 2);
    assert_eq!(
        crashed_batch.currency_sums.get("INR").copied(),
        Some(35_000)
    );

    let recovered = export_repo
        .recover_interrupted_exports(&ctx_a, ExportDataset::FactPaymentIntent)
        .await
        .expect("recover");
    assert_eq!(recovered, 1);

    let reextracted = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactPaymentIntent, 0)
        .await
        .expect("reextract")
        .expect("batch after recovery");
    assert_eq!(reextracted.row_count, 2);
    assert_eq!(reextracted.currency_sums.get("INR").copied(), Some(35_000));

    let intent_manifest = export_repo
        .publish_export_manifest(&ctx_a, reextracted.batch_id)
        .await
        .expect("publish intent manifest");
    assert_eq!(intent_manifest.manifest.row_count, 2);
    assert_eq!(intent_manifest.dataset, "fact_payment_intent");

    // Publishing advances checkpoint -> subsequent extract yields None (no duplicates).
    let after_publish = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactPaymentIntent, 0)
        .await
        .expect("after publish");
    assert!(
        after_publish.is_none(),
        "already published rows must not re-export"
    );

    // 6. Immutability of app.export_manifests: UPDATE/DELETE must fail.
    let mut tx_immut = begin_scoped_tx(&pool, &ctx_a).await.expect("tx immut");
    let update_res = sqlx::query("UPDATE app.export_manifests SET row_count = 999 WHERE id = $1")
        .bind(Uuid::parse_str(&intent_manifest.manifest.manifest_id).expect("manifest uuid"))
        .execute(&mut *tx_immut)
        .await;
    assert!(
        update_res.is_err(),
        "export_manifests UPDATE must be blocked"
    );
    tx_immut.rollback().await.expect("rollback immut");

    // 7. Extract and publish remaining datasets for tenant A: FactPaymentAttempt, FactMoneyEvent, FactRefund.
    let att_batch = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactPaymentAttempt, 0)
        .await
        .expect("attempt extract")
        .expect("attempt batch");
    assert_eq!(att_batch.row_count, 2);
    export_repo
        .publish_export_manifest(&ctx_a, att_batch.batch_id)
        .await
        .expect("publish attempts");

    let ev_batch = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactMoneyEvent, 0)
        .await
        .expect("money event extract")
        .expect("money event batch");
    assert_eq!(ev_batch.row_count, 2);
    assert_eq!(ev_batch.currency_sums.get("INR").copied(), Some(35_000));
    export_repo
        .publish_export_manifest(&ctx_a, ev_batch.batch_id)
        .await
        .expect("publish money events");

    let ref_batch = export_repo
        .extract_and_stage_batch(&ctx_a, ExportDataset::FactRefund, 0)
        .await
        .expect("refund extract")
        .expect("refund batch");
    assert_eq!(ref_batch.row_count, 2);
    assert_eq!(ref_batch.currency_sums.get("INR").copied(), Some(7_000));
    export_repo
        .publish_export_manifest(&ctx_a, ref_batch.batch_id)
        .await
        .expect("publish refunds");

    // 8. Tenant isolation: tenant B sees only its own 99_000 intent and 1_000 refund.
    let b_intents = export_repo
        .extract_and_stage_batch(&ctx_b, ExportDataset::FactPaymentIntent, 0)
        .await
        .expect("tenant b intents")
        .expect("tenant b batch");
    assert_eq!(b_intents.row_count, 1);
    assert_eq!(b_intents.currency_sums.get("INR").copied(), Some(99_000));

    let b_refunds = export_repo
        .extract_and_stage_batch(&ctx_b, ExportDataset::FactRefund, 0)
        .await
        .expect("tenant b refunds")
        .expect("tenant b refund batch");
    assert_eq!(b_refunds.row_count, 1);
    assert_eq!(b_refunds.currency_sums.get("INR").copied(), Some(1_000));
}
