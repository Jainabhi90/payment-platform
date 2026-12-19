use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use analytics_worker::export_pipeline::export_next_batch_to_parquet;
use analytics_worker::intelligence::{
    AnomalyPolicy, Evidence, FI_DEFINITION_VERSION, Signal, Unavailable, Window,
};
use analytics_worker::intelligence_delivery::{
    IntelligenceDeliveryRequest, RoutingDeliveryConfig, TrustedConsentProvider,
    deliver_financial_intelligence,
};
use analytics_worker::{AnalyticsError, Completeness, Dataset, Limits};
use contracts::{EventType, PaymentRail};
use database::{
    AnalyticsExportRepository, ExportDataset, ExtractBatchConfig, OutboxEnqueuerPort,
    PaymentRepository, SandboxProviderConfig, SqlxLedgerTxPort, begin_scoped_tx,
    connect_analytics_export_pool, connect_runtime_pool,
};
use domain::payment::OrderWindow;
use domain::payment::routing::{
    Health, PaymentMethod, ProviderCandidate, RouteHistory, RoutePolicy, RouteRequest, TieBreak,
};
use domain::{
    AttemptId, AttemptStatus, Currency, EnvironmentMode, EvidenceId, EvidenceNamespace,
    IntentStatus, JournalEntryInput, JournalId, Money, NormalizedEvidence, NormalizedOutcome,
    OperationId, OrderId, OrderStatus, PortError, ProviderCapabilities, TenantContext, TenantId,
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

async fn seed_paid_payment_with_refund_and_transitions(
    pool: &sqlx::PgPool,
    repo: &PaymentRepository,
    ctx: &TenantContext,
    tag: &str,
    amount_minor: i64,
    refund_minor: i64,
) -> (Uuid, Uuid) {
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
            &format!("fi-ord-{tag}"),
            &format!("h-ord-{tag}"),
            &format!("ord-{tag}"),
            Money::new(amount_minor, Currency::Inr).expect("money"),
        )
        .await
        .expect("create order");
    let order_id = extract_json_str(&ord_res.raw_json, "id");
    let intent_id = extract_json_str(&ord_res.raw_json, "intent_id");
    let order_uuid = Uuid::parse_str(&order_id).expect("order uuid");

    let att_res = repo
        .prepare_attempt(
            ctx,
            &intent_id,
            &format!("fi-att-{tag}"),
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
        provider_credit_id: format!("fb-fi-pay-{}", snap.operation_id),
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
                &format!("fi-ref-{tag}"),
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

    (order_uuid, att_uuid)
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

struct TestTrustedConsentProvider {
    expected_scope: TenantContext,
    expected_snapshot_id: DomainUuid,
    consents: BTreeMap<DomainUuid, bool>,
}

impl TrustedConsentProvider for TestTrustedConsentProvider {
    fn load_consented_orders(
        &self,
        scope: TenantContext,
        snapshot_id: DomainUuid,
        _as_of: i64,
    ) -> Result<BTreeMap<DomainUuid, bool>, AnalyticsError> {
        if scope != self.expected_scope {
            return Err(AnalyticsError::Scope);
        }
        if snapshot_id != self.expected_snapshot_id {
            return Err(AnalyticsError::Manifest);
        }
        Ok(self.consents.clone())
    }
}

#[tokio::test]
async fn pg_to_financial_intelligence_delivery_and_isolation() {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping pg_to_intelligence integration test");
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
    let storage = TempStorageDir::new("pp-v2-m4a");
    let cfg = ExtractBatchConfig::default();

    let ctx_a = seed_test_tenant(&runtime_pool, "v2-fi-a").await;
    let ctx_b = seed_test_tenant(&runtime_pool, "v2-fi-b").await;

    // Seed one unpaid open order (8_000) and two paid orders for tenant A (10_000 + 25_000, refunds 2_000 + 5_000).
    let unpaid_ord_res = pay_repo
        .create_order(
            &ctx_a,
            "fi-ord-a-unpaid",
            "h-ord-a-unpaid",
            "ord-a-unpaid",
            Money::new(8_000, Currency::Inr).expect("money"),
        )
        .await
        .expect("unpaid order");
    let unpaid_order_uuid =
        Uuid::parse_str(&extract_json_str(&unpaid_ord_res.raw_json, "id")).expect("uuid");
    let _ = seed_paid_payment_with_refund_and_transitions(
        &runtime_pool,
        &pay_repo,
        &ctx_a,
        "a1",
        10_000,
        2_000,
    )
    .await;
    let _ = seed_paid_payment_with_refund_and_transitions(
        &runtime_pool,
        &pay_repo,
        &ctx_a,
        "a2",
        25_000,
        5_000,
    )
    .await;

    // Seed tenant B (99_000, refund 1_000) to verify strict tenant isolation.
    let _ = seed_paid_payment_with_refund_and_transitions(
        &runtime_pool,
        &pay_repo,
        &ctx_b,
        "b1",
        99_000,
        1_000,
    )
    .await;

    // Export all 4 datasets for both tenants.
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

    // Use a 1-hour cohort window ending at now_micros (which is >= manifest.as_of).
    let now_micros: i64 = sqlx::query_scalar(
        "SELECT (FLOOR(EXTRACT(EPOCH FROM now()) * 1000000))::bigint + 5_000_000",
    )
    .fetch_one(&runtime_pool)
    .await
    .expect("now micros");

    let anomaly_policy = AnomalyPolicy {
        minimum_sample: 20,
        relative_change_bps: 2_000,
        rate_change_bps: 500,
        minimum_amount_change_minor: 1_000,
    };

    // 1. Without consent_by_order: recovery MUST be Unavailable::RecoveryPolicyMissing (never fabricated).
    let snap_id = DomainUuid::from_bytes([0x88; 16]);
    let q_id = DomainUuid::from_bytes([0x99; 16]);
    let (snap_a, _) = analytics_worker::export_pipeline::assemble_authorized_snapshot(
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
    .expect("snap a");
    let window = Window {
        start: snap_a.as_of - 3_600_000_000,
        end: snap_a.as_of,
    };

    let now_secs = (now_micros / 1_000_000) as u64;
    let candidates = [
        ProviderCandidate {
            tenant: ctx_a,
            account_ref: "acct_a".to_owned(),
            enabled: true,
            payment_methods: vec![PaymentMethod::UpiIntent],
            capabilities: ProviderCapabilities {
                provider_key: "sandbox_bank_a".to_owned(),
                supported_currencies: vec![Currency::Inr],
                min_amount: Money::new(100, Currency::Inr).expect("min"),
                max_amount: Money::new(1_000_000, Currency::Inr).expect("max"),
                supports_authenticated_inquiry: true,
                supports_idempotent_initiation: true,
                supports_refunds: true,
                supports_payouts: false,
            },
            priority: 10,
            health: Health::Healthy,
            health_observed_at: now_secs,
            fee: Money::new(50, Currency::Inr).expect("fee"),
            fee_schedule_version: "v1".to_owned(),
        },
        ProviderCandidate {
            tenant: ctx_a,
            account_ref: "acct_b".to_owned(),
            enabled: true,
            payment_methods: vec![PaymentMethod::UpiIntent],
            capabilities: ProviderCapabilities {
                provider_key: "sandbox_bank_b".to_owned(),
                supported_currencies: vec![Currency::Inr],
                min_amount: Money::new(100, Currency::Inr).expect("min"),
                max_amount: Money::new(1_000_000, Currency::Inr).expect("max"),
                supports_authenticated_inquiry: true,
                supports_idempotent_initiation: true,
                supports_refunds: true,
                supports_payouts: false,
            },
            priority: 20,
            health: Health::Healthy,
            health_observed_at: now_secs,
            fee: Money::new(60, Currency::Inr).expect("fee"),
            fee_schedule_version: "v1".to_owned(),
        },
    ];
    let policy = RoutePolicy {
        version: "v1".to_owned(),
        max_health_age: 600,
        tie_break: TieBreak::HealthThenFee,
    };

    let resp_no_consent = deliver_financial_intelligence(
        &export_repo,
        ctx_a,
        &storage.0,
        &IntelligenceDeliveryRequest {
            snapshot_id: snap_id,
            query_id: q_id,
            requested_datasets: vec![
                ExportDataset::FactPaymentIntent,
                ExportDataset::FactPaymentAttempt,
                ExportDataset::FactMoneyEvent,
                ExportDataset::FactRefund,
            ],
            window,
            now_micros,
            anomaly_policy,
            routing: Some(RoutingDeliveryConfig {
                request: RouteRequest {
                    tenant: ctx_a,
                    order_id: OrderId::from_bytes(*unpaid_order_uuid.as_bytes()),
                    attempt_id: AttemptId::from_bytes([0xaa; 16]),
                    operation_id: OperationId::from_bytes([0xbb; 16]),
                    method: PaymentMethod::UpiIntent,
                    amount: Money::new(8_000, Currency::Inr).expect("money"),
                },
                history: RouteHistory {
                    order: OrderWindow {
                        status: OrderStatus::Open,
                        expires_at: now_secs + 600,
                    },
                    intent: IntentStatus::Unpaid,
                    prior: &[],
                },
                provider_policy: &policy,
                candidates: &candidates,
            }),
            consent_provider: None,
            limits: Limits::default(),
        },
    )
    .await
    .expect("deliver fi no consent");

    assert_eq!(resp_no_consent.fi_definition_version, FI_DEFINITION_VERSION);
    assert_eq!(resp_no_consent.completeness, Completeness::Complete);
    assert_eq!(
        resp_no_consent.report.recovery,
        Evidence::Unavailable(Unavailable::RecoveryPolicyMissing)
    );
    // Routing has < 30 terminal samples -> Unavailable::InsufficientSample (or HistoricalFieldMissing if no transitions), never fabricated.
    assert!(matches!(
        resp_no_consent.report.routing,
        Some(Evidence::Unavailable(_))
    ));
    // Settlement is unavailable -> DatasetMissing(Settlements) surfaced explicitly.
    assert_eq!(
        resp_no_consent
            .report
            .anomalies
            .get(&Signal::SettlementFailureShare),
        Some(&Evidence::Unavailable(Unavailable::DatasetMissing(
            Dataset::Settlements
        )))
    );
    // Unavailable teammate finance engines (FI-06/07/08) are explicitly reported as DatasetMissing.
    assert!(matches!(
        resp_no_consent.report.reconciliation.case_outcomes,
        Evidence::Unavailable(Unavailable::DatasetMissing(_))
    ));
    assert!(matches!(
        resp_no_consent.report.processing_cost,
        Evidence::Unavailable(Unavailable::DatasetMissing(_))
    ));
    assert!(matches!(
        resp_no_consent.report.settlement.expected_by_provider,
        Evidence::Unavailable(Unavailable::DatasetMissing(_))
    ));
    assert!(
        resp_no_consent
            .unavailable_reasons
            .iter()
            .any(|r| r.field == "processing_cost")
    );

    // Exact-result comparisons against PostgreSQL ground truth for tenant A:
    // 3 orders (2 paid: 10_000 + 25_000 = 35_000, 1 unpaid: 8_000), 2 claims = 35_000, 2 refunds = 7_000.
    let Evidence::Observed(orders) = &resp_no_consent.report.analytics.orders else {
        panic!("expected observed orders");
    };
    assert_eq!(orders.distinct_orders, 3);
    assert_eq!(orders.paid_orders, 2);
    assert_eq!(orders.unambiguous_paid_order_face_value_minor, 35_000);
    assert_eq!(
        resp_no_consent.report.analytics.evidence_claims,
        Evidence::Observed(analytics_worker::intelligence::Volume {
            count: 2,
            amount_minor: 35_000,
        })
    );
    assert_eq!(
        resp_no_consent.report.analytics.successful_refunds,
        Evidence::Observed(analytics_worker::intelligence::Volume {
            count: 2,
            amount_minor: 7_000,
        })
    );

    // 2. With trusted server-side consent provider for the unpaid open order: FI-05 surfaces that exact order and 8_000 ceiling.
    let unpaid_domain_id = DomainUuid::from_bytes(*unpaid_order_uuid.as_bytes());
    let consent_provider = TestTrustedConsentProvider {
        expected_scope: ctx_a,
        expected_snapshot_id: snap_id,
        consents: BTreeMap::from([(unpaid_domain_id, true)]),
    };
    let resp_with_consent = deliver_financial_intelligence(
        &export_repo,
        ctx_a,
        &storage.0,
        &IntelligenceDeliveryRequest {
            snapshot_id: snap_id,
            query_id: q_id,
            requested_datasets: vec![
                ExportDataset::FactPaymentIntent,
                ExportDataset::FactPaymentAttempt,
                ExportDataset::FactMoneyEvent,
                ExportDataset::FactRefund,
            ],
            window,
            now_micros,
            anomaly_policy,
            routing: None,
            consent_provider: Some(&consent_provider),
            limits: Limits::default(),
        },
    )
    .await
    .expect("deliver fi with consent");

    let Evidence::Observed(rec) = &resp_with_consent.report.recovery else {
        panic!("expected observed recovery");
    };
    assert_eq!(rec.order_ids, vec![unpaid_domain_id]);
    assert_eq!(rec.eligible.count, 1);
    assert_eq!(rec.eligible.amount_minor, 8_000);

    // Cross-tenant consent provider check: using ctx_a's consent provider for ctx_b MUST fail with Scope!
    let cross_tenant_err = deliver_financial_intelligence(
        &export_repo,
        ctx_b,
        &storage.0,
        &IntelligenceDeliveryRequest {
            snapshot_id: snap_id,
            query_id: q_id,
            requested_datasets: vec![ExportDataset::FactPaymentIntent],
            window,
            now_micros,
            anomaly_policy,
            routing: None,
            consent_provider: Some(&consent_provider),
            limits: Limits::default(),
        },
    )
    .await;
    assert_eq!(cross_tenant_err.unwrap_err(), AnalyticsError::Scope);

    // 3. Tenant B isolation: sees only its 1 paid order (99_000) and 1 refund (1_000).
    let (snap_b, _) = analytics_worker::export_pipeline::assemble_authorized_snapshot(
        &export_repo,
        ctx_b,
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
    .expect("snap b");
    let resp_b = deliver_financial_intelligence(
        &export_repo,
        ctx_b,
        &storage.0,
        &IntelligenceDeliveryRequest {
            snapshot_id: snap_id,
            query_id: q_id,
            requested_datasets: vec![
                ExportDataset::FactPaymentIntent,
                ExportDataset::FactPaymentAttempt,
                ExportDataset::FactMoneyEvent,
                ExportDataset::FactRefund,
            ],
            window: Window {
                start: snap_b.as_of - 3_600_000_000,
                end: snap_b.as_of,
            },
            now_micros,
            anomaly_policy,
            routing: None,
            consent_provider: None,
            limits: Limits::default(),
        },
    )
    .await
    .expect("deliver fi b");

    let Evidence::Observed(orders_b) = &resp_b.report.analytics.orders else {
        panic!("expected observed orders b");
    };
    assert_eq!(orders_b.distinct_orders, 1);
    assert_eq!(orders_b.paid_orders, 1);
    assert_eq!(orders_b.unambiguous_paid_order_face_value_minor, 99_000);
    assert_eq!(
        resp_b.report.analytics.successful_refunds,
        Evidence::Observed(analytics_worker::intelligence::Volume {
            count: 1,
            amount_minor: 1_000,
        })
    );
}
