use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use api::{ApiState, payment_router};
use application::{AppError, AuthResolver, PaymentCoreService};
use contracts::{
    AttemptResponse, CreateAttemptRequest, CreateOrderRequest, CreateRefundRequest, EventType,
    OrderResponse, PaymentRail, RefundResponse,
};
use database::{
    OutboxEnqueuerPort, PaymentRepository, SandboxProviderConfig, SqlxLedgerTxPort,
    connect_runtime_pool,
};
use domain::{
    Currency, EnvironmentMode, EvidenceId, EvidenceNamespace, JournalEntryInput, JournalId, Money,
    NormalizedEvidence, NormalizedOutcome, PortError, TenantContext, TenantId,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Transaction};

#[derive(Clone)]
struct TestAuthResolver {
    tenant_a: TenantContext,
    tenant_b: TenantContext,
}

impl AuthResolver for TestAuthResolver {
    async fn resolve_bearer(&self, bearer_token: &str) -> Result<TenantContext, AppError> {
        match bearer_token {
            "sk_test_tenant_a" => Ok(self.tenant_a),
            "sk_test_tenant_b" => Ok(self.tenant_b),
            _ => Err(AppError::Unauthorized("invalid test key".to_owned())),
        }
    }
}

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
        Ok(JournalId::from_bytes([7u8; 16]))
    }
}

struct MockOutbox {
    fail: AtomicBool,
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
        if self.fail.load(Ordering::SeqCst) {
            return Err(PortError::Internal("injected outbox failure".to_owned()));
        }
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

#[tokio::test]
async fn v1_refund_apis_multi_provider_idempotency_and_concurrency() {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping refund_api_pg integration test");
            return;
        }
    };

    let pool = connect_runtime_pool(&database_url).await.expect("pool");
    let tenant_a = seed_test_tenant(&pool, "v1-api-a").await;
    let tenant_b = seed_test_tenant(&pool, "v1-api-b").await;
    let repo = PaymentRepository::new(pool.clone());

    // 1. Multi-sandbox-provider setup: sandbox_bank_b (priority 10) beats sandbox_bank_a (priority 50)
    repo.upsert_sandbox_provider(
        &tenant_a,
        &SandboxProviderConfig {
            provider_key: "sandbox_bank_a".to_owned(),
            account_ref: "acct_a".to_owned(),
            enabled: true,
            priority: 50,
            health: "HEALTHY".to_owned(),
            fee_minor: 100,
            supports_refunds: true,
        },
    )
    .await
    .expect("provider a");
    repo.upsert_sandbox_provider(
        &tenant_a,
        &SandboxProviderConfig {
            provider_key: "sandbox_bank_b".to_owned(),
            account_ref: "acct_b".to_owned(),
            enabled: true,
            priority: 10,
            health: "HEALTHY".to_owned(),
            fee_minor: 50,
            supports_refunds: true,
        },
    )
    .await
    .expect("provider b");

    let service = PaymentCoreService::new(repo.clone());
    let state = ApiState {
        service,
        auth: Arc::new(TestAuthResolver { tenant_a, tenant_b }),
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        axum::serve(listener, payment_router(state))
            .await
            .expect("serve");
    });

    let client = reqwest::Client::new();
    let base = format!("http://{addr}");

    // 2. Create order + attempt (picks sandbox_bank_b) and confirm PAID
    let ord_res = client
        .post(format!("{base}/v1/orders"))
        .bearer_auth("sk_test_tenant_a")
        .header("Idempotency-Key", "v1-ord-k1")
        .json(&CreateOrderRequest {
            merchant_reference: format!("v1-ord-{}", tenant_a.tenant_id()),
            amount_minor: "100000".to_owned(),
            currency: "INR".to_owned(),
        })
        .send()
        .await
        .expect("ord");
    assert_eq!(ord_res.status(), reqwest::StatusCode::CREATED);
    let order: OrderResponse = ord_res.json().await.expect("order json");

    let att_res = client
        .post(format!("{base}/v1/payments/{}/attempts", order.intent_id))
        .bearer_auth("sk_test_tenant_a")
        .header("Idempotency-Key", "v1-att-k1")
        .json(&CreateAttemptRequest {
            rail: PaymentRail::UpiIntent,
        })
        .send()
        .await
        .expect("att");
    assert_eq!(att_res.status(), reqwest::StatusCode::CREATED);
    let att: AttemptResponse = att_res.json().await.expect("att json");

    let snap = repo
        .get_attempt_snapshot(&tenant_a, Uuid::parse_str(&att.id).expect("uuid"))
        .await
        .expect("snap");
    assert_eq!(snap.provider_key, "sandbox_bank_b");

    repo.transition_attempt_status(
        &tenant_a,
        &att.id,
        domain::AttemptStatus::Dispatched,
        "dispatched",
    )
    .await
    .expect("dispatched");
    repo.transition_attempt_status(
        &tenant_a,
        &att.id,
        domain::AttemptStatus::Unknown,
        "unknown",
    )
    .await
    .expect("unknown");
    let pay_ev = NormalizedEvidence {
        evidence_id: EvidenceId::from_bytes([0x55u8; 16]),
        provider_credit_id: format!("fb-pay-{}", att.operation_id),
        namespace: EvidenceNamespace {
            provider: "sandbox_bank_b".to_owned(),
            account_ref: "acct_b".to_owned(),
            mode: EnvironmentMode::Test,
        },
        outcome: NormalizedOutcome::Succeeded,
        is_final: true,
        amount: Money::new(100_000, Currency::Inr).expect("money"),
        raw_sha256: [0x12u8; 32],
        raw_code: Some("00".to_owned()),
        observed_at_rfc3339: "2026-12-17T00:00:00Z".to_owned(),
        provider_timestamp_rfc3339: Some("2026-12-17T00:00:00Z".to_owned()),
    };
    let pay_journal = JournalEntryInput {
        journal_id: JournalId::from_bytes([0x56u8; 16]),
        tenant: tenant_a,
        source_event: domain::EconomicEventIdentity {
            event_id: domain::EconomicEventId::from_bytes([0x57u8; 16]),
            tenant_id: tenant_a.tenant_id(),
            mode: tenant_a.mode(),
            kind: domain::EconomicEventKind::PaymentCaptured,
            template_version: 1,
        },
        lines: Vec::new(),
    };
    repo.confirm_verified_payment_tx(
        &tenant_a,
        &order.intent_id,
        &att.id,
        &pay_ev,
        pay_journal,
        "{}",
        &MockLedger {
            calls: AtomicUsize::new(0),
        },
        &MockOutbox {
            fail: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        },
    )
    .await
    .expect("paid");

    // 3. Create partial refund (40_000), replay, 409 conflict, concurrent limit, cross-tenant 404, over-refund 400
    let ref_req = CreateRefundRequest {
        amount_minor: "40000".to_owned(),
        currency: "INR".to_owned(),
        reason: Some("customer_request".to_owned()),
    };
    let r1 = client
        .post(format!("{base}/v1/payments/{}/refunds", order.intent_id))
        .bearer_auth("sk_test_tenant_a")
        .header("Idempotency-Key", "ref-k1")
        .json(&ref_req)
        .send()
        .await
        .expect("r1");
    assert_eq!(r1.status(), reqwest::StatusCode::CREATED);
    let refund1: RefundResponse = r1.json().await.expect("refund1");
    assert_eq!(refund1.status, "REQUESTED");
    assert_eq!(refund1.provider_key, "sandbox_bank_b");

    let r1_rep = client
        .post(format!("{base}/v1/payments/{}/refunds", order.intent_id))
        .bearer_auth("sk_test_tenant_a")
        .header("Idempotency-Key", "ref-k1")
        .json(&ref_req)
        .send()
        .await
        .expect("r1_rep");
    assert_eq!(r1_rep.status(), reqwest::StatusCode::CREATED);
    let refund1_rep: RefundResponse = r1_rep.json().await.expect("rep");
    assert_eq!(refund1_rep.id, refund1.id);

    let r1_conflict = client
        .post(format!("{base}/v1/payments/{}/refunds", order.intent_id))
        .bearer_auth("sk_test_tenant_a")
        .header("Idempotency-Key", "ref-k1")
        .json(&CreateRefundRequest {
            amount_minor: "50000".to_owned(),
            currency: "INR".to_owned(),
            reason: Some("customer_request".to_owned()),
        })
        .send()
        .await
        .expect("conflict");
    assert_eq!(r1_conflict.status(), reqwest::StatusCode::CONFLICT);

    let r_conc = client
        .post(format!("{base}/v1/payments/{}/refunds", order.intent_id))
        .bearer_auth("sk_test_tenant_a")
        .header("Idempotency-Key", "ref-k2")
        .json(&CreateRefundRequest {
            amount_minor: "20000".to_owned(),
            currency: "INR".to_owned(),
            reason: None,
        })
        .send()
        .await
        .expect("conc");
    assert_eq!(r_conc.status(), reqwest::StatusCode::CONFLICT);

    let r_get = client
        .get(format!("{base}/v1/refunds/{}", refund1.id))
        .bearer_auth("sk_test_tenant_a")
        .send()
        .await
        .expect("get");
    assert_eq!(r_get.status(), reqwest::StatusCode::OK);

    let r_cross = client
        .get(format!("{base}/v1/refunds/{}", refund1.id))
        .bearer_auth("sk_test_tenant_b")
        .send()
        .await
        .expect("cross");
    assert_eq!(r_cross.status(), reqwest::StatusCode::NOT_FOUND);

    let r_over = client
        .post(format!("{base}/v1/payments/{}/refunds", order.intent_id))
        .bearer_auth("sk_test_tenant_a")
        .header("Idempotency-Key", "ref-over")
        .json(&CreateRefundRequest {
            amount_minor: "70000".to_owned(),
            currency: "INR".to_owned(),
            reason: None,
        })
        .send()
        .await
        .expect("over");
    assert_eq!(r_over.status(), reqwest::StatusCode::BAD_REQUEST);

    server.abort();
}
