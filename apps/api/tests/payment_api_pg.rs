use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use api::{ApiState, payment_router};
use application::{AppError, AuthResolver, PaymentCoreService};
use contracts::{
    AttemptResponse, CreateAttemptRequest, CreateOrderRequest, ErrorCode, ErrorEnvelope, EventType,
    OrderResponse, PaymentRail,
};
use database::{
    OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort, begin_scoped_tx, connect_runtime_pool,
};
use domain::{
    Currency, EnvironmentMode, EvidenceId, EvidenceNamespace, JournalEntryInput, Money,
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

struct MockLedgerTx {
    calls: AtomicUsize,
}

impl SqlxLedgerTxPort for MockLedgerTx {
    async fn post_journal_in_tx<'a>(
        &'a self,
        _tx: &'a mut Transaction<'static, Postgres>,
        _entry: JournalEntryInput,
    ) -> Result<domain::JournalId, PortError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(domain::JournalId::from_bytes([7u8; 16]))
    }
}

struct MockOutboxEnqueuer {
    fail: AtomicBool,
    calls: AtomicUsize,
}

impl OutboxEnqueuerPort<Transaction<'static, Postgres>> for MockOutboxEnqueuer {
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

    let tenant_id = TenantId::from_bytes(*id.as_bytes());
    TenantContext::new(tenant_id, EnvironmentMode::Test)
}

#[tokio::test]
async fn payment_api_enforces_idempotency_concurrency_recovery_and_isolation() {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping payment_api_pg integration test");
            return;
        }
    };

    let pool = connect_runtime_pool(&database_url)
        .await
        .expect("connect runtime pool");

    let tenant_a = seed_test_tenant(&pool, "am2a-a").await;
    let tenant_b = seed_test_tenant(&pool, "am2a-b").await;

    let repo = PaymentRepository::new(pool.clone());
    let state = ApiState {
        service: PaymentCoreService::new(repo.clone()),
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

    // 1. Unauthorized & malformed UUID validation
    let unauth = client
        .post(format!("{base}/v1/orders"))
        .header("Idempotency-Key", "k-unauth")
        .json(&CreateOrderRequest {
            merchant_reference: "REF-UNAUTH".to_owned(),
            amount_minor: "1000".to_owned(),
            currency: "INR".to_owned(),
        })
        .send()
        .await
        .expect("send unauth");
    assert_eq!(unauth.status(), 401);

    let bad_uuid = client
        .get(format!("{base}/v1/orders/not-a-uuid"))
        .bearer_auth("sk_test_tenant_a")
        .send()
        .await
        .expect("bad uuid");
    assert_eq!(bad_uuid.status(), 400);
    let bad_uuid_env: ErrorEnvelope = bad_uuid.json().await.expect("bad uuid json");
    assert_eq!(bad_uuid_env.error.code, ErrorCode::ValidationError);

    // 2. Concurrent identical POST /v1/orders produce exactly ONE order & intent
    let suffix: String = sqlx::query_scalar("SELECT replace(gen_random_uuid()::text, '-', '')")
        .fetch_one(&pool)
        .await
        .expect("uuid");
    let order_req = CreateOrderRequest {
        merchant_reference: format!("ORD-{suffix}"),
        amount_minor: "299900".to_owned(),
        currency: "INR".to_owned(),
    };
    let idem_key = format!("idem-ord-{suffix}");

    let (r1, r2) = tokio::join!(
        client
            .post(format!("{base}/v1/orders"))
            .bearer_auth("sk_test_tenant_a")
            .header("Idempotency-Key", &idem_key)
            .json(&order_req)
            .send(),
        client
            .post(format!("{base}/v1/orders"))
            .bearer_auth("sk_test_tenant_a")
            .header("Idempotency-Key", &idem_key)
            .json(&order_req)
            .send(),
    );
    let r1 = r1.expect("r1");
    let r2 = r2.expect("r2");
    assert_eq!(r1.status(), 201);
    assert_eq!(r2.status(), 201);

    let o1: OrderResponse = r1.json().await.expect("o1");
    let o2: OrderResponse = r2.json().await.expect("o2");
    assert_eq!(o1.id, o2.id);
    assert_eq!(o1.intent_id, o2.intent_id);

    // 3. Same Idempotency-Key with different body -> 409 idempotency_conflict
    let conflict = client
        .post(format!("{base}/v1/orders"))
        .bearer_auth("sk_test_tenant_a")
        .header("Idempotency-Key", &idem_key)
        .json(&CreateOrderRequest {
            merchant_reference: order_req.merchant_reference.clone(),
            amount_minor: "500000".to_owned(),
            currency: "INR".to_owned(),
        })
        .send()
        .await
        .expect("conflict");
    assert_eq!(conflict.status(), 409);

    // 4. Cross-tenant GET returns 404
    let get_b = client
        .get(format!("{base}/v1/orders/{}", o1.id))
        .bearer_auth("sk_test_tenant_b")
        .send()
        .await
        .expect("get_b");
    assert_eq!(get_b.status(), 404);

    // 5. Concurrent POST /v1/payments/{id}/attempts -> ONE 201 + ONE 409
    let att_req = CreateAttemptRequest {
        rail: PaymentRail::UpiIntent,
    };
    let (a1, a2) = tokio::join!(
        client
            .post(format!("{base}/v1/payments/{}/attempts", o1.intent_id))
            .bearer_auth("sk_test_tenant_a")
            .header("Idempotency-Key", format!("att-1-{suffix}"))
            .json(&att_req)
            .send(),
        client
            .post(format!("{base}/v1/payments/{}/attempts", o1.intent_id))
            .bearer_auth("sk_test_tenant_a")
            .header("Idempotency-Key", format!("att-2-{suffix}"))
            .json(&att_req)
            .send(),
    );
    let a1 = a1.expect("a1");
    let a2 = a2.expect("a2");
    let mut statuses = vec![a1.status().as_u16(), a2.status().as_u16()];
    statuses.sort_unstable();
    assert_eq!(statuses, vec![201, 409]);

    let created_att: AttemptResponse = if a1.status() == 201 {
        a1.json().await.expect("att1")
    } else {
        a2.json().await.expect("att2")
    };

    // 6. Immutable order & intent money + immutable route snapshot enforced by DB triggers
    {
        let mut tx = begin_scoped_tx(&pool, &tenant_a).await.expect("tx");
        let imm_order = sqlx::query("UPDATE app.orders SET amount_minor = 1 WHERE id = $1")
            .bind(Uuid::parse_str(&o1.id).expect("uuid"))
            .execute(&mut *tx)
            .await
            .expect_err("order amount immutable");
        assert_eq!(
            imm_order
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("42501")
        );
        tx.rollback().await.expect("rollback");
    }
    {
        let mut tx = begin_scoped_tx(&pool, &tenant_a).await.expect("tx");
        let imm_intent =
            sqlx::query("UPDATE app.payment_intents SET amount_minor = 1 WHERE id = $1")
                .bind(Uuid::parse_str(&o1.intent_id).expect("uuid"))
                .execute(&mut *tx)
                .await
                .expect_err("intent amount immutable");
        assert_eq!(
            imm_intent
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("42501")
        );
        tx.rollback().await.expect("rollback");
    }
    {
        let mut tx = begin_scoped_tx(&pool, &tenant_a).await.expect("tx");
        let imm_snap = sqlx::query(
            "UPDATE app.attempt_route_snapshots SET selected_provider = 'other' WHERE attempt_id = $1",
        )
        .bind(Uuid::parse_str(&created_att.id).expect("uuid"))
        .execute(&mut *tx)
        .await
        .expect_err("route snapshot immutable");
        assert_eq!(
            imm_snap
                .as_database_error()
                .and_then(|e| e.code())
                .as_deref(),
            Some("42501")
        );
        tx.rollback().await.expect("rollback");
    }

    // 7. Durable job lease, expired lease crash recovery, and completion
    let job = repo
        .claim_next_job(&tenant_a, "worker-1", -1)
        .await
        .expect("claim")
        .expect("queued dispatch job exists");
    assert_eq!(job.job_kind, "DISPATCH");
    assert_eq!(job.attempt_count, 1);

    // Since lease_seconds = -1 (expired), worker-2 recovers the same job!
    let recovered = repo
        .claim_next_job(&tenant_a, "worker-2", 30)
        .await
        .expect("recover")
        .expect("expired lease recovered");
    assert_eq!(recovered.id, job.id);
    assert_eq!(recovered.attempt_count, 2);
    repo.complete_job(
        &tenant_a,
        recovered.id,
        &recovered.lease_owner,
        recovered.lease_token,
    )
    .await
    .expect("complete job");

    repo.transition_attempt_status(
        &tenant_a,
        &created_att.id,
        domain::AttemptStatus::Dispatched,
        "provider_dispatch_sent",
    )
    .await
    .expect("dispatched");
    repo.transition_attempt_status(
        &tenant_a,
        &created_att.id,
        domain::AttemptStatus::Unknown,
        "provider_timeout_unknown",
    )
    .await
    .expect("unknown");

    // 8. Atomic rollback on injected outbox failure, then clean atomic commit
    let evidence = NormalizedEvidence {
        evidence_id: EvidenceId::from_bytes([9u8; 16]),
        provider_credit_id: format!("fb-tx-{suffix}"),
        namespace: EvidenceNamespace {
            provider: "fake_bank_upi_v1".to_owned(),
            account_ref: "acct_01".to_owned(),
            mode: EnvironmentMode::Test,
        },
        amount: Money::new(299_900, Currency::Inr).expect("money"),
        outcome: NormalizedOutcome::Succeeded,
        is_final: true,
        raw_sha256: [0xabu8; 32],
        raw_code: Some("00".to_owned()),
        observed_at_rfc3339: "2026-12-17T00:00:00Z".to_owned(),
        provider_timestamp_rfc3339: Some("2026-12-17T00:00:00Z".to_owned()),
    };

    let ledger = MockLedgerTx {
        calls: AtomicUsize::new(0),
    };
    let outbox = MockOutboxEnqueuer {
        fail: AtomicBool::new(true),
        calls: AtomicUsize::new(0),
    };
    let journal = JournalEntryInput {
        journal_id: domain::JournalId::from_bytes([8u8; 16]),
        tenant: tenant_a,
        source_event: domain::EconomicEventIdentity {
            event_id: domain::EconomicEventId::from_bytes([3u8; 16]),
            tenant_id: tenant_a.tenant_id(),
            mode: tenant_a.mode(),
            kind: domain::EconomicEventKind::PaymentCaptured,
            template_version: 1,
        },
        lines: Vec::new(),
    };

    // Injected outbox failure rolls back evidence claim & PAID transition!
    assert!(
        repo.confirm_verified_payment_tx(
            &tenant_a,
            &o1.intent_id,
            &created_att.id,
            &evidence,
            journal.clone(),
            "{}",
            &ledger,
            &outbox,
        )
        .await
        .is_err()
    );
    let after_rollback = repo
        .get_payment(&tenant_a, &o1.intent_id)
        .await
        .expect("get payment");
    assert_eq!(after_rollback.intent_status, "PROCESSING");

    // Clear failure -> atomic commit succeeds (PAID + evidence claimed + ledger + outbox)
    outbox.fail.store(false, Ordering::SeqCst);
    repo.confirm_verified_payment_tx(
        &tenant_a,
        &o1.intent_id,
        &created_att.id,
        &evidence,
        journal,
        "{}",
        &ledger,
        &outbox,
    )
    .await
    .expect("atomic commit succeeds");

    let after_commit = repo
        .get_payment(&tenant_a, &o1.intent_id)
        .await
        .expect("get payment");
    assert_eq!(after_commit.intent_status, "PAID");
    assert_eq!(outbox.calls.load(Ordering::SeqCst), 1);

    server.abort();
}
