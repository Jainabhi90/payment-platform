use std::sync::Arc;

use api::{ApiState, payment_router};
use application::{AppError, AuthResolver, PaymentCoreService};
use contracts::{
    AttemptResponse, CreateAttemptRequest, CreateOrderRequest, ErrorEnvelope, OrderResponse,
    PaymentRail,
};
use database::{PaymentRepository, begin_scoped_tx, connect_runtime_pool};
use domain::{EnvironmentMode, TenantContext, TenantId};
use sqlx::types::Uuid;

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
async fn payment_api_enforces_idempotency_concurrency_and_tenant_isolation() {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("DATABASE_URL not set; skipping payment_api_pg integration test");
        return;
    };

    let pool = connect_runtime_pool(&database_url)
        .await
        .expect("connect runtime pool");

    let tenant_a = seed_test_tenant(&pool, "am1a-a").await;
    let tenant_b = seed_test_tenant(&pool, "am1a-b").await;

    let state = ApiState {
        service: PaymentCoreService::new(PaymentRepository::new(pool.clone())),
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

    // 1. Unauthorized request fails with 401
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

    // 2. Invalid money string fails with 400 validation_error
    let bad_money = client
        .post(format!("{base}/v1/orders"))
        .bearer_auth("sk_test_tenant_a")
        .header("Idempotency-Key", "k-bad-money")
        .json(&CreateOrderRequest {
            merchant_reference: "REF-BAD".to_owned(),
            amount_minor: "299.90".to_owned(),
            currency: "INR".to_owned(),
        })
        .send()
        .await
        .expect("send bad money");
    assert_eq!(bad_money.status(), 400);

    // 3. Concurrent identical POST /v1/orders produce exactly ONE order & intent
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
    assert_eq!(o1.amount_minor, "299900");
    assert_eq!(o1.intent_status, "UNPAID");

    // 4. Same Idempotency-Key with different body -> 409 idempotency_conflict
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
    let err_env: ErrorEnvelope = conflict.json().await.expect("err");
    assert_eq!(
        err_env.error.code,
        contracts::ErrorCode::IdempotencyConflict
    );

    // 5. GET /v1/orders/{id} and GET /v1/payments/{id} succeed for tenant A, 404 for tenant B
    let get_a = client
        .get(format!("{base}/v1/orders/{}", o1.id))
        .bearer_auth("sk_test_tenant_a")
        .send()
        .await
        .expect("get_a");
    assert_eq!(get_a.status(), 200);

    let get_b = client
        .get(format!("{base}/v1/orders/{}", o1.id))
        .bearer_auth("sk_test_tenant_b")
        .send()
        .await
        .expect("get_b");
    assert_eq!(get_b.status(), 404);

    let pay_b = client
        .get(format!("{base}/v1/payments/{}", o1.intent_id))
        .bearer_auth("sk_test_tenant_b")
        .send()
        .await
        .expect("pay_b");
    assert_eq!(pay_b.status(), 404);

    // 6. Concurrent POST /v1/payments/{id}/attempts with DIFFERENT keys:
    //    exactly ONE succeeds (201, operation_id persisted) and ONE gets 409 operation_in_progress
    let k_att_1 = format!("att-1-{suffix}");
    let k_att_2 = format!("att-2-{suffix}");
    let att_req = CreateAttemptRequest {
        rail: PaymentRail::UpiIntent,
    };

    let (a1, a2) = tokio::join!(
        client
            .post(format!("{base}/v1/payments/{}/attempts", o1.intent_id))
            .bearer_auth("sk_test_tenant_a")
            .header("Idempotency-Key", &k_att_1)
            .json(&att_req)
            .send(),
        client
            .post(format!("{base}/v1/payments/{}/attempts", o1.intent_id))
            .bearer_auth("sk_test_tenant_a")
            .header("Idempotency-Key", &k_att_2)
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
    assert_eq!(created_att.status, "CREATED");
    assert!(!created_att.operation_id.is_empty());

    // 7. Payment status now shows PROCESSING, and immutable order amount cannot be mutated in DB
    let pay_a: OrderResponse = client
        .get(format!("{base}/v1/payments/{}", o1.intent_id))
        .bearer_auth("sk_test_tenant_a")
        .send()
        .await
        .expect("pay_a")
        .json()
        .await
        .expect("pay_a json");
    assert_eq!(pay_a.intent_status, "PROCESSING");

    let mut tx = begin_scoped_tx(&pool, &tenant_a).await.expect("tx");
    let immutable_err = sqlx::query("UPDATE app.orders SET amount_minor = 1 WHERE id = $1")
        .bind(Uuid::parse_str(&o1.id).expect("uuid"))
        .execute(&mut *tx)
        .await
        .expect_err("order amount must be immutable");
    assert_eq!(
        immutable_err
            .as_database_error()
            .and_then(|e| e.code())
            .as_deref(),
        Some("42501")
    );
    tx.rollback().await.expect("rollback");

    server.abort();
}
