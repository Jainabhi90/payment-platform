//! Focused unit & PostgreSQL tests for `WebhookDispatcher` (`WHK-02` – `WHK-05`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use contracts::EventType;
use database::{OutboxEnqueuerPort, SqlxOutboxRepository, connect_runtime_pool};
use domain::{EnvironmentMode, TenantContext, TenantId};
use sqlx::PgPool;
use sqlx::types::Uuid;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use worker::{
    WebhookDispatchOutcome, WebhookDispatcher, WebhookTargetConfig, sign_webhook_payload,
    validate_webhook_target_url, verify_webhook_signature,
};

#[test]
fn webhook_ssrf_and_hmac_guards_work() {
    assert!(
        validate_webhook_target_url("http://169.254.169.254/latest", EnvironmentMode::Live)
            .is_err()
    );
    assert!(validate_webhook_target_url("https://10.0.0.1/hook", EnvironmentMode::Live).is_err());
    assert!(validate_webhook_target_url("https://127.0.0.1/hook", EnvironmentMode::Live).is_err());
    assert!(
        validate_webhook_target_url("http://merchant.example/hook", EnvironmentMode::Live).is_err()
    );
    assert!(
        validate_webhook_target_url("https://merchant.example/hook", EnvironmentMode::Live).is_ok()
    );

    assert!(
        validate_webhook_target_url("http://127.0.0.1:9000/hook", EnvironmentMode::Test).is_ok()
    );
    assert!(
        validate_webhook_target_url("http://169.254.169.254/hook", EnvironmentMode::Test).is_err()
    );

    let secret = [0x42_u8; 32];
    let body = br#"{"id":"evt_1","type":"payment.paid"}"#;
    let sig = sign_webhook_payload(&secret, "1798156800", body).expect("sign");
    assert!(verify_webhook_signature(&secret, "1798156800", body, &sig));
    assert!(!verify_webhook_signature(&secret, "1798156801", body, &sig));
    assert!(!verify_webhook_signature(
        &secret,
        "1798156800",
        b"{}",
        &sig
    ));
    assert!(!verify_webhook_signature(
        &[0x99; 32],
        "1798156800",
        body,
        &sig
    ));
}

fn require_db_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping webhook_dispatcher_pg DB test");
            None
        }
    }
}

async fn seed_test_tenant(pool: &PgPool, slug_prefix: &str) -> TenantContext {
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
async fn webhook_dispatcher_delivers_signed_outbox_and_dead_letters_on_failure() {
    let Some(db_url) = require_db_url() else {
        return;
    };
    let pool = connect_runtime_pool(&db_url).await.expect("runtime pool");
    let ctx = seed_test_tenant(&pool, "whk02").await;

    let secret = [0x33_u8; 32];
    let status_mode = Arc::new(AtomicU16::new(200));
    let srv_status = Arc::clone(&status_mode);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0_u8; 8192];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let body_start = req.find("\r\n\r\n").map_or(n, |i| i + 4);
            let body = &buf[body_start..n];

            let ts = req
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("x-webhook-timestamp:"))
                .and_then(|l| l.split_once(':'))
                .map(|(_, v)| v.trim().to_owned())
                .unwrap_or_default();
            let sig = req
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("x-webhook-signature:"))
                .and_then(|l| l.split_once(':'))
                .map(|(_, v)| v.trim().to_owned())
                .unwrap_or_default();
            assert!(verify_webhook_signature(&secret, &ts, body, &sig));

            let code = srv_status.load(Ordering::SeqCst);
            let line = if code == 200 {
                "200 OK"
            } else {
                "500 Internal Server Error"
            };
            let resp = format!("HTTP/1.1 {line}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let outbox = SqlxOutboxRepository::new();
    {
        let mut tx = pool.begin().await.expect("tx seed 1");
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await
            .expect("set tenant");
        sqlx::query("SELECT set_config('app.mode', 'test', true)")
            .execute(&mut *tx)
            .await
            .expect("set mode");
        outbox
            .enqueue_event(
                &mut tx,
                &ctx,
                EventType::PaymentPaid,
                "pi_whk_1",
                1,
                "{\"id\":\"evt_1\",\"type\":\"payment.paid\"}",
            )
            .await
            .expect("enqueue 1");
        tx.commit().await.expect("commit seed 1");
    }

    let dispatcher = WebhookDispatcher::new(
        WebhookTargetConfig {
            worker_id: "whk-worker-1".to_owned(),
            target_url: format!("http://127.0.0.1:{}/hook", addr.port()),
            key_id: "wh_test_key_v1".to_owned(),
            signing_secret: secret,
            lease_seconds: 30.0,
            max_attempts: 1,
            request_timeout: Duration::from_secs(2),
        },
        EnvironmentMode::Test,
    )
    .expect("dispatcher");

    let out_ok = dispatcher
        .dispatch_next(&pool, &ctx)
        .await
        .expect("dispatch 1");
    assert!(matches!(out_ok, WebhookDispatchOutcome::Dispatched { .. }));

    // Second event against 500 target with max_attempts = 1 -> DEAD_LETTER.
    status_mode.store(500, Ordering::SeqCst);
    {
        let mut tx = pool.begin().await.expect("tx seed 2");
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await
            .expect("set tenant");
        sqlx::query("SELECT set_config('app.mode', 'test', true)")
            .execute(&mut *tx)
            .await
            .expect("set mode");
        outbox
            .enqueue_event(
                &mut tx,
                &ctx,
                EventType::PaymentFailed,
                "pi_whk_2",
                1,
                "{\"id\":\"evt_2\",\"type\":\"payment.failed\"}",
            )
            .await
            .expect("enqueue 2");
        tx.commit().await.expect("commit seed 2");
    }

    let out_fail = dispatcher
        .dispatch_next(&pool, &ctx)
        .await
        .expect("dispatch 2");
    assert!(matches!(
        out_fail,
        WebhookDispatchOutcome::RetryScheduled {
            status_code: Some(500),
            ..
        }
    ));

    let mut tx_chk = pool.begin().await.expect("tx chk");
    sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
        .bind(ctx.tenant_id().to_string())
        .execute(&mut *tx_chk)
        .await
        .expect("set tenant");
    sqlx::query("SELECT set_config('app.mode', 'test', true)")
        .execute(&mut *tx_chk)
        .await
        .expect("set mode");
    let dlq_status: String =
        sqlx::query_scalar("SELECT status FROM app.outbox_events WHERE aggregate_id = 'pi_whk_2'")
            .fetch_one(&mut *tx_chk)
            .await
            .expect("dlq status");
    assert_eq!(dlq_status, "DEAD_LETTER");
    tx_chk.rollback().await.expect("rb chk");

    server.abort();
}
