//! Focused unit & PostgreSQL tests for sandbox `WebhookDispatcher` (`WHK-02` – `WHK-03`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering};
use std::time::Duration;

use contracts::EventType;
use database::{DbError, OutboxEnqueuerPort, SqlxOutboxRepository, connect_runtime_pool};
use domain::{EnvironmentMode, TenantContext, TenantId};
use sqlx::PgPool;
use sqlx::types::Uuid;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use worker::{
    WebhookDispatchOutcome, WebhookDispatcher, WebhookTargetConfig, sign_webhook_payload,
    validate_sandbox_loopback_url, verify_webhook_signature,
};

#[test]
fn webhook_sandbox_guards_redaction_and_hmac_work() {
    assert!(validate_sandbox_loopback_url("http://169.254.169.254/latest").is_err());
    assert!(validate_sandbox_loopback_url("https://merchant.example/hook").is_err());
    assert!(validate_sandbox_loopback_url("http://localhost:9000/hook").is_err());
    assert!(validate_sandbox_loopback_url("http://10.0.0.1:9000/hook").is_err());
    assert!(validate_sandbox_loopback_url("http://127.0.0.1:9000/hook").is_ok());
    assert!(validate_sandbox_loopback_url("http://[::1]:9000/hook").is_ok());

    let tenant_id = TenantId::from_bytes([0x11; 16]);
    let secret = [0x42_u8; 32];
    let mut cfg = WebhookTargetConfig {
        tenant_id,
        mode: EnvironmentMode::Live,
        worker_id: "w1".to_owned(),
        target_url: "http://127.0.0.1:9000/hook".to_owned(),
        key_id: "k1".to_owned(),
        signing_secret: secret,
        lease_seconds: 30.0,
        max_attempts: 3,
        request_timeout: Duration::from_secs(2),
    };
    assert!(matches!(
        WebhookDispatcher::new(cfg.clone()),
        Err(DbError::InvalidState(_))
    ));

    cfg.mode = EnvironmentMode::Test;
    cfg.lease_seconds = 2.0; // Must exceed request_timeout + 5s.
    assert!(matches!(
        WebhookDispatcher::new(cfg.clone()),
        Err(DbError::InvalidState(_))
    ));

    cfg.lease_seconds = 30.0;
    let dbg = format!("{cfg:?}");
    assert!(dbg.contains("[REDACTED]"));
    assert!(!dbg.contains("66, 66"));
    assert!(WebhookDispatcher::new(cfg).is_ok());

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
async fn webhook_dispatcher_delivers_signed_outbox_and_enforces_tenant_mode_scope() {
    let Some(db_url) = require_db_url() else {
        return;
    };
    let pool = connect_runtime_pool(&db_url).await.expect("runtime pool");
    let ctx = seed_test_tenant(&pool, "whk02").await;
    let other_ctx = seed_test_tenant(&pool, "whk02-other").await;
    let live_ctx = TenantContext::new(ctx.tenant_id(), EnvironmentMode::Live);

    let secret = [0x33_u8; 32];
    let status_mode = Arc::new(AtomicU16::new(200));
    let srv_status = Arc::clone(&status_mode);
    let last_outbox_id = Arc::new(std::sync::Mutex::new(String::new()));
    let srv_outbox_id = Arc::clone(&last_outbox_id);
    let last_body = Arc::new(std::sync::Mutex::new(String::new()));
    let srv_body = Arc::clone(&last_body);
    let saw_event_id_header = Arc::new(AtomicBool::new(false));
    let srv_saw_ev_hdr = Arc::clone(&saw_event_id_header);
    let request_count = Arc::new(AtomicUsize::new(0));
    let srv_req_count = Arc::clone(&request_count);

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
            let outbox_hdr = req
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("x-webhook-outbox-id:"))
                .and_then(|l| l.split_once(':'))
                .map(|(_, v)| v.trim().to_owned())
                .unwrap_or_default();
            if req
                .lines()
                .any(|l| l.to_ascii_lowercase().starts_with("x-webhook-event-id:"))
            {
                srv_saw_ev_hdr.store(true, Ordering::SeqCst);
            }
            *srv_outbox_id.lock().expect("lock") = outbox_hdr;
            *srv_body.lock().expect("lock") = String::from_utf8_lossy(body).into_owned();
            srv_req_count.fetch_add(1, Ordering::SeqCst);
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

    let dispatcher = WebhookDispatcher::new(WebhookTargetConfig {
        tenant_id: ctx.tenant_id(),
        mode: EnvironmentMode::Test,
        worker_id: "whk-worker-1".to_owned(),
        target_url: format!("http://127.0.0.1:{}/hook", addr.port()),
        key_id: "wh_test_key_v1".to_owned(),
        signing_secret: secret,
        lease_seconds: 30.0,
        max_attempts: 1,
        request_timeout: Duration::from_secs(2),
    })
    .expect("dispatcher");

    // Tenant and mode mismatches must fail closed before any DB claim or HTTP send.
    assert!(matches!(
        dispatcher.dispatch_next(&pool, &other_ctx).await,
        Err(DbError::InvalidState(_))
    ));
    assert!(matches!(
        dispatcher.dispatch_next(&pool, &live_ctx).await,
        Err(DbError::InvalidState(_))
    ));

    let out_ok = dispatcher
        .dispatch_next(&pool, &ctx)
        .await
        .expect("dispatch 1");
    let WebhookDispatchOutcome::Dispatched { outbox_id } = out_ok else {
        panic!("expected Dispatched, got {out_ok:?}");
    };
    assert!(!saw_event_id_header.load(Ordering::SeqCst));
    assert_eq!(*last_outbox_id.lock().expect("lock"), outbox_id.to_string());
    assert_eq!(
        *last_body.lock().expect("lock"),
        "{\"id\":\"evt_1\",\"type\":\"payment.paid\"}"
    );
    assert_eq!(request_count.load(Ordering::SeqCst), 1);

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
        WebhookDispatchOutcome::DeadLettered {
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

    // Expired final-attempt lease (attempt_count = max_attempts = 1, LEASED & expired):
    // reclaiming increments attempt_count to 2 (> max_attempts), so dispatcher must fence to
    // DEAD_LETTER before making any HTTP request.
    let reqs_before_expired = request_count.load(Ordering::SeqCst);
    {
        let mut tx = pool.begin().await.expect("tx seed 3");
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
                "pi_whk_3",
                1,
                "{\"id\":\"evt_3\",\"type\":\"payment.failed\"}",
            )
            .await
            .expect("enqueue 3");
        sqlx::query(
            "UPDATE app.outbox_events
             SET status = 'LEASED',
                 leased_by = 'crashed-worker',
                 lease_token = 1,
                 lease_expires_at = now() - interval '5 seconds',
                 attempt_count = 1
             WHERE aggregate_id = 'pi_whk_3'",
        )
        .execute(&mut *tx)
        .await
        .expect("simulate expired final lease");
        tx.commit().await.expect("commit seed 3");
    }

    let out_expired = dispatcher
        .dispatch_next(&pool, &ctx)
        .await
        .expect("dispatch 3");
    assert!(matches!(
        out_expired,
        WebhookDispatchOutcome::DeadLettered {
            status_code: None,
            ..
        }
    ));
    assert_eq!(request_count.load(Ordering::SeqCst), reqs_before_expired);

    let mut tx_chk3 = pool.begin().await.expect("tx chk 3");
    sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
        .bind(ctx.tenant_id().to_string())
        .execute(&mut *tx_chk3)
        .await
        .expect("set tenant");
    sqlx::query("SELECT set_config('app.mode', 'test', true)")
        .execute(&mut *tx_chk3)
        .await
        .expect("set mode");
    let dlq_status3: String =
        sqlx::query_scalar("SELECT status FROM app.outbox_events WHERE aggregate_id = 'pi_whk_3'")
            .fetch_one(&mut *tx_chk3)
            .await
            .expect("dlq status 3");
    assert_eq!(dlq_status3, "DEAD_LETTER");
    tx_chk3.rollback().await.expect("rb chk 3");

    // Ordinary below-cap retry (max_attempts = 2): 500 -> RetryScheduled (PENDING), then 200 -> Dispatched.
    let retry_dispatcher = WebhookDispatcher::new(WebhookTargetConfig {
        tenant_id: ctx.tenant_id(),
        mode: EnvironmentMode::Test,
        worker_id: "whk-worker-retry".to_owned(),
        target_url: format!("http://127.0.0.1:{}/hook", addr.port()),
        key_id: "wh_test_key_v1".to_owned(),
        signing_secret: secret,
        lease_seconds: 30.0,
        max_attempts: 2,
        request_timeout: Duration::from_secs(2),
    })
    .expect("retry dispatcher");

    status_mode.store(500, Ordering::SeqCst);
    {
        let mut tx = pool.begin().await.expect("tx seed 4");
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
                "pi_whk_4",
                1,
                "{\"id\":\"evt_4\",\"type\":\"payment.paid\"}",
            )
            .await
            .expect("enqueue 4");
        tx.commit().await.expect("commit seed 4");
    }

    let out_retry = retry_dispatcher
        .dispatch_next(&pool, &ctx)
        .await
        .expect("dispatch 4 retry");
    assert!(matches!(
        out_retry,
        WebhookDispatchOutcome::RetryScheduled {
            status_code: Some(500),
            ..
        }
    ));

    // Make retry immediately eligible and return 200 on second attempt.
    status_mode.store(200, Ordering::SeqCst);
    {
        let mut tx = pool.begin().await.expect("tx bump 4");
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await
            .expect("set tenant");
        sqlx::query("SELECT set_config('app.mode', 'test', true)")
            .execute(&mut *tx)
            .await
            .expect("set mode");
        sqlx::query(
            "UPDATE app.outbox_events
             SET next_attempt_at = now() - interval '1 second'
             WHERE aggregate_id = 'pi_whk_4'",
        )
        .execute(&mut *tx)
        .await
        .expect("make pi_whk_4 eligible");
        tx.commit().await.expect("commit bump 4");
    }

    let out_retry_ok = retry_dispatcher
        .dispatch_next(&pool, &ctx)
        .await
        .expect("dispatch 4 ok");
    assert!(matches!(
        out_retry_ok,
        WebhookDispatchOutcome::Dispatched { .. }
    ));

    server.abort();
}
