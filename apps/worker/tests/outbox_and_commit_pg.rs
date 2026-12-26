//! Isolated PostgreSQL acceptance tests for `0201_outbox_core.sql`, `SqlxOutboxRepository`,
//! and atomic `PaymentRepository::execute_payment_commit` with real `SqlxLedgerRepository`
//! and `SqlxOutboxRepository`.
//!
//! Fails closed unless `LEDGER_CORE_DISPOSABLE_TARGET=1` and localhost disposable URLs
//! targeting `ledger_core_disposable` are explicitly provided.

use std::sync::atomic::{AtomicBool, Ordering};

use contracts::{EventType, PaymentRail};
use database::{
    OrchestrationLoadConfig, OutboxEnqueuerPort, PaymentRepository, SqlxLedgerRepository,
    SqlxOutboxRepository, connect_runtime_pool,
};
use domain::payment::evidence::{
    AuthenticationFailed, ExpectedInquiry, InquiryAuthenticator, InquiryClaims, PaymentIdentity,
};
use domain::{
    AccountId, Currency, EnvironmentMode, EvidenceId, InitiatePaymentCmd, InitiateRefundCmd,
    InquirePaymentQuery, InquireRefundQuery, Money, NormalizedEvidence, NormalizedOutcome,
    NormalizedProviderResponse, PortError, ProviderCapabilities, ProviderPort, TenantContext,
    TenantId,
};
use sqlx::types::Uuid;
use sqlx::{PgPool, Postgres, Transaction};
use worker::{PaymentWorker, SignedInquiryTransport, WorkerConfig, WorkerRunOutcome};

const DESIGNATED_DISPOSABLE_DB: &str = "ledger_core_disposable";

fn validate_disposable_url(url: &str, positive_opt_in: bool) -> Result<(), String> {
    if !positive_opt_in {
        return Err("LEDGER_CORE_DISPOSABLE_TARGET=1 is required".to_owned());
    }
    let after_scheme = url
        .strip_prefix("postgres://")
        .or_else(|| url.strip_prefix("postgresql://"))
        .ok_or_else(|| "URL must use postgres:// or postgresql://".to_owned())?;
    let (authority_and_host, path_and_query) = after_scheme
        .split_once('/')
        .ok_or_else(|| "missing database name in URL".to_owned())?;
    let host_port = authority_and_host
        .rsplit_once('@')
        .map_or(authority_and_host, |(_, hp)| hp);
    let host = host_port.split_once(':').map_or(host_port, |(h, _)| h);
    if host != "127.0.0.1" && host != "localhost" {
        return Err(format!("refusing non-localhost target host '{host}'"));
    }
    let db_name = path_and_query
        .split_once('?')
        .map_or(path_and_query, |(db, _)| db);
    if db_name != DESIGNATED_DISPOSABLE_DB {
        return Err(format!(
            "refusing database '{db_name}'; only '{DESIGNATED_DISPOSABLE_DB}' is permitted"
        ));
    }
    Ok(())
}

fn to_sqlx_uuid(id: domain::Uuid) -> Uuid {
    Uuid::from_bytes(*id.as_bytes())
}

async fn begin_tx_with_scope(
    pool: &PgPool,
    ctx: &TenantContext,
) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
        .bind(ctx.tenant_id().to_string())
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT set_config('app.mode', $1, true)")
        .bind(ctx.mode().as_str())
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

struct TestProvider;

impl ProviderPort for TestProvider {
    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            provider_key: "fake_bank_upi_v1".to_owned(),
            supported_currencies: vec![Currency::Inr],
            min_amount: Money::new(100, Currency::Inr).expect("min"),
            max_amount: Money::new(10_000_000, Currency::Inr).expect("max"),
            supports_authenticated_inquiry: true,
            supports_idempotent_initiation: true,
            supports_refunds: false,
            supports_payouts: false,
        }
    }

    async fn initiate_payment(
        &self,
        _cmd: InitiatePaymentCmd,
    ) -> Result<NormalizedProviderResponse, PortError> {
        Ok(NormalizedProviderResponse {
            outcome: NormalizedOutcome::Pending,
            is_final: false,
            provider_ref: Some("fake-ref-1".to_owned()),
            raw_code: Some("00".to_owned()),
            mode: EnvironmentMode::Test,
            observed_at_rfc3339: "2026-12-25T00:00:00Z".to_owned(),
            provider_timestamp_rfc3339: Some("2026-12-25T00:00:00Z".to_owned()),
            raw_sha256: [0x11u8; 32],
        })
    }

    async fn inquire_payment(
        &self,
        _query: InquirePaymentQuery,
    ) -> Result<NormalizedEvidence, PortError> {
        Err(PortError::CapabilityUnsupported("unused".to_owned()))
    }

    async fn initiate_refund(
        &self,
        _cmd: InitiateRefundCmd,
    ) -> Result<NormalizedProviderResponse, PortError> {
        Err(PortError::CapabilityUnsupported("refunds".to_owned()))
    }

    async fn inquire_refund(
        &self,
        _query: InquireRefundQuery,
    ) -> Result<NormalizedEvidence, PortError> {
        Err(PortError::CapabilityUnsupported("refunds".to_owned()))
    }
}

struct TestTransport;

impl SignedInquiryTransport for TestTransport {
    async fn fetch_signed_inquiry(
        &self,
        _query: InquirePaymentQuery,
    ) -> Result<Vec<u8>, PortError> {
        Ok(b"valid-signed-inquiry".to_vec())
    }
}

struct TestAuthenticator {
    credit_id: String,
    amount_minor: i64,
}

impl InquiryAuthenticator for TestAuthenticator {
    fn authenticate(
        &self,
        expected: &ExpectedInquiry,
        signed_response: &[u8],
    ) -> Result<InquiryClaims, AuthenticationFailed> {
        if signed_response != b"valid-signed-inquiry" {
            return Err(AuthenticationFailed);
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_secs();
        Ok(InquiryClaims {
            payment: PaymentIdentity {
                tenant: expected.payment.tenant,
                operation_id: expected.payment.operation_id,
                attempt_id: expected.payment.attempt_id,
                order_id: expected.payment.order_id,
                order_reference: expected.payment.order_reference.clone(),
                beneficiary: expected.payment.beneficiary.clone(),
            },
            evidence: NormalizedEvidence {
                evidence_id: EvidenceId::from_bytes([0x55u8; 16]),
                provider_credit_id: self.credit_id.clone(),
                namespace: expected.namespace.clone(),
                outcome: NormalizedOutcome::Succeeded,
                is_final: true,
                amount: Money::new(self.amount_minor, Currency::Inr).expect("money"),
                raw_sha256: [0x33u8; 32],
                raw_code: Some("00".to_owned()),
                provider_timestamp_rfc3339: Some("2026-12-25T00:00:00Z".to_owned()),
                observed_at_rfc3339: "2026-12-25T00:00:00Z".to_owned(),
            },
            source: expected.source.clone(),
            key_id: expected.key_id.clone(),
            signed_at: now,
            currency_code: "INR".to_owned(),
            definitive_no_credit: false,
        })
    }
}

struct FailableOutbox {
    inner: SqlxOutboxRepository,
    fail: AtomicBool,
}

impl OutboxEnqueuerPort<Transaction<'static, Postgres>> for FailableOutbox {
    async fn enqueue_event<'a>(
        &'a self,
        tx: &'a mut Transaction<'static, Postgres>,
        ctx: &'a TenantContext,
        event_type: EventType,
        aggregate_id: &'a str,
        aggregate_version: i64,
        payload_json: &'a str,
    ) -> Result<(), PortError> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(PortError::Internal("injected outbox failure".to_owned()));
        }
        self.inner
            .enqueue_event(
                tx,
                ctx,
                event_type,
                aggregate_id,
                aggregate_version,
                payload_json,
            )
            .await
    }
}

fn extract_json_str(raw: &str, field: &str) -> String {
    let key = format!("\"{field}\":\"");
    let start = raw.find(&key).expect("field present") + key.len();
    let end = raw[start..].find('"').expect("json end") + start;
    raw[start..end].to_owned()
}

fn require_runtime_url() -> Option<String> {
    if let Ok(url) = std::env::var("LEDGER_CORE_TEST_RUNTIME_URL") {
        let positive_opt_in = std::env::var("LEDGER_CORE_DISPOSABLE_TARGET").as_deref() == Ok("1");
        validate_disposable_url(&url, positive_opt_in)
            .expect("fail-closed disposable runtime target guard");
        return Some(url);
    }
    if let Ok(url) = std::env::var("DATABASE_URL") {
        return Some(url);
    }
    if std::env::var("CI").is_ok()
        || std::env::var("REQUIRE_DB_TESTS").is_ok()
        || std::env::var("REQUIRE_LEDGER_CORE_TESTS").is_ok()
    {
        panic!(
            "DATABASE_URL or LEDGER_CORE_TEST_RUNTIME_URL must be set when CI, REQUIRE_DB_TESTS, or REQUIRE_LEDGER_CORE_TESTS is enabled"
        );
    }
    eprintln!("DATABASE_URL / LEDGER_CORE_TEST_RUNTIME_URL not set; skipping outbox_and_commit_pg");
    None
}

async fn seed_test_tenant(pool: &PgPool, slug_prefix: &str) -> TenantContext {
    let mut tx = pool.begin().await.expect("begin seed tenant");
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
    tx.commit().await.expect("commit seed tenant");
    TenantContext::new(TenantId::from_bytes(*id.as_bytes()), EnvironmentMode::Test)
}

#[test]
fn outbox_core_target_guard_fails_closed() {
    assert!(
        validate_disposable_url(
            "postgres://user@127.0.0.1:25437/ledger_core_disposable",
            false
        )
        .is_err()
    );
    assert!(
        validate_disposable_url("postgres://user@127.0.0.1:15432/gateway_sandbox", true).is_err()
    );
    assert!(
        validate_disposable_url(
            "postgresql://user@127.0.0.1:25437/ledger_core_disposable",
            true
        )
        .is_ok()
    );
}

#[tokio::test]
async fn sqlx_outbox_delivery_lifecycle_and_rls_acceptance() {
    let Some(runtime_url) = require_runtime_url() else {
        return;
    };
    let runtime_pool = connect_runtime_pool(&runtime_url)
        .await
        .expect("runtime pool");

    let ctx_a = seed_test_tenant(&runtime_pool, "ob-a").await;
    let ctx_b = seed_test_tenant(&runtime_pool, "ob-b").await;

    let outbox = SqlxOutboxRepository::new();

    // 1. Idempotent enqueue + conflicting payload rejection.
    {
        let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_a)
            .await
            .expect("tx enqueue");
        outbox
            .enqueue_event(
                &mut tx,
                &ctx_a,
                EventType::PaymentPaid,
                "agg-1",
                1,
                "{\"ok\":1}",
            )
            .await
            .expect("enqueue 1");
        outbox
            .enqueue_event(
                &mut tx,
                &ctx_a,
                EventType::PaymentPaid,
                "agg-1",
                1,
                "{\"ok\":1}",
            )
            .await
            .expect("idempotent replay");
        let conflict = outbox
            .enqueue_event(
                &mut tx,
                &ctx_a,
                EventType::PaymentPaid,
                "agg-1",
                1,
                "{\"ok\":2}",
            )
            .await
            .expect_err("conflicting payload must fail");
        assert!(matches!(conflict, PortError::Conflict(_)));
        outbox
            .enqueue_event(
                &mut tx,
                &ctx_a,
                EventType::PaymentPaid,
                "agg-2",
                1,
                "{\"ok\":2}",
            )
            .await
            .expect("enqueue 2");
        tx.commit().await.expect("commit enqueue");
    }

    // 2. Cross-tenant RLS isolation: Tenant B sees 0 and claims None.
    {
        let mut tx_b = begin_tx_with_scope(&runtime_pool, &ctx_b)
            .await
            .expect("tx b");
        let visible: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM app.outbox_events")
            .fetch_one(&mut *tx_b)
            .await
            .expect("count b");
        assert_eq!(visible, 0);
        assert_eq!(
            outbox
                .claim_next_in_tx(&mut tx_b, &ctx_b, "worker-b", 30.0)
                .await
                .expect("claim b"),
            None
        );
        tx_b.rollback().await.expect("rb b");
    }

    // 3. Concurrent SKIP LOCKED claims assign distinct events; 3rd claim returns None.
    let (c1, c2) = tokio::join!(
        async {
            let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_a).await?;
            let c = outbox
                .claim_next_in_tx(&mut tx, &ctx_a, "worker-1", 60.0)
                .await
                .map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
            tx.commit().await?;
            Ok::<_, sqlx::Error>(c)
        },
        async {
            let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_a).await?;
            let c = outbox
                .claim_next_in_tx(&mut tx, &ctx_a, "worker-2", 60.0)
                .await
                .map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
            tx.commit().await?;
            Ok::<_, sqlx::Error>(c)
        }
    );
    let ev1 = c1.expect("c1").expect("some ev1");
    let ev2 = c2.expect("c2").expect("some ev2");
    assert_ne!(ev1.id, ev2.id);
    assert_eq!(ev1.lease_token, 1);
    assert_eq!(ev2.lease_token, 1);

    {
        let mut tx_none = begin_tx_with_scope(&runtime_pool, &ctx_a)
            .await
            .expect("tx none");
        assert_eq!(
            outbox
                .claim_next_in_tx(&mut tx_none, &ctx_a, "worker-3", 60.0)
                .await
                .expect("claim 3"),
            None
        );
        tx_none.rollback().await.expect("rb none");
    }

    // 4. Lease expiry & reclaim increments lease_token; stale token rejected.
    {
        let mut tx_exp = begin_tx_with_scope(&runtime_pool, &ctx_a)
            .await
            .expect("tx exp");
        sqlx::query(
            "UPDATE app.outbox_events
             SET lease_expires_at = now() - interval '5 seconds'
             WHERE id = $1",
        )
        .bind(ev1.id)
        .execute(&mut *tx_exp)
        .await
        .expect("expire");
        tx_exp.commit().await.expect("commit exp");
    }

    let reclaimed = {
        let mut tx_rec = begin_tx_with_scope(&runtime_pool, &ctx_a)
            .await
            .expect("tx rec");
        let r = outbox
            .claim_next_in_tx(&mut tx_rec, &ctx_a, "worker-3", 60.0)
            .await
            .expect("reclaim")
            .expect("some reclaimed");
        tx_rec.commit().await.expect("commit rec");
        r
    };
    assert_eq!(reclaimed.id, ev1.id);
    assert_eq!(reclaimed.lease_token, 2);
    assert_eq!(reclaimed.attempt_count, 2);

    // Stale worker-1 with token 1 is rejected.
    {
        let mut tx_stale = begin_tx_with_scope(&runtime_pool, &ctx_a)
            .await
            .expect("tx stale");
        assert!(
            !outbox
                .mark_dispatched_in_tx(&mut tx_stale, &ctx_a, ev1.id, ev1.lease_token, "worker-1")
                .await
                .expect("stale mark")
        );
        tx_stale.commit().await.expect("commit stale");
    }

    // 5. Rollback of mark_dispatched preserves LEASED; commit transitions to DISPATCHED;
    //    duplicate mark_dispatched returns false.
    {
        let mut tx_rb = begin_tx_with_scope(&runtime_pool, &ctx_a)
            .await
            .expect("tx rb");
        assert!(
            outbox
                .mark_dispatched_in_tx(
                    &mut tx_rb,
                    &ctx_a,
                    ev1.id,
                    reclaimed.lease_token,
                    "worker-3"
                )
                .await
                .expect("mark before rb")
        );
        tx_rb.rollback().await.expect("rb dispatch");
    }

    {
        let mut tx_ok = begin_tx_with_scope(&runtime_pool, &ctx_a)
            .await
            .expect("tx ok");
        assert!(
            outbox
                .mark_dispatched_in_tx(
                    &mut tx_ok,
                    &ctx_a,
                    ev1.id,
                    reclaimed.lease_token,
                    "worker-3"
                )
                .await
                .expect("mark ok")
        );
        assert!(
            !outbox
                .mark_dispatched_in_tx(
                    &mut tx_ok,
                    &ctx_a,
                    ev1.id,
                    reclaimed.lease_token,
                    "worker-3"
                )
                .await
                .expect("dup mark")
        );
        tx_ok.commit().await.expect("commit ok");
    }

    // 6. Retry exhaustion on ev2 transitions to DEAD_LETTER.
    {
        let mut tx_dlq = begin_tx_with_scope(&runtime_pool, &ctx_a)
            .await
            .expect("tx dlq");
        assert!(
            outbox
                .reschedule_retry_in_tx(
                    &mut tx_dlq,
                    &ctx_a,
                    ev2.id,
                    ev2.lease_token,
                    "worker-2",
                    0.0,
                    1,
                    "max attempts reached"
                )
                .await
                .expect("dlq transition")
        );
        let status: String =
            sqlx::query_scalar("SELECT status FROM app.outbox_events WHERE id = $1")
                .bind(ev2.id)
                .fetch_one(&mut *tx_dlq)
                .await
                .expect("status");
        assert_eq!(status, "DEAD_LETTER");
        tx_dlq.commit().await.expect("commit dlq");
    }
}

#[tokio::test]
async fn execute_payment_commit_with_real_ledger_and_outbox_atomic_acceptance() {
    let Some(runtime_url) = require_runtime_url() else {
        return;
    };
    let runtime_pool = connect_runtime_pool(&runtime_url)
        .await
        .expect("runtime pool");

    let ctx = seed_test_tenant(&runtime_pool, "ob-commit").await;
    let tenant = ctx.tenant_id();

    // Seed generic synthetic ledger book & accounts matching worker's build_test_journal IDs
    // (no production chart-of-accounts policy).
    let mut book_bytes = *tenant.as_uuid().as_bytes();
    book_bytes[0] ^= 0x81;
    let book_id = Uuid::from_bytes(book_bytes);
    let acct_dr = AccountId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let acct_cr = AccountId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    {
        let mut tx = begin_tx_with_scope(&runtime_pool, &ctx)
            .await
            .expect("tx seed book");
        sqlx::query(
            "INSERT INTO app.ledger_books (id, tenant_id, mode, currency, code)
             VALUES ($1, $2, 'test', 'INR', 'generic_book')",
        )
        .bind(book_id)
        .bind(to_sqlx_uuid(tenant.as_uuid()))
        .execute(&mut *tx)
        .await
        .expect("seed book");
        for (aid, code) in [(acct_dr, "acct_dr"), (acct_cr, "acct_cr")] {
            sqlx::query(
                "INSERT INTO app.ledger_accounts (id, tenant_id, mode, book_id, currency, code, account_kind)
                 VALUES ($1, $2, 'test', $3, 'INR', $4, 'GENERIC')",
            )
            .bind(to_sqlx_uuid(aid.as_uuid()))
            .bind(to_sqlx_uuid(tenant.as_uuid()))
            .bind(book_id)
            .bind(code)
            .execute(&mut *tx)
            .await
            .expect("seed acct");
        }
        tx.commit().await.expect("commit seed");
    }

    let repo = PaymentRepository::new(runtime_pool.clone());
    let order_res = repo
        .create_order(
            &ctx,
            "idem-ord-c002d2",
            "hash-ord-c002d2",
            "ord-c002d2-1",
            Money::new(42_000, Currency::Inr).expect("42000"),
        )
        .await
        .expect("create order");
    let intent_id = extract_json_str(&order_res.raw_json, "intent_id");
    repo.prepare_attempt(
        &ctx,
        &intent_id,
        "idem-att-c002d2",
        "hash-att-c002d2",
        PaymentRail::UpiIntent,
        "fake_bank_upi_v1",
    )
    .await
    .expect("prepare attempt");

    let credit_id = format!("fake-credit-{}", tenant.as_uuid());
    let worker = PaymentWorker::new(
        repo.clone(),
        TestProvider,
        TestTransport,
        TestAuthenticator {
            credit_id: credit_id.clone(),
            amount_minor: 42_000,
        },
        SqlxLedgerRepository::new(),
        FailableOutbox {
            inner: SqlxOutboxRepository::new(),
            fail: AtomicBool::new(true),
        },
        WorkerConfig {
            worker_id: "c002d2-worker".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 4,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: OrchestrationLoadConfig::default(),
        },
    );

    // 1. INITIATE job runs and schedules INQUIRY.
    let init_outcome = worker.run_once(&ctx).await.expect("run initiate");
    assert!(matches!(init_outcome, WorkerRunOutcome::Executed { .. }));

    {
        let mut tx_due = begin_tx_with_scope(&runtime_pool, &ctx)
            .await
            .expect("tx due");
        sqlx::query("UPDATE app.payment_jobs SET next_run_at = now() WHERE job_kind = 'INQUIRY'")
            .execute(&mut *tx_due)
            .await
            .expect("due now");
        tx_due.commit().await.expect("commit due");
    }

    // 2. First INQUIRY fails in FailableOutbox -> entire commit rolls back (0 journals, 0 outbox).
    let failed_inq = worker.run_once(&ctx).await;
    assert!(failed_inq.is_err());
    {
        let mut tx_chk = begin_tx_with_scope(&runtime_pool, &ctx)
            .await
            .expect("tx chk");
        let j_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM app.ledger_journals")
            .fetch_one(&mut *tx_chk)
            .await
            .expect("j_cnt");
        let o_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM app.outbox_events")
            .fetch_one(&mut *tx_chk)
            .await
            .expect("o_cnt");
        assert_eq!(j_cnt, 0);
        assert_eq!(o_cnt, 0);
        tx_chk.rollback().await.expect("rb chk");
    }

    // 3. Reclaim after outbox failure with working SqlxOutboxRepository commits PAID + journal + outbox atomically.
    let worker_ok = PaymentWorker::new(
        repo.clone(),
        TestProvider,
        TestTransport,
        TestAuthenticator {
            credit_id,
            amount_minor: 42_000,
        },
        SqlxLedgerRepository::new(),
        SqlxOutboxRepository::new(),
        WorkerConfig {
            worker_id: "c002d2-worker-ok".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 4,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: OrchestrationLoadConfig::default(),
        },
    );

    // Expire the failed job's lease so worker_ok picks it up immediately.
    {
        let mut tx_exp = begin_tx_with_scope(&runtime_pool, &ctx)
            .await
            .expect("tx exp job");
        sqlx::query("UPDATE app.payment_jobs SET lease_expires_at = now() - interval '5 seconds'")
            .execute(&mut *tx_exp)
            .await
            .expect("expire job");
        tx_exp.commit().await.expect("commit exp job");
    }

    let ok_outcome = worker_ok.run_once(&ctx).await.expect("run inquiry ok");
    assert!(matches!(ok_outcome, WorkerRunOutcome::Executed { .. }));

    // Verify 1 balanced journal, 2 lines, 1 PENDING payment.paid outbox event; then claim & dispatch it.
    let outbox_repo = SqlxOutboxRepository::new();
    let mut tx_verify = begin_tx_with_scope(&runtime_pool, &ctx)
        .await
        .expect("tx verify");
    let j_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM app.ledger_journals")
        .fetch_one(&mut *tx_verify)
        .await
        .expect("j_cnt");
    let l_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM app.ledger_lines")
        .fetch_one(&mut *tx_verify)
        .await
        .expect("l_cnt");
    assert_eq!(j_cnt, 1);
    assert_eq!(l_cnt, 2);

    let claimed = outbox_repo
        .claim_next_in_tx(&mut tx_verify, &ctx, "outbox-dispatcher", 30.0)
        .await
        .expect("claim committed outbox")
        .expect("some outbox");
    assert_eq!(claimed.event_type, "payment.paid");
    assert_eq!(claimed.aggregate_id, intent_id);
    assert!(claimed.payload_json.contains("\"type\":\"payment.paid\""));
    assert!(claimed.payload_json.contains("\"schema_version\":\"1\""));
    assert!(claimed.payload_json.contains("\"mode\":\"test\""));
    assert!(claimed.payload_json.contains("\"amount_minor\":\"42000\""));
    assert!(claimed.payload_json.contains("\"currency\":\"INR\""));
    assert!(claimed.payload_json.contains("\"status\":\"PAID\""));
    assert!(
        claimed
            .payload_json
            .contains("\"settlement_status\":\"EXPECTED\"")
    );
    let occurred_at = extract_json_str(&claimed.payload_json, "occurred_at");
    assert!(
        is_valid_rfc3339_utc(&occurred_at),
        "expected RFC3339 occurred_at, got {occurred_at}"
    );
    assert!(
        outbox_repo
            .mark_dispatched_in_tx(
                &mut tx_verify,
                &ctx,
                claimed.id,
                claimed.lease_token,
                "outbox-dispatcher"
            )
            .await
            .expect("dispatch outbox")
    );
    tx_verify.commit().await.expect("commit verify");
}

fn is_valid_rfc3339_utc(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 20
        && b[4] == b'-'
        && b[7] == b'-'
        && b[10] == b'T'
        && b[13] == b':'
        && b[16] == b':'
        && b[19] == b'Z'
        && b.iter()
            .enumerate()
            .all(|(i, c)| matches!(i, 4 | 7 | 10 | 13 | 16 | 19) || c.is_ascii_digit())
}

struct PendingAuthenticator;

impl InquiryAuthenticator for PendingAuthenticator {
    fn authenticate(
        &self,
        expected: &ExpectedInquiry,
        _signed_response: &[u8],
    ) -> Result<InquiryClaims, AuthenticationFailed> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_secs();
        Ok(InquiryClaims {
            payment: PaymentIdentity {
                tenant: expected.payment.tenant,
                operation_id: expected.payment.operation_id,
                attempt_id: expected.payment.attempt_id,
                order_id: expected.payment.order_id,
                order_reference: expected.payment.order_reference.clone(),
                beneficiary: expected.payment.beneficiary.clone(),
            },
            evidence: NormalizedEvidence {
                evidence_id: EvidenceId::from_bytes([0x66u8; 16]),
                provider_credit_id: "pending-no-credit".to_owned(),
                namespace: expected.namespace.clone(),
                outcome: NormalizedOutcome::Pending,
                is_final: false,
                amount: Money::new(15_000, Currency::Inr).expect("money"),
                raw_sha256: [0x44u8; 32],
                raw_code: Some("PENDING".to_owned()),
                provider_timestamp_rfc3339: None,
                observed_at_rfc3339: "2026-12-25T00:00:00Z".to_owned(),
            },
            source: expected.source.clone(),
            key_id: expected.key_id.clone(),
            signed_at: now,
            currency_code: "INR".to_owned(),
            definitive_no_credit: false,
        })
    }
}

#[tokio::test]
async fn execute_payment_commit_without_evidence_emits_rfc3339_envelope() {
    let Some(runtime_url) = require_runtime_url() else {
        return;
    };
    let runtime_pool = connect_runtime_pool(&runtime_url)
        .await
        .expect("runtime pool");

    let ctx = seed_test_tenant(&runtime_pool, "ob-noev").await;
    let repo = PaymentRepository::new(runtime_pool.clone());
    let order_res = repo
        .create_order(
            &ctx,
            "idem-ord-noev",
            "hash-ord-noev",
            "ord-noev-1",
            Money::new(15_000, Currency::Inr).expect("15000"),
        )
        .await
        .expect("create order");
    let intent_id = extract_json_str(&order_res.raw_json, "intent_id");
    repo.prepare_attempt(
        &ctx,
        &intent_id,
        "idem-att-noev",
        "hash-att-noev",
        PaymentRail::UpiIntent,
        "fake_bank_upi_v1",
    )
    .await
    .expect("prepare attempt");

    let worker = PaymentWorker::new(
        repo,
        TestProvider,
        TestTransport,
        PendingAuthenticator,
        SqlxLedgerRepository::new(),
        SqlxOutboxRepository::new(),
        WorkerConfig {
            worker_id: "noev-worker".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 1, // Exhausts on 1st non-final inquiry -> ReviewOpened without evidence!
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: OrchestrationLoadConfig::default(),
        },
    );

    let init_outcome = worker.run_once(&ctx).await.expect("run initiate");
    assert!(matches!(init_outcome, WorkerRunOutcome::Executed { .. }));

    {
        let mut tx_due = begin_tx_with_scope(&runtime_pool, &ctx)
            .await
            .expect("tx due");
        sqlx::query("UPDATE app.payment_jobs SET next_run_at = now() WHERE job_kind = 'INQUIRY'")
            .execute(&mut *tx_due)
            .await
            .expect("due now");
        tx_due.commit().await.expect("commit due");
    }

    let review_outcome = worker.run_once(&ctx).await.expect("run exhausted inquiry");
    assert!(matches!(review_outcome, WorkerRunOutcome::Executed { .. }));

    let outbox_repo = SqlxOutboxRepository::new();
    let mut tx_verify = begin_tx_with_scope(&runtime_pool, &ctx)
        .await
        .expect("tx verify");
    let claimed = outbox_repo
        .claim_next_in_tx(&mut tx_verify, &ctx, "outbox-dispatcher", 30.0)
        .await
        .expect("claim review outbox")
        .expect("some review outbox");
    assert_eq!(claimed.event_type, "payment.review_opened");
    assert_eq!(claimed.aggregate_id, intent_id);
    assert!(
        claimed
            .payload_json
            .contains("\"settlement_status\":\"NOT_APPLICABLE\"")
    );
    let occurred_at = extract_json_str(&claimed.payload_json, "occurred_at");
    assert!(
        is_valid_rfc3339_utc(&occurred_at),
        "expected valid RFC3339 occurred_at on review_opened without evidence, got {occurred_at}"
    );
    tx_verify.commit().await.expect("commit verify");
}
