use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use contracts::{EventType, PaymentRail};
use database::{
    DbError, OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort, begin_scoped_tx,
    connect_runtime_pool,
};
use domain::{
    AccountId, AttemptStatus, Currency, EconomicEventId, EconomicEventIdentity, EconomicEventKind,
    EnvironmentMode, EvidenceId, EvidenceNamespace, InitiatePaymentCmd, InitiateRefundCmd,
    InquirePaymentQuery, InquireRefundQuery, JournalDirection, JournalEntryInput, JournalId,
    JournalLineInput, Money, NormalizedEvidence, NormalizedOutcome, NormalizedProviderResponse,
    PortError, ProviderCapabilities, ProviderPort, TenantContext, TenantId,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Transaction};
use worker::{PaymentWorker, WorkerConfig, WorkerRunOutcome};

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

struct ScriptedProvider {
    initiate_calls: AtomicUsize,
    inquire_calls: AtomicUsize,
    initiate_outcome: Mutex<Result<NormalizedProviderResponse, PortError>>,
    inquire_outcome: Mutex<Result<NormalizedEvidence, PortError>>,
}

impl ProviderPort for ScriptedProvider {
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
        self.initiate_calls.fetch_add(1, Ordering::SeqCst);
        self.initiate_outcome.lock().expect("lock").clone()
    }

    async fn inquire_payment(
        &self,
        _query: InquirePaymentQuery,
    ) -> Result<NormalizedEvidence, PortError> {
        self.inquire_calls.fetch_add(1, Ordering::SeqCst);
        self.inquire_outcome.lock().expect("lock").clone()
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

fn require_db_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping worker_pg integration test");
            None
        }
    }
}

fn sample_evidence(
    seed: u8,
    credit_id: &str,
    provider: &str,
    amount_minor: i64,
) -> NormalizedEvidence {
    NormalizedEvidence {
        evidence_id: EvidenceId::from_bytes([seed; 16]),
        provider_credit_id: credit_id.to_owned(),
        namespace: EvidenceNamespace {
            provider: provider.to_owned(),
            account_ref: "acct_01".to_owned(),
            mode: EnvironmentMode::Test,
        },
        outcome: NormalizedOutcome::Succeeded,
        is_final: true,
        amount: Money::new(amount_minor, Currency::Inr).expect("money"),
        raw_sha256: [0x11u8; 32],
        raw_code: Some("00".to_owned()),
        observed_at_rfc3339: "2026-12-17T00:00:00Z".to_owned(),
        provider_timestamp_rfc3339: Some("2026-12-17T00:00:00Z".to_owned()),
    }
}

fn sample_journal(ctx: &TenantContext, op_id: Uuid, amount_minor: i64) -> JournalEntryInput {
    let amount = Money::new(amount_minor, Currency::Inr).expect("money");
    let op = domain::Uuid::from_bytes(*op_id.as_bytes());
    JournalEntryInput {
        journal_id: JournalId::new(op),
        tenant: *ctx,
        source_event: EconomicEventIdentity {
            event_id: EconomicEventId::new(op),
            tenant_id: ctx.tenant_id(),
            mode: ctx.mode(),
            kind: EconomicEventKind::PaymentCaptured,
            template_version: 1,
        },
        lines: vec![
            JournalLineInput {
                account_id: AccountId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
                direction: JournalDirection::Debit,
                amount,
            },
            JournalLineInput {
                account_id: AccountId::from_bytes([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]),
                direction: JournalDirection::Credit,
                amount,
            },
        ],
    }
}

fn extract_json_str(raw: &str, key: &str) -> String {
    let needle = format!("\"{key}\":\"");
    let start = raw.find(&needle).expect("json key") + needle.len();
    let end = raw[start..].find('"').expect("json end") + start;
    raw[start..end].to_owned()
}

#[tokio::test]
async fn worker_fencing_unknown_recovery_and_evidence_hardening() {
    let Some(database_url) = require_db_url() else {
        return;
    };
    let pool = connect_runtime_pool(&database_url).await.expect("pool");
    let repo = PaymentRepository::new(pool.clone());
    let ctx = seed_test_tenant(&pool, "am3a-w").await;

    // 1. Create order + attempt (enqueues DISPATCH job)
    let order_res = repo
        .create_order(
            &ctx,
            "idem-ord-1",
            "hash-1",
            "ord-am3a-1",
            Money::new(150_000, Currency::Inr).expect("money"),
        )
        .await
        .expect("order");
    let order_intent_id = extract_json_str(&order_res.raw_json, "intent_id");

    let att_res = repo
        .prepare_attempt(
            &ctx,
            &order_intent_id,
            "idem-att-1",
            "hash-att-1",
            PaymentRail::UpiIntent,
            "fake_bank_upi_v1",
        )
        .await
        .expect("attempt");
    let att_id = extract_json_str(&att_res.raw_json, "id");
    let att_op_id = extract_json_str(&att_res.raw_json, "operation_id");

    // 2. Unique active job constraint blocks duplicate QUEUED DISPATCH for same attempt
    let attempt_uuid = Uuid::parse_str(&att_id).expect("uuid");
    let op_uuid = Uuid::parse_str(&att_op_id).expect("uuid");
    let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx");
    let dup_job = sqlx::query(
        "INSERT INTO app.payment_jobs (tenant_id, mode, attempt_id, operation_id, job_kind)
         VALUES ($1, 'test', $2, $3, 'DISPATCH')",
    )
    .bind(Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes()))
    .bind(attempt_uuid)
    .bind(op_uuid)
    .execute(&mut *tx)
    .await;
    assert!(
        dup_job.is_err(),
        "unique active job index must reject duplicate"
    );
    tx.rollback().await.expect("rollback");

    // 3. Stale worker fencing: worker-1 claims with expired lease, worker-2 steals with higher lease_token
    let job1 = repo
        .claim_next_job(&ctx, "worker-1", -1)
        .await
        .expect("claim 1")
        .expect("job 1");
    let job2 = repo
        .claim_next_job(&ctx, "worker-2", 30)
        .await
        .expect("claim 2")
        .expect("job 2");
    assert!(job2.lease_token > job1.lease_token);

    let stale_complete = repo
        .complete_job(&ctx, job1.id, &job1.lease_owner, job1.lease_token)
        .await;
    assert!(matches!(stale_complete, Err(DbError::StaleLease)));

    // Reschedule back to QUEUED via valid owner/token so worker can pick it up
    let next = repo
        .reschedule_or_dead_letter(
            &ctx,
            job2.id,
            &job2.lease_owner,
            job2.lease_token,
            0,
            "reset",
        )
        .await
        .expect("reschedule");
    assert_eq!(next, "QUEUED");

    // 4. Worker DISPATCH encounters TemporarilyUnavailable -> UNKNOWN + INQUIRE, never redispatches
    let provider = ScriptedProvider {
        initiate_calls: AtomicUsize::new(0),
        inquire_calls: AtomicUsize::new(0),
        initiate_outcome: Mutex::new(Err(PortError::TemporarilyUnavailable(
            "gateway timeout".to_owned(),
        ))),
        inquire_outcome: Mutex::new(Ok(sample_evidence(
            10,
            &format!("fb-inq-{op_uuid}"),
            "fake_bank_upi_v1",
            150_000,
        ))),
    };
    let ledger = MockLedger {
        calls: AtomicUsize::new(0),
    };
    let outbox = MockOutbox {
        calls: AtomicUsize::new(0),
    };
    let worker = PaymentWorker::new(
        repo.clone(),
        provider,
        ledger,
        outbox,
        WorkerConfig {
            worker_id: "worker-run".to_owned(),
            lease_seconds: 30,
            retry_backoff_seconds: 0,
            inquiry_delay_seconds: 0,
            dispatch_timeout_ms: 1_000,
        },
    );

    let first_run = worker.run_once(&ctx).await.expect("dispatch run");
    assert!(matches!(
        first_run,
        WorkerRunOutcome::TransitionedToUnknown { .. }
    ));

    // Next run picks up INQUIRE (never DISPATCH), confirms payment atomically
    let second_run = worker.run_once(&ctx).await.expect("inquire run");
    assert!(matches!(
        second_run,
        WorkerRunOutcome::Completed { ref job_kind, .. } if job_kind == "INQUIRE"
    ));

    let payment = repo.get_payment(&ctx, &order_intent_id).await.expect("get");
    assert_eq!(payment.intent_status, "PAID");
    let snap = repo
        .get_attempt_snapshot(&ctx, attempt_uuid)
        .await
        .expect("snap");
    assert_eq!(snap.attempt_status, AttemptStatus::Succeeded);

    // 5. Evidence mismatch & concurrent confirmation race on a second order
    let order2_res = repo
        .create_order(
            &ctx,
            "idem-ord-2",
            "hash-2",
            "ord-am3a-2",
            Money::new(200_000, Currency::Inr).expect("money"),
        )
        .await
        .expect("order2");
    let order2_intent_id = extract_json_str(&order2_res.raw_json, "intent_id");
    let att2_res = repo
        .prepare_attempt(
            &ctx,
            &order2_intent_id,
            "idem-att-2",
            "hash-att-2",
            PaymentRail::UpiIntent,
            "fake_bank_upi_v1",
        )
        .await
        .expect("att2");
    let att2_id = extract_json_str(&att2_res.raw_json, "id");
    let att2_op_id = extract_json_str(&att2_res.raw_json, "operation_id");
    repo.transition_attempt_status(&ctx, &att2_id, AttemptStatus::Dispatched, "dispatched")
        .await
        .expect("dispatched");
    repo.transition_attempt_status(&ctx, &att2_id, AttemptStatus::Unknown, "unknown")
        .await
        .expect("unknown");

    let op2_uuid = Uuid::parse_str(&att2_op_id).expect("op2");
    let ledger2 = MockLedger {
        calls: AtomicUsize::new(0),
    };
    let outbox2 = MockOutbox {
        calls: AtomicUsize::new(0),
    };

    // Wrong amount rejected
    let wrong_amt = sample_evidence(
        11,
        &format!("fb-wrong-amt-{op2_uuid}"),
        "fake_bank_upi_v1",
        100_000,
    );
    let err_amt = repo
        .confirm_verified_payment_tx(
            &ctx,
            &order2_intent_id,
            &att2_id,
            &wrong_amt,
            sample_journal(&ctx, op2_uuid, 200_000),
            "{}",
            &ledger2,
            &outbox2,
        )
        .await;
    assert!(matches!(err_amt, Err(DbError::InvalidEvidence(_))));

    // Wrong provider rejected
    let wrong_prov = sample_evidence(
        12,
        &format!("fb-wrong-prov-{op2_uuid}"),
        "other_provider",
        200_000,
    );
    let err_prov = repo
        .confirm_verified_payment_tx(
            &ctx,
            &order2_intent_id,
            &att2_id,
            &wrong_prov,
            sample_journal(&ctx, op2_uuid, 200_000),
            "{}",
            &ledger2,
            &outbox2,
        )
        .await;
    assert!(matches!(err_prov, Err(DbError::InvalidEvidence(_))));

    // Concurrent confirmation race: only one succeeds, ledger & outbox called once
    let ev_a = sample_evidence(
        13,
        &format!("fb-race-a-{op2_uuid}"),
        "fake_bank_upi_v1",
        200_000,
    );
    let ev_b = sample_evidence(
        14,
        &format!("fb-race-b-{op2_uuid}"),
        "fake_bank_upi_v1",
        200_000,
    );
    let (r1, r2) = tokio::join!(
        repo.confirm_verified_payment_tx(
            &ctx,
            &order2_intent_id,
            &att2_id,
            &ev_a,
            sample_journal(&ctx, op2_uuid, 200_000),
            "{}",
            &ledger2,
            &outbox2,
        ),
        repo.confirm_verified_payment_tx(
            &ctx,
            &order2_intent_id,
            &att2_id,
            &ev_b,
            sample_journal(&ctx, op2_uuid, 200_000),
            "{}",
            &ledger2,
            &outbox2,
        ),
    );
    assert!(
        r1.is_ok() ^ r2.is_ok(),
        "exactly one concurrent confirm wins"
    );
    assert_eq!(ledger2.calls.load(Ordering::SeqCst), 1);
    assert_eq!(outbox2.calls.load(Ordering::SeqCst), 1);
}
