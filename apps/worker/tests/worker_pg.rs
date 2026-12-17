use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use contracts::{EventType, PaymentRail};
use database::{
    DbError, OrchestrationLoadConfig, OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort,
    begin_scoped_tx, connect_runtime_pool,
};
use domain::payment::evidence::{
    AuthenticationFailed, ExpectedInquiry, InquiryAuthenticator, InquiryClaims, PaymentIdentity,
};
use domain::payment::orchestration::JobKind;
use domain::{
    AttemptStatus, Currency, EnvironmentMode, EvidenceId, InitiatePaymentCmd, InitiateRefundCmd,
    InquirePaymentQuery, InquireRefundQuery, JournalEntryInput, JournalId, Money,
    NormalizedEvidence, NormalizedOutcome, NormalizedProviderResponse, PortError,
    ProviderCapabilities, ProviderPort, TenantContext, TenantId,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Transaction};
use worker::{PaymentWorker, SignedInquiryTransport, WorkerConfig, WorkerRunOutcome};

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

struct ScriptedProvider {
    initiate_calls: AtomicUsize,
    initiate_outcome: Mutex<Result<NormalizedProviderResponse, PortError>>,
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
        Err(PortError::CapabilityUnsupported(
            "use SignedInquiryTransport".to_owned(),
        ))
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

struct MockInquiryTransport {
    calls: AtomicUsize,
    payload: Mutex<Result<Vec<u8>, PortError>>,
}

impl SignedInquiryTransport for MockInquiryTransport {
    async fn fetch_signed_inquiry(
        &self,
        _query: InquirePaymentQuery,
    ) -> Result<Vec<u8>, PortError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.payload.lock().expect("lock").clone()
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
                evidence_id: EvidenceId::from_bytes([0x42u8; 16]),
                provider_credit_id: self.credit_id.clone(),
                namespace: expected.namespace.clone(),
                outcome: NormalizedOutcome::Succeeded,
                is_final: true,
                amount: Money::new(self.amount_minor, Currency::Inr).expect("money"),
                raw_sha256: [0x22u8; 32],
                raw_code: Some("00".to_owned()),
                provider_timestamp_rfc3339: Some("2026-12-17T00:00:00Z".to_owned()),
                observed_at_rfc3339: "2026-12-17T00:00:00Z".to_owned(),
            },
            source: expected.source.clone(),
            key_id: expected.key_id.clone(),
            signed_at: now,
            currency_code: "INR".to_owned(),
            definitive_no_credit: false,
        })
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

fn extract_json_str(raw: &str, key: &str) -> String {
    let needle = format!("\"{key}\":\"");
    let start = raw.find(&needle).expect("json key") + needle.len();
    let end = raw[start..].find('"').expect("json end") + start;
    raw[start..end].to_owned()
}

#[tokio::test]
async fn worker_orchestration_fencing_send_marker_expiry_and_rollback() {
    let Some(database_url) = require_db_url() else {
        return;
    };
    let pool = connect_runtime_pool(&database_url).await.expect("pool");
    let repo = PaymentRepository::new(pool.clone());
    let ctx = seed_test_tenant(&pool, "am4a-w").await;

    // 1. Create order + attempt (queues INITIATE)
    let order_res = repo
        .create_order(
            &ctx,
            "idem-ord-1",
            "hash-1",
            "ord-am4a-1",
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
    let attempt_uuid = Uuid::parse_str(&att_id).expect("att uuid");
    let op_uuid = Uuid::parse_str(&att_op_id).expect("op uuid");

    // 2. Stale lease fencing & send_started preservation
    let load_cfg = OrchestrationLoadConfig::default();
    let stale_lease = repo
        .claim_next_orchestration_job(&ctx, "worker-1", 30, &load_cfg)
        .await
        .expect("claim 1")
        .expect("job 1");
    let stale_commit = domain::payment::orchestration::begin_initiation(
        stale_lease.view(),
        stale_lease.lease.fence,
        stale_lease.lease,
        stale_lease.now_sec,
    )
    .expect("plan");
    let domain::payment::orchestration::InitiationPlan::Send { before_send, .. } = stale_commit
    else {
        panic!("expected Send plan");
    };

    // Expire worker-1's lease in DB and let worker-2 steal it with a higher lease_token
    let mut tx_stale = begin_scoped_tx(&pool, &ctx).await.expect("tx_stale");
    sqlx::query(
        "UPDATE app.payment_jobs SET lease_expires_at = now() - interval '5 seconds' WHERE id = $1",
    )
    .bind(stale_lease.job_id)
    .execute(&mut *tx_stale)
    .await
    .expect("expire");
    tx_stale.commit().await.expect("commit");

    let fresh_lease = repo
        .claim_next_orchestration_job(&ctx, "worker-2", 30, &load_cfg)
        .await
        .expect("claim 2")
        .expect("job 2");
    assert!(fresh_lease.lease.fence.generation > stale_lease.lease.fence.generation);

    // Stale worker cannot commit using old lease generation
    let stale_exec = repo
        .execute_payment_commit(
            &ctx,
            &before_send,
            &load_cfg,
            |_, _| unreachable!(),
            &MockLedger {
                calls: AtomicUsize::new(0),
            },
            &MockOutbox {
                fail: AtomicBool::new(false),
                calls: AtomicUsize::new(0),
            },
        )
        .await;
    assert!(matches!(stale_exec, Err(DbError::StaleLease)));

    // Reset job back to QUEUED so PaymentWorker executes the full flow
    repo.reschedule_or_dead_letter(
        &ctx,
        fresh_lease.job_id,
        &fresh_lease.lease_owner,
        i64::try_from(fresh_lease.lease.fence.generation.get()).expect("gen"),
        0,
        "reset",
    )
    .await
    .expect("reset");

    // 3. Initiation returns Succeeded hint -> Codex orchestration refuses to mark PAID; moves to UNKNOWN + INQUIRY
    let credit_id = format!("fb-am4a-{op_uuid}");
    let provider = ScriptedProvider {
        initiate_calls: AtomicUsize::new(0),
        initiate_outcome: Mutex::new(Ok(NormalizedProviderResponse {
            outcome: NormalizedOutcome::Succeeded,
            is_final: true,
            provider_ref: Some("hint-only".to_owned()),
            raw_code: Some("00".to_owned()),
            mode: EnvironmentMode::Test,
            observed_at_rfc3339: "2026-12-17T00:00:00Z".to_owned(),
            provider_timestamp_rfc3339: Some("2026-12-17T00:00:00Z".to_owned()),
            raw_sha256: [0x99u8; 32],
        })),
    };
    let transport = MockInquiryTransport {
        calls: AtomicUsize::new(0),
        payload: Mutex::new(Ok(b"valid-signed-inquiry".to_vec())),
    };
    let auth = TestAuthenticator {
        credit_id: credit_id.clone(),
        amount_minor: 150_000,
    };
    let ledger = MockLedger {
        calls: AtomicUsize::new(0),
    };
    let outbox = MockOutbox {
        fail: AtomicBool::new(true), // First inquiry commit will fail outbox to prove rollback!
        calls: AtomicUsize::new(0),
    };
    let worker = PaymentWorker::new(
        repo.clone(),
        provider,
        transport,
        auth,
        ledger,
        outbox,
        WorkerConfig {
            worker_id: "worker-run".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 3,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: load_cfg.clone(),
        },
    );

    let r1 = worker.run_once(&ctx).await.expect("initiate run");
    assert!(matches!(
        r1,
        WorkerRunOutcome::Executed {
            kind: JobKind::Initiate,
            ..
        }
    ));
    let after_init = repo.get_payment(&ctx, &order_intent_id).await.expect("get");
    assert_eq!(after_init.intent_status, "PROCESSING");
    let snap_init = repo
        .get_attempt_snapshot(&ctx, attempt_uuid)
        .await
        .expect("snap");
    assert_eq!(snap_init.attempt_status, AttemptStatus::Unknown);

    // 4. Inquiry run with injected outbox failure rolls back PAID + credit claim
    let mut tx_q = begin_scoped_tx(&pool, &ctx).await.expect("tx_q");
    sqlx::query(
        "UPDATE app.payment_jobs SET next_run_at = now()
         WHERE attempt_id = $1 AND job_kind = 'INQUIRY'",
    )
    .bind(attempt_uuid)
    .execute(&mut *tx_q)
    .await
    .expect("due now");
    tx_q.commit().await.expect("commit");

    let err_outbox = worker.run_once(&ctx).await;
    assert!(
        err_outbox.is_err(),
        "expected outbox error, got {err_outbox:?}"
    );
    let after_rb = repo.get_payment(&ctx, &order_intent_id).await.expect("get");
    assert_eq!(after_rb.intent_status, "PROCESSING");

    // 5. Clear failure -> recover expired/re-queued INQUIRY -> atomic PAID + ledger + outbox + claim!
    let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx");
    sqlx::query(
        "UPDATE app.payment_jobs SET status = 'QUEUED', next_run_at = now()
         WHERE attempt_id = $1 AND job_kind = 'INQUIRY'",
    )
    .bind(attempt_uuid)
    .execute(&mut *tx)
    .await
    .expect("requeue");
    tx.commit().await.expect("commit");

    let worker_ok = PaymentWorker::new(
        repo.clone(),
        ScriptedProvider {
            initiate_calls: AtomicUsize::new(0),
            initiate_outcome: Mutex::new(Err(PortError::Internal("unused".to_owned()))),
        },
        MockInquiryTransport {
            calls: AtomicUsize::new(0),
            payload: Mutex::new(Ok(b"valid-signed-inquiry".to_vec())),
        },
        TestAuthenticator {
            credit_id: credit_id.clone(),
            amount_minor: 150_000,
        },
        MockLedger {
            calls: AtomicUsize::new(0),
        },
        MockOutbox {
            fail: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        },
        WorkerConfig {
            worker_id: "worker-run-2".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 3,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: load_cfg.clone(),
        },
    );

    let r2 = worker_ok.run_once(&ctx).await.expect("inquiry run");
    assert!(matches!(
        r2,
        WorkerRunOutcome::Executed {
            kind: JobKind::Inquiry,
            ..
        }
    ));
    let paid = repo.get_payment(&ctx, &order_intent_id).await.expect("get");
    assert_eq!(paid.intent_status, "PAID");
    let snap_paid = repo
        .get_attempt_snapshot(&ctx, attempt_uuid)
        .await
        .expect("snap");
    assert_eq!(snap_paid.attempt_status, AttemptStatus::Succeeded);

    // 6. Order expiry before send_started retires unsent attempt and marks order EXPIRED
    let exp_order_res = repo
        .create_order(
            &ctx,
            "idem-ord-exp",
            "hash-exp",
            "ord-am4a-exp",
            Money::new(50_000, Currency::Inr).expect("money"),
        )
        .await
        .expect("exp order");
    let exp_order_id = extract_json_str(&exp_order_res.raw_json, "id");
    let exp_intent_id = extract_json_str(&exp_order_res.raw_json, "intent_id");
    let exp_att_res = repo
        .prepare_attempt(
            &ctx,
            &exp_intent_id,
            "idem-att-exp",
            "hash-att-exp",
            PaymentRail::UpiIntent,
            "fake_bank_upi_v1",
        )
        .await
        .expect("exp att");
    let exp_att_id = Uuid::parse_str(&extract_json_str(&exp_att_res.raw_json, "id")).expect("id");

    let mut tx2 = begin_scoped_tx(&pool, &ctx).await.expect("tx2");
    sqlx::query("UPDATE app.orders SET expires_at = now() - interval '10 seconds' WHERE id = $1")
        .bind(Uuid::parse_str(&exp_order_id).expect("oid"))
        .execute(&mut *tx2)
        .await
        .expect("expire order");
    tx2.commit().await.expect("commit exp");

    let r_exp = worker_ok.run_once(&ctx).await.expect("expiry run");
    assert!(matches!(
        r_exp,
        WorkerRunOutcome::Executed {
            kind: JobKind::Initiate,
            ..
        }
    ));
    let exp_order_after = repo.get_order(&ctx, &exp_order_id).await.expect("get exp");
    assert_eq!(exp_order_after.status, "EXPIRED");
    let exp_att_snap = repo
        .get_attempt_snapshot(&ctx, exp_att_id)
        .await
        .expect("exp snap");
    assert_eq!(exp_att_snap.attempt_status, AttemptStatus::Failed);

    // 7. Send-marker crash recovery: send_started=true + expired lease -> transitions to UNKNOWN without redispatch
    repo.upsert_sandbox_provider(
        &ctx,
        &database::SandboxProviderConfig {
            provider_key: "fake_bank_upi_v1".to_owned(),
            account_ref: "acct_02".to_owned(),
            enabled: true,
            priority: 1,
            health: "HEALTHY".to_owned(),
            fee_minor: 0,
            supports_refunds: true,
        },
    )
    .await
    .expect("provider acct_02");
    let crash_order_res = repo
        .create_order(
            &ctx,
            "idem-ord-crash",
            "hash-crash",
            "ord-am4a-crash",
            Money::new(75_000, Currency::Inr).expect("money"),
        )
        .await
        .expect("crash order");
    let crash_intent_id = extract_json_str(&crash_order_res.raw_json, "intent_id");
    let crash_att_res = repo
        .prepare_attempt(
            &ctx,
            &crash_intent_id,
            "idem-att-crash",
            "hash-att-crash",
            PaymentRail::UpiIntent,
            "fake_bank_upi_v1",
        )
        .await
        .expect("crash att");
    let crash_att_id =
        Uuid::parse_str(&extract_json_str(&crash_att_res.raw_json, "id")).expect("id");

    // Simulate worker-1 crashing right after committing before_send (send_started=true, DISPATCHED)
    let c1 = repo
        .claim_next_orchestration_job(&ctx, "crash-w1", 30, &load_cfg)
        .await
        .expect("c1")
        .expect("job");
    let domain::payment::orchestration::InitiationPlan::Send { before_send, .. } =
        domain::payment::orchestration::begin_initiation(
            c1.view(),
            c1.lease.fence,
            c1.lease,
            c1.now_sec,
        )
        .expect("plan")
    else {
        panic!("expected Send");
    };
    repo.execute_payment_commit(
        &ctx,
        &before_send,
        &load_cfg,
        |_, _| unreachable!(),
        &MockLedger {
            calls: AtomicUsize::new(0),
        },
        &MockOutbox {
            fail: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        },
    )
    .await
    .expect("commit before_send");

    let mut tx_exp = begin_scoped_tx(&pool, &ctx).await.expect("tx_exp");
    sqlx::query("UPDATE app.payment_jobs SET lease_expires_at = now() - interval '10 seconds' WHERE id = $1")
        .bind(c1.job_id)
        .execute(&mut *tx_exp)
        .await
        .expect("expire lease");
    tx_exp.commit().await.expect("commit");

    let provider_no_redispatch = ScriptedProvider {
        initiate_calls: AtomicUsize::new(0),
        initiate_outcome: Mutex::new(Err(PortError::Internal("must not redispatch".to_owned()))),
    };
    let worker_recover = PaymentWorker::new(
        repo.clone(),
        provider_no_redispatch,
        MockInquiryTransport {
            calls: AtomicUsize::new(0),
            payload: Mutex::new(Ok(b"valid-signed-inquiry".to_vec())),
        },
        TestAuthenticator {
            credit_id: credit_id.clone(), // Same credit_id under acct_02 below, or test different account
            amount_minor: 75_000,
        },
        MockLedger {
            calls: AtomicUsize::new(0),
        },
        MockOutbox {
            fail: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        },
        WorkerConfig {
            worker_id: "crash-w2".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 3,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: OrchestrationLoadConfig {
                account_ref: "acct_02".to_owned(), // Different provider account -> allowed even with same credit_id!
                ..load_cfg.clone()
            },
        },
    );
    let r_rec = worker_recover
        .run_once(&ctx)
        .await
        .expect("recover without redispatch");
    assert!(matches!(
        r_rec,
        WorkerRunOutcome::Executed {
            kind: JobKind::Initiate,
            ..
        }
    ));
    let crash_snap = repo
        .get_attempt_snapshot(&ctx, crash_att_id)
        .await
        .expect("crash snap");
    assert_eq!(crash_snap.attempt_status, AttemptStatus::Unknown);

    // 8. Provider-account uniqueness: same credit_id under acct_02 succeeds (independent of acct_01)!
    let mut tx_q2 = begin_scoped_tx(&pool, &ctx).await.expect("tx_q2");
    sqlx::query(
        "UPDATE app.payment_jobs SET next_run_at = now()
         WHERE attempt_id = $1 AND job_kind = 'INQUIRY'",
    )
    .bind(crash_att_id)
    .execute(&mut *tx_q2)
    .await
    .expect("due now 2");
    tx_q2.commit().await.expect("commit");

    let r_acct2 = worker_recover
        .run_once(&ctx)
        .await
        .expect("inquire acct_02");
    assert!(matches!(
        r_acct2,
        WorkerRunOutcome::Executed {
            kind: JobKind::Inquiry,
            ..
        }
    ));
    let crash_paid = repo
        .get_payment(&ctx, &crash_intent_id)
        .await
        .expect("crash paid");
    assert_eq!(crash_paid.intent_status, "PAID");
}
