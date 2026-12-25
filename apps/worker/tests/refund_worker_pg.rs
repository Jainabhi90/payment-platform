use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use contracts::{EventType, PaymentRail};
use database::{
    DbError, OrchestrationLoadConfig, OutboxEnqueuerPort, PaymentRepository, SandboxProviderConfig,
    SqlxLedgerTxPort, begin_scoped_tx, connect_runtime_pool,
};
use domain::payment::evidence::AuthenticationFailed;
use domain::payment::refund::{
    RefundAuthenticator, RefundInquiryClaims, RefundJobKind, RefundOperation,
    begin_refund_submission,
};
use domain::{
    Currency, EnvironmentMode, EvidenceId, EvidenceNamespace, InitiatePaymentCmd,
    InitiateRefundCmd, InquirePaymentQuery, InquireRefundQuery, JournalEntryInput, JournalId,
    Money, NormalizedEvidence, NormalizedOutcome, NormalizedProviderResponse, PortError,
    ProviderCapabilities, ProviderPort, TenantContext, TenantId,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Transaction};
use worker::{RefundRunOutcome, RefundWorker, RefundWorkerConfig, SignedRefundInquiryTransport};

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
        event_type: EventType,
        _aggregate_id: &'a str,
        _aggregate_version: i64,
        payload_json: &'a str,
    ) -> Result<(), PortError> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(PortError::Internal("injected outbox failure".to_owned()));
        }
        if event_type == EventType::RefundUpdated {
            assert!(payload_json.contains("\"type\":\"refund.updated\""));
            assert!(payload_json.contains("\"schema_version\":\"1\""));
            assert!(payload_json.contains("\"occurred_at\":\"20"));
            assert!(payload_json.contains("\"data\":{\"refund_id\":"));
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct MockRefundProvider {
    initiate_calls: AtomicUsize,
}

impl ProviderPort for MockRefundProvider {
    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            provider_key: "sandbox_bank_b".to_owned(),
            supported_currencies: vec![Currency::Inr],
            min_amount: Money::new(100, Currency::Inr).expect("min"),
            max_amount: Money::new(10_000_000, Currency::Inr).expect("max"),
            supports_authenticated_inquiry: true,
            supports_idempotent_initiation: true,
            supports_refunds: true,
            supports_payouts: false,
        }
    }

    async fn initiate_payment(
        &self,
        _cmd: InitiatePaymentCmd,
    ) -> Result<NormalizedProviderResponse, PortError> {
        Err(PortError::Internal("unused".to_owned()))
    }

    async fn inquire_payment(
        &self,
        _query: InquirePaymentQuery,
    ) -> Result<NormalizedEvidence, PortError> {
        Err(PortError::Internal("unused".to_owned()))
    }

    async fn initiate_refund(
        &self,
        _cmd: InitiateRefundCmd,
    ) -> Result<NormalizedProviderResponse, PortError> {
        self.initiate_calls.fetch_add(1, Ordering::SeqCst);
        Ok(NormalizedProviderResponse {
            outcome: NormalizedOutcome::Succeeded,
            is_final: true,
            provider_ref: Some("hint-only".to_owned()),
            raw_code: Some("00".to_owned()),
            mode: EnvironmentMode::Test,
            observed_at_rfc3339: "2026-12-17T00:00:00Z".to_owned(),
            provider_timestamp_rfc3339: None,
            raw_sha256: [0x11u8; 32],
        })
    }

    async fn inquire_refund(
        &self,
        _query: InquireRefundQuery,
    ) -> Result<NormalizedEvidence, PortError> {
        Err(PortError::CapabilityUnsupported(
            "use SignedRefundInquiryTransport".to_owned(),
        ))
    }
}

struct MockRefundInquiryTransport {
    payload: Mutex<Result<Vec<u8>, PortError>>,
}

impl SignedRefundInquiryTransport for MockRefundInquiryTransport {
    async fn fetch_signed_refund_inquiry(
        &self,
        _query: InquireRefundQuery,
    ) -> Result<Vec<u8>, PortError> {
        self.payload.lock().expect("lock").clone()
    }
}

struct TestRefundAuth {
    credit_id: String,
    amount_minor: i64,
}

impl RefundAuthenticator for TestRefundAuth {
    fn authenticate_refund(
        &self,
        expected: &RefundOperation,
        signed_response: &[u8],
    ) -> Result<RefundInquiryClaims, AuthenticationFailed> {
        if signed_response != b"valid-refund-inquiry" {
            return Err(AuthenticationFailed);
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_secs();
        let sub = expected.submission();
        Ok(RefundInquiryClaims {
            tenant: sub.tenant,
            refund_id: sub.refund_id,
            operation_id: sub.operation_id,
            original_payment_ref: sub.provider_payment_ref.clone(),
            source: expected.inquiry_source().to_owned(),
            key_id: expected.inquiry_key_id().to_owned(),
            signed_at: now,
            currency_code: "INR".to_owned(),
            definitive_no_refund: false,
            evidence: NormalizedEvidence {
                evidence_id: EvidenceId::from_bytes([0x66u8; 16]),
                provider_credit_id: self.credit_id.clone(),
                namespace: expected.capture().claim().namespace.clone(),
                outcome: NormalizedOutcome::Succeeded,
                is_final: true,
                amount: Money::new(self.amount_minor, Currency::Inr).expect("money"),
                raw_sha256: [0x77u8; 32],
                raw_code: Some("00".to_owned()),
                observed_at_rfc3339: "2026-12-17T00:00:00Z".to_owned(),
                provider_timestamp_rfc3339: Some("2026-12-17T00:00:00Z".to_owned()),
            },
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

fn extract_json_str(raw: &str, key: &str) -> String {
    let needle = format!("\"{key}\":\"");
    let start = raw.find(&needle).expect("json key") + needle.len();
    let end = raw[start..].find('"').expect("json end") + start;
    raw[start..end].to_owned()
}

#[tokio::test]
async fn v1_refund_domain_worker_multi_provider_fallback_and_adversarial_faults() {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping refund_worker_pg integration test");
            return;
        }
    };

    let pool = connect_runtime_pool(&database_url).await.expect("pool");
    let repo = PaymentRepository::new(pool.clone());
    let ctx = seed_test_tenant(&pool, "v1-rw2").await;

    // 1. Multi-provider setup & safe fallback across two sandbox providers:
    // sandbox_bank_b (priority 10) is chosen for attempt 1; after attempt 1 FAILS definitively,
    // marking sandbox_bank_b UNAVAILABLE safely falls back to sandbox_bank_a (priority 50)!
    repo.upsert_sandbox_provider(
        &ctx,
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
        &ctx,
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

    let ord_res = repo
        .create_order(
            &ctx,
            "rw-ord-1",
            "h1",
            "ord-rw-1",
            Money::new(100_000, Currency::Inr).expect("money"),
        )
        .await
        .expect("order");
    let intent_id = extract_json_str(&ord_res.raw_json, "intent_id");

    let att1_res = repo
        .prepare_attempt(
            &ctx,
            &intent_id,
            "rw-att-1",
            "h2",
            PaymentRail::UpiIntent,
            "fallback_unused",
        )
        .await
        .expect("att1");
    let att1_id = extract_json_str(&att1_res.raw_json, "id");
    assert_eq!(
        repo.get_attempt_snapshot(&ctx, Uuid::parse_str(&att1_id).expect("uuid"))
            .await
            .expect("snap1")
            .provider_key,
        "sandbox_bank_b"
    );

    // Retire attempt 1 as FAILED -> mark sandbox_bank_b UNAVAILABLE -> attempt 2 selects sandbox_bank_a!
    repo.transition_attempt_status(&ctx, &att1_id, domain::AttemptStatus::Dispatched, "d1")
        .await
        .expect("d1");
    repo.transition_attempt_status(&ctx, &att1_id, domain::AttemptStatus::Failed, "f1")
        .await
        .expect("f1");
    let mut tx_fail_int = begin_scoped_tx(&pool, &ctx).await.expect("tx_fail_int");
    sqlx::query(
        "UPDATE app.payment_intents SET status = 'FAILED', version = version + 1 WHERE id = $1",
    )
    .bind(Uuid::parse_str(&intent_id).expect("intent"))
    .execute(&mut *tx_fail_int)
    .await
    .expect("fail intent");
    tx_fail_int.commit().await.expect("commit");
    repo.upsert_sandbox_provider(
        &ctx,
        &SandboxProviderConfig {
            provider_key: "sandbox_bank_b".to_owned(),
            account_ref: "acct_b".to_owned(),
            enabled: true,
            priority: 10,
            health: "UNAVAILABLE".to_owned(),
            fee_minor: 50,
            supports_refunds: true,
        },
    )
    .await
    .expect("disable b");

    let att2_res = repo
        .prepare_attempt(
            &ctx,
            &intent_id,
            "rw-att-2",
            "h2b",
            PaymentRail::UpiIntent,
            "fallback_unused",
        )
        .await
        .expect("att2");
    let att2_id = extract_json_str(&att2_res.raw_json, "id");
    let att2_op_id = extract_json_str(&att2_res.raw_json, "operation_id");
    assert_eq!(
        repo.get_attempt_snapshot(&ctx, Uuid::parse_str(&att2_id).expect("uuid"))
            .await
            .expect("snap2")
            .provider_key,
        "sandbox_bank_a"
    );

    // Confirm attempt 2 PAID
    repo.transition_attempt_status(&ctx, &att2_id, domain::AttemptStatus::Dispatched, "d2")
        .await
        .expect("d2");
    repo.transition_attempt_status(&ctx, &att2_id, domain::AttemptStatus::Unknown, "u2")
        .await
        .expect("u2");
    let pay_ev = NormalizedEvidence {
        evidence_id: EvidenceId::from_bytes([0x55u8; 16]),
        provider_credit_id: format!("fb-rw-pay-{att2_op_id}"),
        namespace: EvidenceNamespace {
            provider: "sandbox_bank_a".to_owned(),
            account_ref: "acct_a".to_owned(),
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
    repo.confirm_verified_payment_tx(
        &ctx,
        &intent_id,
        &att2_id,
        &pay_ev,
        JournalEntryInput {
            journal_id: JournalId::from_bytes([0x56u8; 16]),
            tenant: ctx,
            source_event: domain::EconomicEventIdentity {
                event_id: domain::EconomicEventId::from_bytes([0x57u8; 16]),
                tenant_id: ctx.tenant_id(),
                mode: ctx.mode(),
                kind: domain::EconomicEventKind::PaymentCaptured,
                template_version: 1,
            },
            lines: Vec::new(),
        },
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

    // 2. Create refund (40_000) & verify stale worker fencing on execute_refund_commit
    let load_cfg = OrchestrationLoadConfig::default();
    let ref_res = repo
        .create_refund(
            &ctx,
            &intent_id,
            "rw-ref-1",
            "hr1",
            Money::new(40_000, Currency::Inr).expect("money"),
            "customer_request",
            1,
        )
        .await
        .expect("refund");
    let ref_id = extract_json_str(&ref_res.raw_json, "id");
    let ref_op_id = extract_json_str(&ref_res.raw_json, "operation_id");
    let ref_uuid = Uuid::parse_str(&ref_id).expect("uuid");

    let stale = repo
        .claim_next_refund_orchestration_job(&ctx, "w1", 30, &load_cfg)
        .await
        .expect("claim1")
        .expect("job");
    let domain::payment::refund::RefundSubmission::Send { before_send, .. } =
        begin_refund_submission(
            stale.view(),
            stale.lease.fence,
            stale.lease,
            stale.now_sec,
            domain::Uuid::from_bytes([0xabu8; 16]),
        )
        .expect("sub")
    else {
        panic!("expected Send");
    };
    let mut tx_exp = begin_scoped_tx(&pool, &ctx).await.expect("tx_exp");
    sqlx::query(
        "UPDATE app.refund_jobs SET lease_expires_at = now() - interval '5 seconds' WHERE id = $1",
    )
    .bind(stale.job_id)
    .execute(&mut *tx_exp)
    .await
    .expect("expire");
    tx_exp.commit().await.expect("commit");

    let fresh = repo
        .claim_next_refund_orchestration_job(&ctx, "w2", 30, &load_cfg)
        .await
        .expect("claim2")
        .expect("job2");
    assert!(fresh.lease.fence.generation > stale.lease.fence.generation);
    assert!(matches!(
        repo.execute_refund_commit(
            &ctx,
            &before_send,
            &load_cfg,
            |_| unreachable!(),
            &MockLedger {
                calls: AtomicUsize::new(0),
            },
            &MockOutbox {
                fail: AtomicBool::new(false),
                calls: AtomicUsize::new(0),
            },
        )
        .await,
        Err(DbError::StaleLease)
    ));

    // Requeue SUBMIT for RefundWorker
    let mut tx_rq = begin_scoped_tx(&pool, &ctx).await.expect("tx_rq");
    sqlx::query("UPDATE app.refund_jobs SET status = 'QUEUED', lease_owner = NULL, lease_expires_at = NULL WHERE id = $1")
        .bind(fresh.job_id)
        .execute(&mut *tx_rq)
        .await
        .expect("requeue");
    tx_rq.commit().await.expect("commit");

    // 3. Submit -> UNKNOWN + INQUIRY (even when initiate_refund returns Succeeded hint!)
    // Then outbox failure rollback, then authenticated inquiry -> SUCCEEDED + ledger + outbox!
    let ref_credit_id = format!("fb-rw-ref-{ref_op_id}");
    let worker_fail = RefundWorker::new(
        repo.clone(),
        MockRefundProvider {
            initiate_calls: AtomicUsize::new(0),
        },
        MockRefundInquiryTransport {
            payload: Mutex::new(Ok(b"valid-refund-inquiry".to_vec())),
        },
        TestRefundAuth {
            credit_id: ref_credit_id.clone(),
            amount_minor: 40_000,
        },
        MockLedger {
            calls: AtomicUsize::new(0),
        },
        MockOutbox {
            fail: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        },
        RefundWorkerConfig {
            worker_id: "rw-1".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 3,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: load_cfg.clone(),
        },
    );

    assert!(matches!(
        worker_fail.run_once(&ctx).await.expect("submit"),
        RefundRunOutcome::Executed {
            kind: RefundJobKind::Submit,
            ..
        }
    ));
    assert_eq!(
        repo.get_refund(&ctx, &ref_id).await.expect("get").status,
        "UNKNOWN"
    );

    // Outbox failure on INQUIRY rolls back SUCCEEDED
    let worker_inq_fail = RefundWorker::new(
        repo.clone(),
        MockRefundProvider {
            initiate_calls: AtomicUsize::new(0),
        },
        MockRefundInquiryTransport {
            payload: Mutex::new(Ok(b"valid-refund-inquiry".to_vec())),
        },
        TestRefundAuth {
            credit_id: ref_credit_id.clone(),
            amount_minor: 40_000,
        },
        MockLedger {
            calls: AtomicUsize::new(0),
        },
        MockOutbox {
            fail: AtomicBool::new(true),
            calls: AtomicUsize::new(0),
        },
        RefundWorkerConfig {
            worker_id: "rw-1b".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 3,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: load_cfg.clone(),
        },
    );
    assert!(worker_inq_fail.run_once(&ctx).await.is_err());
    assert_eq!(
        repo.get_refund(&ctx, &ref_id).await.expect("get").status,
        "UNKNOWN"
    );

    let mut tx_q = begin_scoped_tx(&pool, &ctx).await.expect("tx_q");
    sqlx::query("UPDATE app.refund_jobs SET status = 'QUEUED', next_run_at = now() WHERE refund_id = $1 AND job_kind = 'INQUIRY'")
        .bind(ref_uuid)
        .execute(&mut *tx_q)
        .await
        .expect("requeue");
    tx_q.commit().await.expect("commit");

    let worker_ok = RefundWorker::new(
        repo.clone(),
        MockRefundProvider {
            initiate_calls: AtomicUsize::new(0),
        },
        MockRefundInquiryTransport {
            payload: Mutex::new(Ok(b"valid-refund-inquiry".to_vec())),
        },
        TestRefundAuth {
            credit_id: ref_credit_id.clone(),
            amount_minor: 40_000,
        },
        MockLedger {
            calls: AtomicUsize::new(0),
        },
        MockOutbox {
            fail: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        },
        RefundWorkerConfig {
            worker_id: "rw-2".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 3,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: load_cfg.clone(),
        },
    );
    assert!(matches!(
        worker_ok.run_once(&ctx).await.expect("inquire"),
        RefundRunOutcome::Executed {
            kind: RefundJobKind::Inquiry,
            ..
        }
    ));
    assert_eq!(
        repo.get_refund(&ctx, &ref_id).await.expect("get").status,
        "SUCCEEDED"
    );

    // 4. Concurrent partial refunds (remaining = 60_000): two 30_000 succeed, 3rd 1_000 fails
    let (c_a, c_b) = tokio::join!(
        repo.create_refund(
            &ctx,
            &intent_id,
            "rw-conc-a",
            "hca",
            Money::new(30_000, Currency::Inr).expect("money"),
            "part_a",
            2,
        ),
        repo.create_refund(
            &ctx,
            &intent_id,
            "rw-conc-b",
            "hcb",
            Money::new(30_000, Currency::Inr).expect("money"),
            "part_b",
            2,
        ),
    );
    let ref_a_id = extract_json_str(&c_a.expect("conc a").raw_json, "id");
    let _ref_b_id = extract_json_str(&c_b.expect("conc b").raw_json, "id");
    let ref_a_uuid = Uuid::parse_str(&ref_a_id).expect("uuid");
    assert!(
        repo.create_refund(
            &ctx,
            &intent_id,
            "rw-conc-over",
            "hco",
            Money::new(1_000, Currency::Inr).expect("money"),
            "over",
            5,
        )
        .await
        .is_err()
    );

    // 5. Interrupted send recovery (SUBMITTING + send_started=true) -> UNKNOWN without re-submitting
    let c_sub = repo
        .claim_next_refund_orchestration_job(&ctx, "rw-crash-1", 30, &load_cfg)
        .await
        .expect("claim")
        .expect("job");
    let domain::payment::refund::RefundSubmission::Send { before_send, .. } =
        begin_refund_submission(
            c_sub.view(),
            c_sub.lease.fence,
            c_sub.lease,
            c_sub.now_sec,
            domain::Uuid::from_bytes([0xcdu8; 16]),
        )
        .expect("sub")
    else {
        panic!("expected Send");
    };
    repo.execute_refund_commit(
        &ctx,
        &before_send,
        &load_cfg,
        |_| unreachable!(),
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

    let mut tx_e2 = begin_scoped_tx(&pool, &ctx).await.expect("tx_e2");
    sqlx::query(
        "UPDATE app.refund_jobs SET lease_expires_at = now() - interval '5 seconds' WHERE id = $1",
    )
    .bind(c_sub.job_id)
    .execute(&mut *tx_e2)
    .await
    .expect("expire");
    tx_e2.commit().await.expect("commit");

    // Duplicate credit ID (reusing ref_credit_id from first refund) triggers CreditAlreadyClaimed review!
    let worker_rec = RefundWorker::new(
        repo.clone(),
        MockRefundProvider {
            initiate_calls: AtomicUsize::new(0),
        },
        MockRefundInquiryTransport {
            payload: Mutex::new(Ok(b"valid-refund-inquiry".to_vec())),
        },
        TestRefundAuth {
            credit_id: ref_credit_id,
            amount_minor: 30_000,
        },
        MockLedger {
            calls: AtomicUsize::new(0),
        },
        MockOutbox {
            fail: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        },
        RefundWorkerConfig {
            worker_id: "rw-crash-2".to_owned(),
            lease_seconds: 30,
            inquiry_initial_delay_secs: 1,
            inquiry_max_delay_secs: 5,
            inquiry_max_attempts: 3,
            inquiry_max_age_secs: 300,
            inquiry_max_future_skew_secs: 30,
            load: load_cfg,
        },
    );
    assert!(matches!(
        worker_rec
            .run_once(&ctx)
            .await
            .expect("recover without resubmit"),
        RefundRunOutcome::Executed {
            kind: RefundJobKind::Submit,
            ..
        }
    ));
    assert_eq!(
        repo.get_refund(&ctx, &ref_a_id).await.expect("get").status,
        "UNKNOWN"
    );

    // Next inquiry on ref_a sees duplicate claim -> holds refunds without double-posting!
    let mut tx_due = begin_scoped_tx(&pool, &ctx).await.expect("tx_due");
    sqlx::query(
        "UPDATE app.refund_jobs SET next_run_at = now() - interval '10 seconds'
         WHERE refund_id = $1 AND job_kind = 'INQUIRY'",
    )
    .bind(ref_a_uuid)
    .execute(&mut *tx_due)
    .await
    .expect("due");
    tx_due.commit().await.expect("commit");

    assert!(matches!(
        worker_rec.run_once(&ctx).await.expect("dup claim review"),
        RefundRunOutcome::Executed {
            kind: RefundJobKind::Inquiry,
            ..
        }
    ));
    let mut tx_chk = begin_scoped_tx(&pool, &ctx).await.expect("tx_chk");
    let rev: Option<String> =
        sqlx::query_scalar("SELECT review_reason FROM app.refunds WHERE id = $1")
            .bind(ref_a_uuid)
            .fetch_one(&mut *tx_chk)
            .await
            .expect("rev");
    tx_chk.commit().await.expect("commit");
    assert_eq!(rev.as_deref(), Some("CREDIT_ALREADY_CLAIMED"));
}
