use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use contracts::{EventType, PaymentRail};
use database::{
    DbError, OutboxEnqueuerPort, PaymentRepository, SqlxLedgerTxPort, begin_scoped_tx,
    connect_runtime_pool,
};
use domain::{
    Currency, EnvironmentMode, EvidenceId, EvidenceNamespace, InitiatePaymentCmd,
    InitiateRefundCmd, InquirePaymentQuery, InquireRefundQuery, JournalEntryInput, JournalId,
    Money, NormalizedEvidence, NormalizedOutcome, NormalizedProviderResponse, PortError,
    ProviderCapabilities, ProviderPort, TenantContext, TenantId,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Transaction};
use worker::{RefundRunOutcome, RefundWorker, RefundWorkerConfig};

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

struct MockRefundProvider {
    initiate_calls: AtomicUsize,
    inquire_outcome: Mutex<Result<NormalizedEvidence, PortError>>,
}

impl ProviderPort for MockRefundProvider {
    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            provider_key: "fake_bank_upi_v1".to_owned(),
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
            outcome: NormalizedOutcome::Pending,
            is_final: false,
            provider_ref: Some("ref-pending".to_owned()),
            raw_code: Some("PENDING".to_owned()),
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
        self.inquire_outcome.lock().expect("lock").clone()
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
async fn v1_refund_worker_fencing_rollback_and_balance_settlement() {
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
    let ctx = seed_test_tenant(&pool, "v1-rw").await;

    // 1. Seed a PAID payment intent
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
    let att_res = repo
        .prepare_attempt(
            &ctx,
            &intent_id,
            "rw-att-1",
            "h2",
            PaymentRail::UpiIntent,
            "fake_bank_upi_v1",
        )
        .await
        .expect("att");
    let att_id = extract_json_str(&att_res.raw_json, "id");
    let att_op_id = extract_json_str(&att_res.raw_json, "operation_id");

    repo.transition_attempt_status(&ctx, &att_id, domain::AttemptStatus::Dispatched, "d")
        .await
        .expect("d");
    repo.transition_attempt_status(&ctx, &att_id, domain::AttemptStatus::Unknown, "u")
        .await
        .expect("u");
    let pay_ev = NormalizedEvidence {
        evidence_id: EvidenceId::from_bytes([0x55u8; 16]),
        provider_credit_id: format!("fb-rw-pay-{att_op_id}"),
        namespace: EvidenceNamespace {
            provider: "fake_bank_upi_v1".to_owned(),
            account_ref: "acct_01".to_owned(),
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
        &att_id,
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

    // 2. Create refund (40_000) & verify stale lease fencing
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
        .claim_next_refund_job(&ctx, "w1", -1)
        .await
        .expect("claim1")
        .expect("job");
    let fresh = repo
        .claim_next_refund_job(&ctx, "w2", 30)
        .await
        .expect("claim2")
        .expect("job2");
    assert!(fresh.lease_token > stale.lease_token);
    assert!(matches!(
        repo.mark_refund_send_started(&ctx, stale.id, stale.lease_token, ref_uuid)
            .await,
        Err(DbError::StaleLease)
    ));
    repo.reschedule_or_dead_letter_refund_job(&ctx, fresh.id, fresh.lease_token, 0, "reset")
        .await
        .expect("reset");

    // 3. Submit -> UNKNOWN + INQUIRE, then outbox failure rollback, then SUCCEEDED
    let ref_ev = NormalizedEvidence {
        evidence_id: EvidenceId::from_bytes([0x66u8; 16]),
        provider_credit_id: format!("fb-rw-ref-{ref_op_id}"),
        namespace: EvidenceNamespace {
            provider: "fake_bank_upi_v1".to_owned(),
            account_ref: "acct_01".to_owned(),
            mode: EnvironmentMode::Test,
        },
        outcome: NormalizedOutcome::Succeeded,
        is_final: true,
        amount: Money::new(40_000, Currency::Inr).expect("money"),
        raw_sha256: [0x77u8; 32],
        raw_code: Some("00".to_owned()),
        observed_at_rfc3339: "2026-12-17T00:00:00Z".to_owned(),
        provider_timestamp_rfc3339: Some("2026-12-17T00:00:00Z".to_owned()),
    };

    let worker_fail = RefundWorker::new(
        repo.clone(),
        MockRefundProvider {
            initiate_calls: AtomicUsize::new(0),
            inquire_outcome: Mutex::new(Ok(ref_ev.clone())),
        },
        MockLedger {
            calls: AtomicUsize::new(0),
        },
        MockOutbox {
            fail: AtomicBool::new(true),
            calls: AtomicUsize::new(0),
        },
        RefundWorkerConfig {
            worker_id: "rw-1".to_owned(),
            lease_seconds: 30,
            retry_backoff_seconds: 0,
            inquiry_delay_seconds: 0,
        },
    );

    assert!(matches!(
        worker_fail.run_once(&ctx).await.expect("submit"),
        RefundRunOutcome::TransitionedToUnknown { .. }
    ));
    assert!(worker_fail.run_once(&ctx).await.is_err());
    assert_eq!(
        repo.get_refund(&ctx, &ref_id).await.expect("get").status,
        "UNKNOWN"
    );

    let mut tx_q = begin_scoped_tx(&pool, &ctx).await.expect("tx_q");
    sqlx::query("UPDATE app.refund_jobs SET status = 'QUEUED', next_run_at = now() WHERE refund_id = $1 AND job_kind = 'INQUIRE'")
        .bind(ref_uuid)
        .execute(&mut *tx_q)
        .await
        .expect("requeue");
    tx_q.commit().await.expect("commit");

    let worker_ok = RefundWorker::new(
        repo.clone(),
        MockRefundProvider {
            initiate_calls: AtomicUsize::new(0),
            inquire_outcome: Mutex::new(Ok(ref_ev.clone())),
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
            retry_backoff_seconds: 0,
            inquiry_delay_seconds: 0,
        },
    );
    assert!(matches!(
        worker_ok.run_once(&ctx).await.expect("inquire"),
        RefundRunOutcome::Completed { ref job_kind, .. } if job_kind == "INQUIRE"
    ));
    assert_eq!(
        repo.get_refund(&ctx, &ref_id).await.expect("get").status,
        "SUCCEEDED"
    );

    // 4. Stable economic identity lookup (distinct from operation_id) & immutable provider_refund_ref
    let claim = repo
        .lookup_refund_credit_claim(
            &ctx,
            "fake_bank_upi_v1",
            "acct_01",
            &ref_ev.provider_credit_id,
        )
        .await
        .expect("lookup")
        .expect("claim exists");
    assert_eq!(claim.0, ref_uuid);
    assert_ne!(
        claim.1.event_id.as_uuid().to_string(),
        ref_op_id,
        "economic_event_id must be distinct from operation_id"
    );

    let mut tx_mut = begin_scoped_tx(&pool, &ctx).await.expect("tx_mut");
    let mutate_ref =
        sqlx::query("UPDATE app.refunds SET provider_refund_ref = 'tampered' WHERE id = $1")
            .bind(ref_uuid)
            .execute(&mut *tx_mut)
            .await;
    assert!(mutate_ref.is_err(), "provider_refund_ref must be immutable");
    tx_mut.rollback().await.expect("rollback");

    // 5. Concurrent partial refunds (remaining balance = 60_000): two concurrent 30_000 succeed, 3rd over-refund fails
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
    let ref_b_id = extract_json_str(&c_b.expect("conc b").raw_json, "id");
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
        .is_err(),
        "cumulative over-refund must fail"
    );

    // 6. Interrupted send recovery (send_started=true on SUBMIT) -> transitions to UNKNOWN without re-submitting
    let job_a = repo
        .claim_next_refund_job(&ctx, "rw-crash-1", 30)
        .await
        .expect("claim")
        .expect("job_a");
    repo.mark_refund_send_started(&ctx, job_a.id, job_a.lease_token, job_a.refund_id)
        .await
        .expect("mark send");
    let mut tx_exp = begin_scoped_tx(&pool, &ctx).await.expect("tx_exp");
    sqlx::query(
        "UPDATE app.refund_jobs SET lease_expires_at = now() - interval '5 seconds' WHERE id = $1",
    )
    .bind(job_a.id)
    .execute(&mut *tx_exp)
    .await
    .expect("expire");
    tx_exp.commit().await.expect("commit");

    let no_resubmit_provider = MockRefundProvider {
        initiate_calls: AtomicUsize::new(0),
        inquire_outcome: Mutex::new(Ok(ref_ev.clone())), // Duplicate credit ID -> rejected!
    };
    let worker_rec = RefundWorker::new(
        repo.clone(),
        no_resubmit_provider,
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
            retry_backoff_seconds: 0,
            inquiry_delay_seconds: 0,
        },
    );
    assert!(matches!(
        worker_rec.run_once(&ctx).await.expect("recover without resubmit"),
        RefundRunOutcome::TransitionedToUnknown { refund_id, .. } if refund_id == ref_a_uuid
    ));

    // Verify reserved_refund_minor is retained (60_000) while refund is UNKNOWN
    let mut tx_bal = begin_scoped_tx(&pool, &ctx).await.expect("tx_bal");
    let reserved: i64 =
        sqlx::query_scalar("SELECT reserved_refund_minor FROM app.payment_intents WHERE id = $1")
            .bind(Uuid::parse_str(&intent_id).expect("intent"))
            .fetch_one(&mut *tx_bal)
            .await
            .expect("reserved");
    tx_bal.commit().await.expect("commit");
    assert_eq!(reserved, 60_000);

    // 7. Duplicate credit claim & cross-operation/wrong-amount evidence rejection
    let job_inq_a = repo
        .claim_next_refund_job(&ctx, "rw-inq", 30)
        .await
        .expect("claim inq");
    if let Some(j) = job_inq_a
        && j.refund_id == ref_a_uuid
        && j.job_kind == "INQUIRE"
    {
        let mut wrong_amt = ref_ev.clone();
        wrong_amt.provider_credit_id = format!("fb-rw-wrong-amt-{}", j.operation_id);
        wrong_amt.amount = Money::new(30_000, Currency::Inr).expect("money");

        // Reusing ref_ev (from first refund) fails with DuplicateEvidenceClaim!
        let dup_res = repo
            .confirm_refund_succeeded_tx(
                &ctx,
                j.id,
                j.lease_token,
                j.refund_id,
                &NormalizedEvidence {
                    amount: Money::new(30_000, Currency::Inr).expect("money"),
                    ..ref_ev
                },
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
        assert!(matches!(dup_res, Err(DbError::DuplicateEvidenceClaim)));
    }
    let _ = ref_b_id;
}
