//! Focused PostgreSQL integration tests for the `Test`-mode D04 template ledger adapter
//! (`D04SandboxLedgerService` + `SqlxLedgerRepository`).

use database::{
    D04SandboxLedgerService, SqlxLedgerRepository, SqlxLedgerTxPort, connect_runtime_pool,
};
use domain::ledger_policy::{MakerCheckerApproval, PROPOSED_D04_TEMPLATE_VERSION};
use domain::{
    Currency, EconomicEventId, EconomicEventIdentity, EconomicEventKind, EnvironmentMode,
    EvidenceId, EvidenceNamespace, JournalDirection, JournalEntryInput, JournalId,
    JournalLineInput, Money, NormalizedEvidence, NormalizedOutcome, PortError, TenantContext,
    TenantId, Uuid as DomainUuid,
};
use sqlx::types::Uuid;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::sync::Arc;
use tokio::sync::Barrier;

fn require_db_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping d04_sandbox_ledger_pg DB test");
            None
        }
    }
}

async fn begin_scoped_tx_static(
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

fn verified_evidence(
    mode: EnvironmentMode,
    outcome: NormalizedOutcome,
    is_final: bool,
    amount_minor: i64,
    tag: u8,
) -> NormalizedEvidence {
    NormalizedEvidence {
        evidence_id: EvidenceId::from_bytes([tag; 16]),
        provider_credit_id: format!("prov_cr_{tag}"),
        namespace: EvidenceNamespace {
            provider: "fake-one".to_owned(),
            account_ref: "acct-sim-1".to_owned(),
            mode,
        },
        outcome,
        is_final,
        amount: Money::inr(amount_minor).expect("money"),
        raw_sha256: [tag; 32],
        raw_code: Some("succeeded".to_owned()),
        provider_timestamp_rfc3339: Some("2026-12-28T00:00:00Z".to_owned()),
        observed_at_rfc3339: "2026-12-28T00:00:01Z".to_owned(),
    }
}

fn ev_id(ctx: &TenantContext, kind: EconomicEventKind, tag: u8) -> EconomicEventIdentity {
    EconomicEventIdentity {
        event_id: EconomicEventId::from_bytes([tag; 16]),
        tenant_id: ctx.tenant_id(),
        mode: ctx.mode(),
        kind,
        template_version: PROPOSED_D04_TEMPLATE_VERSION,
    }
}

#[tokio::test]
async fn d04_sandbox_ledger_posts_balanced_templates_and_enforces_invariants() {
    let Some(db_url) = require_db_url() else {
        return;
    };
    let pool = connect_runtime_pool(&db_url).await.expect("runtime pool");
    let ctx = seed_test_tenant(&pool, "d04-a").await;
    let other_ctx = seed_test_tenant(&pool, "d04-b").await;
    let live_ctx = TenantContext::new(ctx.tenant_id(), EnvironmentMode::Live);
    let svc = D04SandboxLedgerService::new();

    // 1. Provision book + 10 D04 accounts idempotently; reject Live mode.
    let (book_id, accounts) = {
        let mut tx = begin_scoped_tx_static(&pool, &ctx).await.expect("tx prov");
        assert!(matches!(
            svc.provision_sandbox_book_accounts_in_tx(
                &mut tx,
                &live_ctx,
                "live-book",
                Currency::Inr
            )
            .await,
            Err(PortError::Validation(_))
        ));
        let res = svc
            .provision_sandbox_book_accounts_in_tx(&mut tx, &ctx, "d04-inr", Currency::Inr)
            .await
            .expect("provision");
        let res2 = svc
            .provision_sandbox_book_accounts_in_tx(&mut tx, &ctx, "d04-inr", Currency::Inr)
            .await
            .expect("idempotent provision");
        assert_eq!(res.0, res2.0);
        assert_eq!(res.1, res2.1);
        tx.commit().await.expect("commit prov");
        res
    };

    // 2. Unverified / Pending / Unknown / Live evidence & wrong source_event fail closed.
    {
        let mut tx = begin_scoped_tx_static(&pool, &ctx).await.expect("tx neg");
        let jid = JournalId::from_bytes([0x01; 16]);
        let good_src = ev_id(&ctx, EconomicEventKind::PaymentCaptured, 0x01);
        for bad_ev in [
            verified_evidence(
                EnvironmentMode::Test,
                NormalizedOutcome::Pending,
                false,
                10_000,
                1,
            ),
            verified_evidence(
                EnvironmentMode::Test,
                NormalizedOutcome::Unknown,
                false,
                10_000,
                2,
            ),
            verified_evidence(
                EnvironmentMode::Test,
                NormalizedOutcome::Succeeded,
                false,
                10_000,
                3,
            ),
            verified_evidence(
                EnvironmentMode::Live,
                NormalizedOutcome::Succeeded,
                true,
                10_000,
                4,
            ),
        ] {
            assert!(matches!(
                svc.post_sandbox_capture_template_in_tx(
                    &mut tx, &ctx, &bad_ev, &accounts, jid, good_src, None, None
                )
                .await,
                Err(PortError::Validation(_))
            ));
        }
        let ok_ev = verified_evidence(
            EnvironmentMode::Test,
            NormalizedOutcome::Succeeded,
            true,
            10_000,
            5,
        );
        let wrong_kind = ev_id(&ctx, EconomicEventKind::RefundSucceeded, 0x02);
        let wrong_tenant = ev_id(&other_ctx, EconomicEventKind::PaymentCaptured, 0x03);
        let mut wrong_ver = good_src;
        wrong_ver.template_version = 99;
        for bad_src in [wrong_kind, wrong_tenant, wrong_ver] {
            assert!(matches!(
                svc.post_sandbox_capture_template_in_tx(
                    &mut tx, &ctx, &ok_ev, &accounts, jid, bad_src, None, None
                )
                .await,
                Err(PortError::Validation(_))
            ));
        }
        tx.rollback().await.expect("rb neg");
    }

    // 3. Capture template (with fee + tax), idempotent replay, and conflict rejection.
    let cap_ev = verified_evidence(
        EnvironmentMode::Test,
        NormalizedOutcome::Succeeded,
        true,
        100_000,
        0x10,
    );
    let cap_jid = JournalId::from_bytes([0x21; 16]);
    let cap_src = ev_id(&ctx, EconomicEventKind::PaymentCaptured, 0x31);
    let fee = Some(Money::inr(2_000).expect("fee"));
    let tax = Some(Money::inr(360).expect("tax"));
    {
        let mut tx = begin_scoped_tx_static(&pool, &ctx).await.expect("tx cap");
        let posted = svc
            .post_sandbox_capture_template_in_tx(
                &mut tx, &ctx, &cap_ev, &accounts, cap_jid, cap_src, fee, tax,
            )
            .await
            .expect("post capture");
        assert_eq!(posted, cap_jid);

        // Idempotent replay returns same JournalId.
        let replay = svc
            .post_sandbox_capture_template_in_tx(
                &mut tx,
                &ctx,
                &cap_ev,
                &accounts,
                JournalId::from_bytes([0x99; 16]),
                cap_src,
                fee,
                tax,
            )
            .await
            .expect("replay capture");
        assert_eq!(replay, cap_jid);

        // Conflicting lines with same event_id rejected.
        assert!(matches!(
            svc.post_sandbox_capture_template_in_tx(
                &mut tx,
                &ctx,
                &cap_ev,
                &accounts,
                JournalId::from_bytes([0x98; 16]),
                cap_src,
                None,
                None,
            )
            .await,
            Err(PortError::Conflict(_))
        ));
        tx.commit().await.expect("commit cap");
    }

    // 4. Refund template and settlement template.
    {
        let mut tx = begin_scoped_tx_static(&pool, &ctx)
            .await
            .expect("tx ref+set");
        let ref_ev = verified_evidence(
            EnvironmentMode::Test,
            NormalizedOutcome::Succeeded,
            true,
            25_000,
            0x11,
        );
        svc.post_sandbox_refund_template_in_tx(
            &mut tx,
            &ctx,
            &ref_ev,
            &accounts,
            JournalId::from_bytes([0x22; 16]),
            ev_id(&ctx, EconomicEventKind::RefundSucceeded, 0x32),
        )
        .await
        .expect("post refund");

        let set_ev = verified_evidence(
            EnvironmentMode::Test,
            NormalizedOutcome::Succeeded,
            true,
            72_640,
            0x12,
        );
        svc.post_sandbox_settlement_template_in_tx(
            &mut tx,
            &ctx,
            &set_ev,
            &accounts,
            JournalId::from_bytes([0x23; 16]),
            ev_id(&ctx, EconomicEventKind::SettlementPaidOut, 0x33),
        )
        .await
        .expect("post settlement");
        tx.commit().await.expect("commit ref+set");
    }

    // 5. Transaction rollback leaves zero committed rows.
    {
        let mut tx = begin_scoped_tx_static(&pool, &ctx).await.expect("tx rb");
        let rb_ev = verified_evidence(
            EnvironmentMode::Test,
            NormalizedOutcome::Succeeded,
            true,
            5_000,
            0x13,
        );
        svc.post_sandbox_refund_template_in_tx(
            &mut tx,
            &ctx,
            &rb_ev,
            &accounts,
            JournalId::from_bytes([0x26; 16]),
            ev_id(&ctx, EconomicEventKind::RefundSucceeded, 0x36),
        )
        .await
        .expect("post before rb");
        tx.rollback().await.expect("rollback");
    }

    // 6. LED-05 Reversal linkage: invalid approvals/self/cross-tenant rejected, valid full
    // reversal reads persisted lines, replays idempotently, rejects different-event duplicates
    // (including concurrent race), and prohibits reversal-of-reversal.
    let maker_id = DomainUuid::from_bytes([0xa1; 16]);
    let checker_id = DomainUuid::from_bytes([0xa2; 16]);
    let rev_jid = JournalId::from_bytes([0x27; 16]);
    let rev_src = ev_id(&ctx, EconomicEventKind::AdjustmentPosted, 0x37);
    {
        let mut tx = begin_scoped_tx_static(&pool, &ctx).await.expect("tx rev");
        // Nil actor and oversize evidence_ref rejected
        let nil_actor = MakerCheckerApproval {
            maker_id: DomainUuid::from_bytes([0_u8; 16]),
            checker_id,
            linked_journal_id: cap_jid,
            evidence_ref: "chg-1".to_owned(),
        };
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(&mut tx, &ctx, rev_src, rev_jid, &nil_actor)
                .await,
            Err(PortError::Validation(_))
        ));
        let oversize_ref = MakerCheckerApproval {
            maker_id,
            checker_id,
            linked_journal_id: cap_jid,
            evidence_ref: format!("{}x", " ".repeat(256)),
        };
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(&mut tx, &ctx, rev_src, rev_jid, &oversize_ref)
                .await,
            Err(PortError::Validation(_))
        ));

        // Same-actor maker == checker rejected
        let same_actor = MakerCheckerApproval {
            maker_id,
            checker_id: maker_id,
            linked_journal_id: cap_jid,
            evidence_ref: "chg-1".to_owned(),
        };
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(&mut tx, &ctx, rev_src, rev_jid, &same_actor)
                .await,
            Err(PortError::Validation(_))
        ));

        // Self-reversal rejected
        let valid_approval = MakerCheckerApproval {
            maker_id,
            checker_id,
            linked_journal_id: cap_jid,
            evidence_ref: "chg-1".to_owned(),
        };
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(&mut tx, &ctx, rev_src, cap_jid, &valid_approval)
                .await,
            Err(PortError::Validation(_))
        ));

        // Nonexistent original journal rejected
        let missing_rev = MakerCheckerApproval {
            maker_id,
            checker_id,
            linked_journal_id: JournalId::from_bytes([0xee; 16]),
            evidence_ref: "chg-1".to_owned(),
        };
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(&mut tx, &ctx, rev_src, rev_jid, &missing_rev)
                .await,
            Err(PortError::Validation(_))
        ));

        // Valid reversal succeeds using persisted lines of cap_jid
        let posted_rev = svc
            .post_sandbox_reversal_in_tx(&mut tx, &ctx, rev_src, rev_jid, &valid_approval)
            .await
            .expect("post reversal");
        assert_eq!(posted_rev, rev_jid);

        // Identical same-event replay returns rev_jid
        let replay_rev = svc
            .post_sandbox_reversal_in_tx(
                &mut tx,
                &ctx,
                rev_src,
                JournalId::from_bytes([0x97; 16]),
                &valid_approval,
            )
            .await
            .expect("replay reversal");
        assert_eq!(replay_rev, rev_jid);

        // Conflicting same-event replay (different evidence_ref) -> Conflict
        let conflict_approval = MakerCheckerApproval {
            maker_id,
            checker_id,
            linked_journal_id: cap_jid,
            evidence_ref: "chg-other".to_owned(),
        };
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(&mut tx, &ctx, rev_src, rev_jid, &conflict_approval)
                .await,
            Err(PortError::Conflict(_))
        ));

        tx.commit().await.expect("commit rev");
    }

    // Separate transactions for DB-level duplicate-reversal Conflict and reversal-of-reversal Validation.
    {
        let valid_approval = MakerCheckerApproval {
            maker_id,
            checker_id,
            linked_journal_id: cap_jid,
            evidence_ref: "chg-1".to_owned(),
        };
        let mut tx_dup = begin_scoped_tx_static(&pool, &ctx)
            .await
            .expect("tx dup rev");
        let second_rev_src = ev_id(&ctx, EconomicEventKind::AdjustmentPosted, 0x38);
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(
                &mut tx_dup,
                &ctx,
                second_rev_src,
                JournalId::from_bytes([0x28; 16]),
                &valid_approval,
            )
            .await,
            Err(PortError::Conflict(_))
        ));
        tx_dup.rollback().await.expect("rb dup rev");

        let mut tx_ror = begin_scoped_tx_static(&pool, &ctx).await.expect("tx ror");
        let rev_of_rev = MakerCheckerApproval {
            maker_id,
            checker_id,
            linked_journal_id: rev_jid,
            evidence_ref: "chg-2".to_owned(),
        };
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(
                &mut tx_ror,
                &ctx,
                ev_id(&ctx, EconomicEventKind::AdjustmentPosted, 0x39),
                JournalId::from_bytes([0x29; 16]),
                &rev_of_rev,
            )
            .await,
            Err(PortError::Validation(_))
        ));
        tx_ror.rollback().await.expect("rb ror");
    }

    // 6b. Same-tx original rejected (repo + direct SQL), direct balanced-but-wrong reversal
    // rejected at commit without consuming unique slot, duplicate-line multiset inverse, and
    // direct DB duplicate/reversal-of-reversal rejections.
    {
        // Same-tx uncommitted original rejected in repo and direct SQL
        let mut tx_same = begin_scoped_tx_static(&pool, &ctx).await.expect("tx same");
        let same_orig_jid = JournalId::from_bytes([0x61; 16]);
        let same_orig_ev = ev_id(&ctx, EconomicEventKind::RefundSucceeded, 0x61);
        svc.post_sandbox_refund_template_in_tx(
            &mut tx_same,
            &ctx,
            &verified_evidence(
                EnvironmentMode::Test,
                NormalizedOutcome::Succeeded,
                true,
                10_000,
                0x61,
            ),
            &accounts,
            same_orig_jid,
            same_orig_ev,
        )
        .await
        .expect("post same-tx orig");
        let same_app = MakerCheckerApproval {
            maker_id,
            checker_id,
            linked_journal_id: same_orig_jid,
            evidence_ref: "same-tx".to_owned(),
        };
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(
                &mut tx_same,
                &ctx,
                ev_id(&ctx, EconomicEventKind::AdjustmentPosted, 0x62),
                JournalId::from_bytes([0x62; 16]),
                &same_app,
            )
            .await,
            Err(PortError::Validation(_))
        ));
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let same_sql_err = sqlx::query(
            "INSERT INTO app.ledger_journals
               (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version,
                canonical_fingerprint, reversal_of_journal_id, reversal_maker_id,
                reversal_checker_id, reversal_evidence_ref)
             VALUES ($1, $2, 'test', $3, 'INR', $4, 'adjustment_posted', 1, 'fp-same', $5, $6, $7, 'same-sql')",
        )
        .bind(Uuid::from_bytes([0x63; 16]))
        .bind(tenant_uuid)
        .bind(book_id)
        .bind(Uuid::from_bytes([0x63; 16]))
        .bind(Uuid::from_bytes(*same_orig_jid.as_uuid().as_bytes()))
        .bind(Uuid::from_bytes(*maker_id.as_bytes()))
        .bind(Uuid::from_bytes(*checker_id.as_bytes()))
        .execute(&mut *tx_same)
        .await
        .expect_err("direct SQL same-tx original must fail");
        assert_eq!(
            same_sql_err
                .as_database_error()
                .and_then(|d| d.code())
                .as_deref(),
            Some("23514")
        );
        tx_same.rollback().await.expect("rb same");

        // Duplicate-line original committed first, then wrong balanced/multiplicity reversal
        // rejected at commit without consuming slot, then valid multiset reversal succeeds.
        let dup_orig_jid = JournalId::from_bytes([0x71; 16]);
        let ledger_repo = SqlxLedgerRepository;
        let dup_entry = JournalEntryInput {
            journal_id: dup_orig_jid,
            tenant: ctx,
            source_event: ev_id(&ctx, EconomicEventKind::PaymentCaptured, 0x71),
            lines: vec![
                JournalLineInput {
                    account_id: accounts.provider_receivable,
                    direction: JournalDirection::Debit,
                    amount: Money::inr(500).expect("500"),
                },
                JournalLineInput {
                    account_id: accounts.provider_receivable,
                    direction: JournalDirection::Debit,
                    amount: Money::inr(500).expect("500"),
                },
                JournalLineInput {
                    account_id: accounts.customer_collection_clearing,
                    direction: JournalDirection::Credit,
                    amount: Money::inr(1_000).expect("1000"),
                },
            ],
        };
        {
            let mut tx_orig = begin_scoped_tx_static(&pool, &ctx)
                .await
                .expect("tx dup orig");
            ledger_repo
                .post_journal_in_tx(&mut tx_orig, dup_entry)
                .await
                .expect("post dup-line orig");
            tx_orig.commit().await.expect("commit dup-line orig");
        }

        // Direct SQL balanced-but-wrong reversal (different account / wrong multiplicity) fails at commit
        {
            let mut tx_bad = begin_scoped_tx_static(&pool, &ctx)
                .await
                .expect("tx bad inv");
            let bad_rev_id = Uuid::from_bytes([0x72; 16]);
            sqlx::query(
                "INSERT INTO app.ledger_journals
                   (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version,
                    canonical_fingerprint, reversal_of_journal_id, reversal_maker_id,
                    reversal_checker_id, reversal_evidence_ref)
                 VALUES ($1, $2, 'test', $3, 'INR', $4, 'adjustment_posted', 1, 'fp-bad', $5, $6, $7, 'bad-inv')",
            )
            .bind(bad_rev_id)
            .bind(tenant_uuid)
            .bind(book_id)
            .bind(Uuid::from_bytes([0x72; 16]))
            .bind(Uuid::from_bytes(*dup_orig_jid.as_uuid().as_bytes()))
            .bind(Uuid::from_bytes(*maker_id.as_bytes()))
            .bind(Uuid::from_bytes(*checker_id.as_bytes()))
            .execute(&mut *tx_bad)
            .await
            .expect("insert bad rev header");

            // Balanced 1000 DEBIT / 500+500 CREDIT, but wrong multiplicity (rounding instead of second provider_receivable)
            for (acct, dir, amt) in [
                (accounts.customer_collection_clearing, "DEBIT", 1_000_i64),
                (accounts.provider_receivable, "CREDIT", 500_i64),
                (accounts.rounding, "CREDIT", 500_i64),
            ] {
                sqlx::query(
                    "INSERT INTO app.ledger_lines
                       (journal_id, tenant_id, mode, book_id, currency, account_id, direction, amount_minor)
                     VALUES ($1, $2, 'test', $3, 'INR', $4, $5, $6)",
                )
                .bind(bad_rev_id)
                .bind(tenant_uuid)
                .bind(book_id)
                .bind(Uuid::from_bytes(*acct.as_uuid().as_bytes()))
                .bind(dir)
                .bind(amt)
                .execute(&mut *tx_bad)
                .await
                .expect("insert bad rev line");
            }
            assert!(tx_bad.commit().await.is_err());
        }

        // Valid reversal of duplicate-line original succeeds (slot not consumed by rolled-back bad commit)
        let dup_rev_jid = JournalId::from_bytes([0x73; 16]);
        {
            let mut tx_ok = begin_scoped_tx_static(&pool, &ctx)
                .await
                .expect("tx ok dup");
            let ok_app = MakerCheckerApproval {
                maker_id,
                checker_id,
                linked_journal_id: dup_orig_jid,
                evidence_ref: "dup-ok".to_owned(),
            };
            svc.post_sandbox_reversal_in_tx(
                &mut tx_ok,
                &ctx,
                ev_id(&ctx, EconomicEventKind::AdjustmentPosted, 0x73),
                dup_rev_jid,
                &ok_app,
            )
            .await
            .expect("valid multiset reversal");
            tx_ok.commit().await.expect("commit multiset reversal");
        }

        // Direct SQL duplicate reversal (23505) and reversal-of-reversal (23514) rejected
        {
            let mut tx_db_dup = begin_scoped_tx_static(&pool, &ctx)
                .await
                .expect("tx db dup");
            let dup_err = sqlx::query(
                "INSERT INTO app.ledger_journals
                   (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version,
                    canonical_fingerprint, reversal_of_journal_id, reversal_maker_id,
                    reversal_checker_id, reversal_evidence_ref)
                 VALUES ($1, $2, 'test', $3, 'INR', $4, 'adjustment_posted', 1, 'fp-dup', $5, $6, $7, 'db-dup')",
            )
            .bind(Uuid::from_bytes([0x74; 16]))
            .bind(tenant_uuid)
            .bind(book_id)
            .bind(Uuid::from_bytes([0x74; 16]))
            .bind(Uuid::from_bytes(*dup_orig_jid.as_uuid().as_bytes()))
            .bind(Uuid::from_bytes(*maker_id.as_bytes()))
            .bind(Uuid::from_bytes(*checker_id.as_bytes()))
            .execute(&mut *tx_db_dup)
            .await
            .expect_err("direct DB duplicate reversal must fail");
            assert_eq!(
                dup_err
                    .as_database_error()
                    .and_then(|d| d.code())
                    .as_deref(),
                Some("23505")
            );
            tx_db_dup.rollback().await.expect("rb db dup");

            let mut tx_db_ror = begin_scoped_tx_static(&pool, &ctx)
                .await
                .expect("tx db ror");
            let ror_err = sqlx::query(
                "INSERT INTO app.ledger_journals
                   (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version,
                    canonical_fingerprint, reversal_of_journal_id, reversal_maker_id,
                    reversal_checker_id, reversal_evidence_ref)
                 VALUES ($1, $2, 'test', $3, 'INR', $4, 'adjustment_posted', 1, 'fp-ror', $5, $6, $7, 'db-ror')",
            )
            .bind(Uuid::from_bytes([0x75; 16]))
            .bind(tenant_uuid)
            .bind(book_id)
            .bind(Uuid::from_bytes([0x75; 16]))
            .bind(Uuid::from_bytes(*dup_rev_jid.as_uuid().as_bytes()))
            .bind(Uuid::from_bytes(*maker_id.as_bytes()))
            .bind(Uuid::from_bytes(*checker_id.as_bytes()))
            .execute(&mut *tx_db_ror)
            .await
            .expect_err("direct DB reversal-of-reversal must fail");
            assert_eq!(
                ror_err
                    .as_database_error()
                    .and_then(|d| d.code())
                    .as_deref(),
                Some("23514")
            );
            tx_db_ror.rollback().await.expect("rb db ror");
        }
    }

    // 6c. Premature SET CONSTRAINTS ALL IMMEDIATE followed by extra balanced lines in same tx
    // still fails closed; caller-supplied created_txid rejected; padded oversize DB ref rejected.
    {
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let extra_orig_jid = JournalId::from_bytes([0x81; 16]);
        let ledger_repo = SqlxLedgerRepository;
        let extra_entry = JournalEntryInput {
            journal_id: extra_orig_jid,
            tenant: ctx,
            source_event: ev_id(&ctx, EconomicEventKind::PaymentCaptured, 0x81),
            lines: vec![
                JournalLineInput {
                    account_id: accounts.provider_receivable,
                    direction: JournalDirection::Debit,
                    amount: Money::inr(400).expect("400"),
                },
                JournalLineInput {
                    account_id: accounts.customer_collection_clearing,
                    direction: JournalDirection::Credit,
                    amount: Money::inr(400).expect("400"),
                },
            ],
        };
        {
            let mut tx_orig = begin_scoped_tx_static(&pool, &ctx)
                .await
                .expect("tx extra orig");
            ledger_repo
                .post_journal_in_tx(&mut tx_orig, extra_entry)
                .await
                .expect("post extra orig");
            tx_orig.commit().await.expect("commit extra orig");
        }

        // Premature SET CONSTRAINTS ALL IMMEDIATE after valid reversal, then extra balanced lines
        {
            let mut tx_prem = begin_scoped_tx_static(&pool, &ctx).await.expect("tx prem");
            let prem_rev_jid = JournalId::from_bytes([0x82; 16]);
            let prem_app = MakerCheckerApproval {
                maker_id,
                checker_id,
                linked_journal_id: extra_orig_jid,
                evidence_ref: "prem-1".to_owned(),
            };
            svc.post_sandbox_reversal_in_tx(
                &mut tx_prem,
                &ctx,
                ev_id(&ctx, EconomicEventKind::AdjustmentPosted, 0x82),
                prem_rev_jid,
                &prem_app,
            )
            .await
            .expect("valid reversal before premature flush");

            sqlx::query("SET CONSTRAINTS ALL IMMEDIATE")
                .execute(&mut *tx_prem)
                .await
                .expect("premature flush passes while inverse is valid");

            let prem_uuid = Uuid::from_bytes(*prem_rev_jid.as_uuid().as_bytes());
            let first_extra = sqlx::query(
                "INSERT INTO app.ledger_lines
                   (journal_id, tenant_id, mode, book_id, currency, account_id, direction, amount_minor)
                 VALUES ($1, $2, 'test', $3, 'INR', $4, 'DEBIT', 100)",
            )
            .bind(prem_uuid)
            .bind(tenant_uuid)
            .bind(book_id)
            .bind(Uuid::from_bytes(*accounts.rounding.as_uuid().as_bytes()))
            .execute(&mut *tx_prem)
            .await;
            if first_extra.is_ok() {
                let second_extra = sqlx::query(
                    "INSERT INTO app.ledger_lines
                       (journal_id, tenant_id, mode, book_id, currency, account_id, direction, amount_minor)
                     VALUES ($1, $2, 'test', $3, 'INR', $4, 'CREDIT', 100)",
                )
                .bind(prem_uuid)
                .bind(tenant_uuid)
                .bind(book_id)
                .bind(Uuid::from_bytes(*accounts.provider_receivable.as_uuid().as_bytes()))
                .execute(&mut *tx_prem)
                .await;
                if second_extra.is_ok() {
                    assert!(tx_prem.commit().await.is_err());
                }
            }
        }

        // Caller-supplied created_txid rejected in Test mode
        {
            let mut tx_txid = begin_scoped_tx_static(&pool, &ctx).await.expect("tx txid");
            let txid_err = sqlx::query(
                "INSERT INTO app.ledger_journals
                   (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version,
                    canonical_fingerprint, created_txid)
                 VALUES ($1, $2, 'test', $3, 'INR', $4, 'payment_captured', 1, 'fp-txid', '1'::xid8)",
            )
            .bind(Uuid::from_bytes([0x83; 16]))
            .bind(tenant_uuid)
            .bind(book_id)
            .bind(Uuid::from_bytes([0x83; 16]))
            .execute(&mut *tx_txid)
            .await
            .expect_err("spoofed created_txid must fail");
            assert_eq!(
                txid_err
                    .as_database_error()
                    .and_then(|d| d.code())
                    .as_deref(),
                Some("23514")
            );
            tx_txid.rollback().await.expect("rb txid");
        }

        // Padded oversize evidence_ref (> 256 raw bytes, 1 trimmed byte) rejected in DB
        {
            let mut tx_pad = begin_scoped_tx_static(&pool, &ctx).await.expect("tx pad");
            let padded_ref = format!("{}x", " ".repeat(256));
            let pad_err = sqlx::query(
                "INSERT INTO app.ledger_journals
                   (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version,
                    canonical_fingerprint, reversal_of_journal_id, reversal_maker_id,
                    reversal_checker_id, reversal_evidence_ref)
                 VALUES ($1, $2, 'test', $3, 'INR', $4, 'adjustment_posted', 1, 'fp-pad', $5, $6, $7, $8)",
            )
            .bind(Uuid::from_bytes([0x84; 16]))
            .bind(tenant_uuid)
            .bind(book_id)
            .bind(Uuid::from_bytes([0x84; 16]))
            .bind(Uuid::from_bytes(*extra_orig_jid.as_uuid().as_bytes()))
            .bind(Uuid::from_bytes(*maker_id.as_bytes()))
            .bind(Uuid::from_bytes(*checker_id.as_bytes()))
            .bind(&padded_ref)
            .execute(&mut *tx_pad)
            .await
            .expect_err("padded oversize evidence_ref must fail");
            assert_eq!(
                pad_err
                    .as_database_error()
                    .and_then(|d| d.code())
                    .as_deref(),
                Some("23514")
            );
            tx_pad.rollback().await.expect("rb pad");
        }
    }

    // 7. Concurrent two-transaction reversal race on refund journal (0x22) with distinct event_ids:
    // exactly 1 succeeds and 1 fails with Conflict.
    {
        let refund_jid = JournalId::from_bytes([0x22; 16]);
        let barrier = Arc::new(Barrier::new(2));
        let (ra, rb) = tokio::join!(
            {
                let pool = &pool;
                let svc = &svc;
                let barrier = Arc::clone(&barrier);
                let app_a = MakerCheckerApproval {
                    maker_id,
                    checker_id,
                    linked_journal_id: refund_jid,
                    evidence_ref: "race-a".to_owned(),
                };
                async move {
                    let mut tx = begin_scoped_tx_static(pool, &ctx).await.expect("tx ra");
                    barrier.wait().await;
                    let out = svc
                        .post_sandbox_reversal_in_tx(
                            &mut tx,
                            &ctx,
                            ev_id(&ctx, EconomicEventKind::AdjustmentPosted, 0x41),
                            JournalId::from_bytes([0x51; 16]),
                            &app_a,
                        )
                        .await;
                    if out.is_ok() {
                        tx.commit().await.expect("commit ra");
                    } else {
                        tx.rollback().await.expect("rb ra");
                    }
                    out
                }
            },
            {
                let pool = &pool;
                let svc = &svc;
                let barrier = Arc::clone(&barrier);
                let app_b = MakerCheckerApproval {
                    maker_id,
                    checker_id,
                    linked_journal_id: refund_jid,
                    evidence_ref: "race-b".to_owned(),
                };
                async move {
                    let mut tx = begin_scoped_tx_static(pool, &ctx).await.expect("tx rb");
                    barrier.wait().await;
                    let out = svc
                        .post_sandbox_reversal_in_tx(
                            &mut tx,
                            &ctx,
                            ev_id(&ctx, EconomicEventKind::AdjustmentPosted, 0x42),
                            JournalId::from_bytes([0x52; 16]),
                            &app_b,
                        )
                        .await;
                    if out.is_ok() {
                        tx.commit().await.expect("commit rb");
                    } else {
                        tx.rollback().await.expect("rb rb");
                    }
                    out
                }
            }
        );
        match (ra, rb) {
            (Ok(_), Err(PortError::Conflict(_))) | (Err(PortError::Conflict(_)), Ok(_)) => {}
            other => panic!("expected 1 Ok and 1 Conflict on concurrent reversal, got {other:?}"),
        }
    }

    // 8. Verify persisted counts, reversal provenance, immutable journals/lines, and RLS.
    {
        let mut tx = begin_scoped_tx_static(&pool, &ctx).await.expect("tx chk");
        let j_count: i64 = sqlx::query_scalar("SELECT count(*) FROM app.ledger_journals")
            .fetch_one(&mut *tx)
            .await
            .expect("j_count");
        assert_eq!(j_count, 8); // cap + ref + set + rev(cap) + rev(ref) + dup_orig + rev(dup_orig) + extra_orig

        // Verify actual persisted inverse lines of rev_jid match exact flipped lines of cap_jid
        let mismatch_cnt: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM (
               (
                 SELECT account_id,
                        CASE direction WHEN 'DEBIT' THEN 'CREDIT' ELSE 'DEBIT' END AS direction,
                        amount_minor
                   FROM app.ledger_lines WHERE journal_id = $1
                 EXCEPT ALL
                 SELECT account_id, direction, amount_minor
                   FROM app.ledger_lines WHERE journal_id = $2
               )
               UNION ALL
               (
                 SELECT account_id, direction, amount_minor
                   FROM app.ledger_lines WHERE journal_id = $2
                 EXCEPT ALL
                 SELECT account_id,
                        CASE direction WHEN 'DEBIT' THEN 'CREDIT' ELSE 'DEBIT' END AS direction,
                        amount_minor
                   FROM app.ledger_lines WHERE journal_id = $1
               )
             ) AS diff",
        )
        .bind(Uuid::from_bytes(*cap_jid.as_uuid().as_bytes()))
        .bind(Uuid::from_bytes(*rev_jid.as_uuid().as_bytes()))
        .fetch_one(&mut *tx)
        .await
        .expect("persisted inverse check");
        assert_eq!(mismatch_cnt, 0);

        let prov = sqlx::query(
            "SELECT reversal_of_journal_id, reversal_evidence_ref
             FROM app.ledger_journals WHERE id = $1",
        )
        .bind(Uuid::from_bytes(*rev_jid.as_uuid().as_bytes()))
        .fetch_one(&mut *tx)
        .await
        .expect("rev prov");
        let rev_of: Uuid = prov.get("reversal_of_journal_id");
        let ev_ref: String = prov.get("reversal_evidence_ref");
        assert_eq!(rev_of, Uuid::from_bytes(*cap_jid.as_uuid().as_bytes()));
        assert_eq!(ev_ref, "chg-1");

        // Cross-tenant reversal attempt rejected fail-closed
        let cross_rev = MakerCheckerApproval {
            maker_id,
            checker_id,
            linked_journal_id: cap_jid,
            evidence_ref: "chg-x".to_owned(),
        };
        let mut tx_other = begin_scoped_tx_static(&pool, &other_ctx)
            .await
            .expect("tx other");
        assert!(matches!(
            svc.post_sandbox_reversal_in_tx(
                &mut tx_other,
                &other_ctx,
                ev_id(&other_ctx, EconomicEventKind::AdjustmentPosted, 0x43),
                JournalId::from_bytes([0x53; 16]),
                &cross_rev,
            )
            .await,
            Err(PortError::Validation(_))
        ));
        let other_count: i64 = sqlx::query_scalar("SELECT count(*) FROM app.ledger_journals")
            .fetch_one(&mut *tx_other)
            .await
            .expect("other_count");
        assert_eq!(other_count, 0);
        tx_other.rollback().await.expect("rb other");

        let upd_res = sqlx::query("UPDATE app.ledger_lines SET amount_minor = 1")
            .execute(&mut *tx)
            .await;
        assert!(upd_res.is_err());
        tx.rollback().await.expect("rb chk");
    }
}

#[tokio::test]
async fn concurrent_ledger_idempotency_same_key_and_conflict_acceptance() {
    let Some(db_url) = require_db_url() else {
        return;
    };
    let pool = connect_runtime_pool(&db_url).await.expect("runtime pool");
    let ctx = seed_test_tenant(&pool, "led-race").await;
    let svc = D04SandboxLedgerService::new();
    let repo = SqlxLedgerRepository;

    let (_book_id, accounts) = {
        let mut tx = begin_scoped_tx_static(&pool, &ctx).await.expect("tx prov");
        let res = svc
            .provision_sandbox_book_accounts_in_tx(&mut tx, &ctx, "race-inr", Currency::Inr)
            .await
            .expect("provision");
        tx.commit().await.expect("commit prov");
        res
    };

    // 1. Concurrent same source_event AND same journal_id with identical lines -> both Ok(jid), 1 journal.
    let same_jid = JournalId::from_bytes([0xb1; 16]);
    let same_ev = ev_id(&ctx, EconomicEventKind::PaymentCaptured, 0xb1);
    let make_entry = |jid: JournalId, ev: EconomicEventIdentity, amt: i64| JournalEntryInput {
        journal_id: jid,
        tenant: ctx,
        source_event: ev,
        lines: vec![
            JournalLineInput {
                account_id: accounts.provider_receivable,
                direction: JournalDirection::Debit,
                amount: Money::inr(amt).expect("amt"),
            },
            JournalLineInput {
                account_id: accounts.customer_collection_clearing,
                direction: JournalDirection::Credit,
                amount: Money::inr(amt).expect("amt"),
            },
        ],
    };

    let barrier = Arc::new(Barrier::new(2));
    let (ra, rb) = tokio::join!(
        {
            let pool = &pool;
            let repo = &repo;
            let barrier = Arc::clone(&barrier);
            let entry = make_entry(same_jid, same_ev, 5_000);
            async move {
                let mut tx = begin_scoped_tx_static(pool, &ctx).await.expect("tx a");
                barrier.wait().await;
                let out = repo.post_journal_in_tx(&mut tx, entry).await;
                if out.is_ok() {
                    tx.commit().await.expect("commit a");
                } else {
                    tx.rollback().await.expect("rb a");
                }
                out
            }
        },
        {
            let pool = &pool;
            let repo = &repo;
            let barrier = Arc::clone(&barrier);
            let entry = make_entry(same_jid, same_ev, 5_000);
            async move {
                let mut tx = begin_scoped_tx_static(pool, &ctx).await.expect("tx b");
                barrier.wait().await;
                let out = repo.post_journal_in_tx(&mut tx, entry).await;
                if out.is_ok() {
                    tx.commit().await.expect("commit b");
                } else {
                    tx.rollback().await.expect("rb b");
                }
                out
            }
        }
    );
    assert_eq!(ra, Ok(same_jid));
    assert_eq!(rb, Ok(same_jid));

    // 2. Concurrent same source_event AND same journal_id with conflicting amounts -> 1 Ok, 1 Conflict.
    let conf_jid = JournalId::from_bytes([0xb2; 16]);
    let conf_ev = ev_id(&ctx, EconomicEventKind::PaymentCaptured, 0xb2);
    let barrier2 = Arc::new(Barrier::new(2));
    let (ca, cb) = tokio::join!(
        {
            let pool = &pool;
            let repo = &repo;
            let barrier = Arc::clone(&barrier2);
            let entry = make_entry(conf_jid, conf_ev, 5_000);
            async move {
                let mut tx = begin_scoped_tx_static(pool, &ctx).await.expect("tx ca");
                barrier.wait().await;
                let out = repo.post_journal_in_tx(&mut tx, entry).await;
                if out.is_ok() {
                    tx.commit().await.expect("commit ca");
                } else {
                    tx.rollback().await.expect("rb ca");
                }
                out
            }
        },
        {
            let pool = &pool;
            let repo = &repo;
            let barrier = Arc::clone(&barrier2);
            let entry = make_entry(conf_jid, conf_ev, 6_000);
            async move {
                let mut tx = begin_scoped_tx_static(pool, &ctx).await.expect("tx cb");
                barrier.wait().await;
                let out = repo.post_journal_in_tx(&mut tx, entry).await;
                if out.is_ok() {
                    tx.commit().await.expect("commit cb");
                } else {
                    tx.rollback().await.expect("rb cb");
                }
                out
            }
        }
    );
    let conf_winner_amount = match (ca, cb) {
        (Ok(jid), Err(PortError::Conflict(_))) => {
            assert_eq!(jid, conf_jid);
            5_000_i64
        }
        (Err(PortError::Conflict(_)), Ok(jid)) => {
            assert_eq!(jid, conf_jid);
            6_000_i64
        }
        other => panic!("expected 1 Ok and 1 Conflict, got {other:?}"),
    };

    // 3. Same journal_id + distinct event_id -> Conflict, tx remains usable, no journal under losing event.
    {
        let mut tx_distinct = begin_scoped_tx_static(&pool, &ctx).await.expect("tx dist");
        let losing_ev = ev_id(&ctx, EconomicEventKind::PaymentCaptured, 0xb6);
        let res = repo
            .post_journal_in_tx(&mut tx_distinct, make_entry(same_jid, losing_ev, 5_000))
            .await;
        assert!(matches!(res, Err(PortError::Conflict(_))));
        let usable: i32 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&mut *tx_distinct)
            .await
            .expect("tx remains usable after ON CONFLICT DO NOTHING collision");
        assert_eq!(usable, 1);
        let losing_cnt: i64 =
            sqlx::query_scalar("SELECT count(*) FROM app.ledger_journals WHERE event_id = $1")
                .bind(Uuid::from_bytes(*losing_ev.event_id.as_uuid().as_bytes()))
                .fetch_one(&mut *tx_distinct)
                .await
                .expect("losing_cnt");
        assert_eq!(losing_cnt, 0);
        tx_distinct.rollback().await.expect("rb dist");
    }

    // 4. Out-of-scope tenant collision on same journal_id -> Conflict, zero cross-scope replay/disclosure.
    {
        let other_ctx = seed_test_tenant(&pool, "led-race-other").await;
        let mut tx_other_prov = begin_scoped_tx_static(&pool, &other_ctx)
            .await
            .expect("tx other prov");
        let (_b, other_accts) = svc
            .provision_sandbox_book_accounts_in_tx(
                &mut tx_other_prov,
                &other_ctx,
                "race-other-inr",
                Currency::Inr,
            )
            .await
            .expect("prov other");
        let other_entry = JournalEntryInput {
            journal_id: same_jid,
            tenant: other_ctx,
            source_event: ev_id(&other_ctx, EconomicEventKind::PaymentCaptured, 0xb1),
            lines: vec![
                JournalLineInput {
                    account_id: other_accts.provider_receivable,
                    direction: JournalDirection::Debit,
                    amount: Money::inr(5_000).expect("5000"),
                },
                JournalLineInput {
                    account_id: other_accts.customer_collection_clearing,
                    direction: JournalDirection::Credit,
                    amount: Money::inr(5_000).expect("5000"),
                },
            ],
        };
        assert!(matches!(
            repo.post_journal_in_tx(&mut tx_other_prov, other_entry)
                .await,
            Err(PortError::Conflict(_))
        ));
        let other_j_cnt: i64 = sqlx::query_scalar("SELECT count(*) FROM app.ledger_journals")
            .fetch_one(&mut *tx_other_prov)
            .await
            .expect("other_j_cnt");
        assert_eq!(other_j_cnt, 0);
        tx_other_prov.rollback().await.expect("rb other prov");
    }

    // 5. Concurrent reversal with same source_event AND same rev_jid -> both Ok(rev_jid).
    let maker_id = DomainUuid::from_bytes([0xc1; 16]);
    let checker_id = DomainUuid::from_bytes([0xc2; 16]);
    let rev_jid = JournalId::from_bytes([0xb4; 16]);
    let rev_ev = ev_id(&ctx, EconomicEventKind::AdjustmentPosted, 0xb4);
    let approval = MakerCheckerApproval {
        maker_id,
        checker_id,
        linked_journal_id: same_jid,
        evidence_ref: "race-rev".to_owned(),
    };
    let barrier3 = Arc::new(Barrier::new(2));
    let (rva, rvb) = tokio::join!(
        {
            let pool = &pool;
            let svc = &svc;
            let barrier = Arc::clone(&barrier3);
            let approval = approval.clone();
            async move {
                let mut tx = begin_scoped_tx_static(pool, &ctx).await.expect("tx rva");
                barrier.wait().await;
                let out = svc
                    .post_sandbox_reversal_in_tx(&mut tx, &ctx, rev_ev, rev_jid, &approval)
                    .await;
                if out.is_ok() {
                    tx.commit().await.expect("commit rva");
                } else {
                    tx.rollback().await.expect("rb rva");
                }
                out
            }
        },
        {
            let pool = &pool;
            let svc = &svc;
            let barrier = Arc::clone(&barrier3);
            let approval = approval.clone();
            async move {
                let mut tx = begin_scoped_tx_static(pool, &ctx).await.expect("tx rvb");
                barrier.wait().await;
                let out = svc
                    .post_sandbox_reversal_in_tx(&mut tx, &ctx, rev_ev, rev_jid, &approval)
                    .await;
                if out.is_ok() {
                    tx.commit().await.expect("commit rvb");
                } else {
                    tx.rollback().await.expect("rb rvb");
                }
                out
            }
        }
    );
    assert_eq!(rva, Ok(rev_jid));
    assert_eq!(rvb, Ok(rev_jid));

    // 6. Verify exact persisted journal count AND exact persisted line multiset/amounts per journal.
    let mut tx_chk = begin_scoped_tx_static(&pool, &ctx).await.expect("tx chk");
    let total_journals: i64 = sqlx::query_scalar("SELECT count(*) FROM app.ledger_journals")
        .fetch_one(&mut *tx_chk)
        .await
        .expect("count");
    assert_eq!(total_journals, 3); // same_jid + conf_jid + rev_jid

    let total_lines: i64 = sqlx::query_scalar("SELECT count(*) FROM app.ledger_lines")
        .fetch_one(&mut *tx_chk)
        .await
        .expect("line count");
    assert_eq!(total_lines, 6); // 2 lines per journal, no duplicate balanced lines

    let load_lines = |jid: JournalId| {
        let j_uuid = Uuid::from_bytes(*jid.as_uuid().as_bytes());
        async move { j_uuid }
    };
    let same_lines: Vec<(Uuid, String, i64)> = sqlx::query_as(
        "SELECT account_id, direction, amount_minor
         FROM app.ledger_lines
         WHERE journal_id = $1
         ORDER BY direction, account_id",
    )
    .bind(load_lines(same_jid).await)
    .fetch_all(&mut *tx_chk)
    .await
    .expect("same_lines");
    assert_eq!(
        same_lines,
        vec![
            (
                Uuid::from_bytes(*accounts.customer_collection_clearing.as_uuid().as_bytes()),
                "CREDIT".to_owned(),
                5_000
            ),
            (
                Uuid::from_bytes(*accounts.provider_receivable.as_uuid().as_bytes()),
                "DEBIT".to_owned(),
                5_000
            ),
        ]
    );

    let conf_lines: Vec<(Uuid, String, i64)> = sqlx::query_as(
        "SELECT account_id, direction, amount_minor
         FROM app.ledger_lines
         WHERE journal_id = $1
         ORDER BY direction, account_id",
    )
    .bind(load_lines(conf_jid).await)
    .fetch_all(&mut *tx_chk)
    .await
    .expect("conf_lines");
    assert_eq!(
        conf_lines,
        vec![
            (
                Uuid::from_bytes(*accounts.customer_collection_clearing.as_uuid().as_bytes()),
                "CREDIT".to_owned(),
                conf_winner_amount
            ),
            (
                Uuid::from_bytes(*accounts.provider_receivable.as_uuid().as_bytes()),
                "DEBIT".to_owned(),
                conf_winner_amount
            ),
        ]
    );

    let rev_lines: Vec<(Uuid, String, i64)> = sqlx::query_as(
        "SELECT account_id, direction, amount_minor
         FROM app.ledger_lines
         WHERE journal_id = $1
         ORDER BY direction, account_id",
    )
    .bind(load_lines(rev_jid).await)
    .fetch_all(&mut *tx_chk)
    .await
    .expect("rev_lines");
    assert_eq!(
        rev_lines,
        vec![
            (
                Uuid::from_bytes(*accounts.provider_receivable.as_uuid().as_bytes()),
                "CREDIT".to_owned(),
                5_000
            ),
            (
                Uuid::from_bytes(*accounts.customer_collection_clearing.as_uuid().as_bytes()),
                "DEBIT".to_owned(),
                5_000
            ),
        ]
    );
    tx_chk.rollback().await.expect("rb chk");
}
