//! Focused PostgreSQL integration tests for the `Test`-mode D04 template ledger adapter
//! (`D04SandboxLedgerService` + `SqlxLedgerRepository`).

use database::{D04SandboxLedgerService, connect_runtime_pool};
use domain::ledger_policy::{MakerCheckerApproval, PROPOSED_D04_TEMPLATE_VERSION};
use domain::{
    Currency, EconomicEventId, EconomicEventIdentity, EconomicEventKind, EnvironmentMode,
    EvidenceId, EvidenceNamespace, JournalId, Money, NormalizedEvidence, NormalizedOutcome,
    PortError, TenantContext, TenantId, Uuid as DomainUuid,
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
    let (_book_id, accounts) = {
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
        assert_eq!(j_count, 5); // capture + refund + settlement + rev(cap) + rev(refund)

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
