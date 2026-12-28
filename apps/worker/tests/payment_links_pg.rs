//! Focused PostgreSQL integration tests for partial sandbox `LNK-01` / `LNK-02`
//! fixed-amount payment links and transactional last-slot reservations.

use std::time::Duration;

use database::{
    CreatePaymentLinkCmd, DbError, ReserveLinkSlotResult, SqlxPaymentLinkRepository,
    begin_scoped_tx, connect_runtime_pool,
};
use domain::{
    Currency, EnvironmentMode, Money, PaymentLinkReservationStatus, PaymentLinkStatus,
    TenantContext, TenantId,
};
use sqlx::PgPool;
use sqlx::types::Uuid;

fn require_db_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping payment_links_pg DB test");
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
async fn payment_links_sandbox_guards_unknown_hold_wall_clock_expiry_and_rls_work() {
    let Some(db_url) = require_db_url() else {
        return;
    };
    let pool = connect_runtime_pool(&db_url).await.expect("runtime pool");
    let ctx = seed_test_tenant(&pool, "lnk01-a").await;
    let other_ctx = seed_test_tenant(&pool, "lnk01-b").await;
    let live_ctx = TenantContext::new(ctx.tenant_id(), EnvironmentMode::Live);
    let repo = SqlxPaymentLinkRepository::new();

    // 1. Live mode is rejected at both repository boundary and DB check constraint.
    {
        let mut tx_live = begin_scoped_tx(&pool, &live_ctx).await.expect("tx live");
        assert!(matches!(
            repo.create_link_in_tx(
                &mut tx_live,
                &live_ctx,
                CreatePaymentLinkCmd {
                    reference_code: "lnk-live-blocked".to_owned(),
                    amount: Money::new(25_000, Currency::Inr).expect("money"),
                    max_verified_payments: 1,
                    expires_in_seconds: 3600,
                },
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        let direct_live = sqlx::query(
            "INSERT INTO app.payment_links
                (tenant_id, mode, reference_code, amount_minor, currency, max_verified_payments, expires_at)
             VALUES ($1, 'live'::app.environment_mode, 'direct-live', 1000, 'INR'::app.currency_code, 1, now() + interval '1 hour')",
        )
        .bind(Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes()))
        .execute(&mut *tx_live)
        .await;
        assert!(direct_live.is_err());
        tx_live.rollback().await.expect("rb live");
    }

    // 2. Create fixed-amount link (max_verified_payments = 2, amount = 25000 INR).
    let link = {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx create");
        let rec = repo
            .create_link_in_tx(
                &mut tx,
                &ctx,
                CreatePaymentLinkCmd {
                    reference_code: "lnk-fixed-1".to_owned(),
                    amount: Money::new(25_000, Currency::Inr).expect("money"),
                    max_verified_payments: 2,
                    expires_in_seconds: 3600,
                },
            )
            .await
            .expect("create link");
        tx.commit().await.expect("commit create");
        rec
    };
    assert_eq!(link.amount.amount_minor(), 25_000);
    assert_eq!(link.max_verified_payments, 2);

    // 3. Cross-tenant RLS isolation.
    {
        let mut tx = begin_scoped_tx(&pool, &other_ctx).await.expect("tx other");
        assert!(matches!(
            repo.get_link_in_tx(&mut tx, &other_ctx, link.id).await,
            Err(DbError::NotFound)
        ));
        assert!(matches!(
            repo.reserve_slot_in_tx(&mut tx, &other_ctx, link.id, "k-x", "h-x")
                .await,
            Err(DbError::NotFound)
        ));
        tx.rollback().await.expect("rb other");
    }

    // 4. Reserve slot 1 + idempotent replay + conflict.
    let res1 = {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx res1");
        let out = repo
            .reserve_slot_in_tx(&mut tx, &ctx, link.id, "idem-1", "hash-a")
            .await
            .expect("res1");
        tx.commit().await.expect("commit res1");
        let ReserveLinkSlotResult::Reserved(r) = out else {
            panic!("expected Reserved");
        };
        assert_eq!(r.amount.amount_minor(), 25_000);
        r
    };

    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx replay");
        let out = repo
            .reserve_slot_in_tx(&mut tx, &ctx, link.id, "idem-1", "hash-a")
            .await
            .expect("replay");
        assert!(matches!(out, ReserveLinkSlotResult::Replayed(r) if r.id == res1.id));
        let conflict = repo
            .reserve_slot_in_tx(&mut tx, &ctx, link.id, "idem-1", "hash-different")
            .await;
        assert!(matches!(conflict, Err(DbError::IdempotencyConflict)));
        tx.rollback().await.expect("rb replay");
    }

    // 5. Concurrent last-slot race for slot 2 (1 slot left).
    let (r_a, r_b) = tokio::join!(
        async {
            let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx race a");
            let out = repo
                .reserve_slot_in_tx(&mut tx, &ctx, link.id, "idem-race-a", "h-a")
                .await;
            if out.is_ok() {
                tx.commit().await.expect("commit race a");
            } else {
                let _ = tx.rollback().await;
            }
            out
        },
        async {
            let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx race b");
            let out = repo
                .reserve_slot_in_tx(&mut tx, &ctx, link.id, "idem-race-b", "h-b")
                .await;
            if out.is_ok() {
                tx.commit().await.expect("commit race b");
            } else {
                let _ = tx.rollback().await;
            }
            out
        }
    );

    let winner = match (r_a, r_b) {
        (Ok(ReserveLinkSlotResult::Reserved(w)), Err(DbError::InvalidState(_)))
        | (Err(DbError::InvalidState(_)), Ok(ReserveLinkSlotResult::Reserved(w))) => w,
        other => panic!("expected exactly 1 winner and 1 slot rejection, got {other:?}"),
    };

    // 6. UNKNOWN_HELD retains its slot fail-closed; third caller rejected.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx unk");
        let unk = repo
            .mark_reservation_unknown_in_tx(&mut tx, &ctx, winner.id)
            .await
            .expect("mark unknown");
        assert_eq!(unk.status, PaymentLinkReservationStatus::UnknownHeld);
        let third = repo
            .reserve_slot_in_tx(&mut tx, &ctx, link.id, "idem-3", "h-3")
            .await;
        assert!(matches!(third, Err(DbError::InvalidState(_))));

        let cur = repo
            .get_link_in_tx(&mut tx, &ctx, link.id)
            .await
            .expect("get");
        assert_eq!(cur.active_reserved_count, 2);
        assert_eq!(cur.verified_paid_count, 0);
        tx.commit().await.expect("commit unk");
    }

    // 7. Direct scoped SQL drift resistance on payment_links & payment_link_reservations.
    let link_uuid = Uuid::from_bytes(*link.id.as_uuid().as_bytes());
    let res1_uuid = Uuid::from_bytes(*res1.id.as_uuid().as_bytes());
    let drift_queries = [
        sqlx::query("UPDATE app.payment_links SET amount_minor = 1 WHERE id = $1").bind(link_uuid),
        sqlx::query("UPDATE app.payment_link_reservations SET amount_minor = 1 WHERE id = $1")
            .bind(res1_uuid),
        sqlx::query(
            "UPDATE app.payment_link_reservations SET idempotency_key = 'tamper' WHERE id = $1",
        )
        .bind(res1_uuid),
        sqlx::query(
            "UPDATE app.payment_link_reservations SET status = 'VERIFIED_PAID' WHERE id = $1",
        )
        .bind(res1_uuid),
        sqlx::query(
            "UPDATE app.payment_link_reservations SET status = 'RELEASED_FAILED' WHERE id = $1",
        )
        .bind(res1_uuid),
        sqlx::query(
            "INSERT INTO app.payment_link_reservations (tenant_id, mode, link_id, idempotency_key, request_hash, amount_minor, currency, status)
             VALUES ($1, 'test', $2, 'direct-overcap', 'h-over', 25000, 'INR', 'RESERVED')",
        )
        .bind(Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes()))
        .bind(link_uuid),
    ];
    for q in drift_queries {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx drift");
        assert!(q.execute(&mut *tx).await.is_err());
        tx.rollback().await.expect("rb drift");
    }

    // 8. Monotonic revocation: REVOKED cannot be reverted to ACTIVE and rejects new reserves.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx rev");
        let rev_link = repo
            .create_link_in_tx(
                &mut tx,
                &ctx,
                CreatePaymentLinkCmd {
                    reference_code: "lnk-rev-1".to_owned(),
                    amount: Money::new(10_000, Currency::Inr).expect("money"),
                    max_verified_payments: 1,
                    expires_in_seconds: 3600,
                },
            )
            .await
            .expect("create rev link");
        let revoked = repo
            .revoke_link_in_tx(&mut tx, &ctx, rev_link.id)
            .await
            .expect("revoke");
        assert_eq!(revoked.status, PaymentLinkStatus::Revoked);
        assert!(matches!(
            repo.reserve_slot_in_tx(&mut tx, &ctx, rev_link.id, "idem-rev", "h-rev")
                .await,
            Err(DbError::InvalidState(_))
        ));
        tx.commit().await.expect("commit rev");

        let mut tx_unrev = begin_scoped_tx(&pool, &ctx).await.expect("tx unrev");
        let unrev = sqlx::query("UPDATE app.payment_links SET status = 'ACTIVE' WHERE id = $1")
            .bind(Uuid::from_bytes(*rev_link.id.as_uuid().as_bytes()))
            .execute(&mut *tx_unrev)
            .await;
        assert!(unrev.is_err());
        tx_unrev.rollback().await.expect("rb unrev");
    }

    // 9. Wall-clock expiry (clock_timestamp) re-evaluated after tx start:
    //    tx_late starts BEFORE expires_at, sleeps past expires_at, then attempts reserve -> rejected,
    //    while idempotent replay of an earlier reservation still succeeds.
    {
        let short_link = {
            let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx short");
            let row: Uuid = sqlx::query_scalar(
                "INSERT INTO app.payment_links
                    (tenant_id, mode, reference_code, amount_minor, currency, max_verified_payments, expires_at)
                 VALUES ($1, 'test', 'lnk-short-exp', 10000, 'INR', 2, clock_timestamp() + interval '150 milliseconds')
                 RETURNING id",
            )
            .bind(Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes()))
            .fetch_one(&mut *tx)
            .await
            .expect("insert short");
            let link_id = domain::PaymentLinkId::from_bytes(*row.as_bytes());
            repo.reserve_slot_in_tx(&mut tx, &ctx, link_id, "idem-before-exp", "h-ok")
                .await
                .expect("reserve before exp");
            tx.commit().await.expect("commit short");
            link_id
        };

        let mut tx_late = begin_scoped_tx(&pool, &ctx).await.expect("tx late");
        tokio::time::sleep(Duration::from_millis(250)).await;

        // New reservation in tx_late (begun before expiry, reserved after wall-clock expiry) -> rejected.
        assert!(matches!(
            repo.reserve_slot_in_tx(&mut tx_late, &ctx, short_link, "idem-after-exp", "h-late")
                .await,
            Err(DbError::InvalidState(_))
        ));
        // Idempotent replay of existing reservation still returns prior record.
        let replay = repo
            .reserve_slot_in_tx(&mut tx_late, &ctx, short_link, "idem-before-exp", "h-ok")
            .await
            .expect("replay after exp");
        assert!(matches!(replay, ReserveLinkSlotResult::Replayed(_)));
        tx_late.rollback().await.expect("rb late");
    }

    // 10. Isolation contract: REPEATABLE READ with stale snapshot must NOT bypass slot cap.
    {
        let cap1_link = {
            let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx cap1");
            let rec = repo
                .create_link_in_tx(
                    &mut tx,
                    &ctx,
                    CreatePaymentLinkCmd {
                        reference_code: "lnk-rr-cap1".to_owned(),
                        amount: Money::new(10_000, Currency::Inr).expect("money"),
                        max_verified_payments: 1,
                        expires_in_seconds: 3600,
                    },
                )
                .await
                .expect("create cap1");
            tx.commit().await.expect("commit cap1");
            rec
        };

        // Start Tx2 in REPEATABLE READ and pin its snapshot BEFORE Tx1 commits.
        let mut tx_rr = pool.begin().await.expect("begin rr");
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *tx_rr)
            .await
            .expect("set rr");
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx_rr)
            .await
            .expect("set tenant rr");
        sqlx::query("SELECT set_config('app.mode', 'test', true)")
            .execute(&mut *tx_rr)
            .await
            .expect("set mode rr");
        // First query pins REPEATABLE READ snapshot (sees 0 reservations).
        let _ = repo
            .get_link_in_tx(&mut tx_rr, &ctx, cap1_link.id)
            .await
            .expect("pin rr snapshot");

        // Tx1 reserves the only slot in READ COMMITTED and commits.
        {
            let mut tx1 = begin_scoped_tx(&pool, &ctx).await.expect("tx1");
            repo.reserve_slot_in_tx(&mut tx1, &ctx, cap1_link.id, "idem-rr-1", "h-1")
                .await
                .expect("tx1 reserve");
            tx1.commit().await.expect("commit tx1");
        }

        // Tx2 (REPEATABLE READ with stale snapshot) must be rejected fail-closed!
        let rr_res = repo
            .reserve_slot_in_tx(&mut tx_rr, &ctx, cap1_link.id, "idem-rr-2", "h-2")
            .await;
        assert!(
            rr_res.is_err(),
            "REPEATABLE READ stale snapshot must not reserve beyond cap: {rr_res:?}"
        );
        tx_rr.rollback().await.expect("rb rr");

        // Verify total reservations on cap1_link is still 1.
        let mut tx_chk = begin_scoped_tx(&pool, &ctx).await.expect("tx chk cap1");
        let cur = repo
            .get_link_in_tx(&mut tx_chk, &ctx, cap1_link.id)
            .await
            .expect("get cap1");
        assert_eq!(cur.active_reserved_count, 1);
        tx_chk.rollback().await.expect("rb chk cap1");
    }
}
