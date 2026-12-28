//! Focused PostgreSQL integration tests for `LNK-01` / `LNK-02` fixed-amount payment links
//! and transactional last-slot reservations.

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
async fn payment_links_last_slot_unknown_hold_idempotency_and_rls_work() {
    let Some(db_url) = require_db_url() else {
        return;
    };
    let pool = connect_runtime_pool(&db_url).await.expect("runtime pool");
    let ctx = seed_test_tenant(&pool, "lnk01-a").await;
    let other_ctx = seed_test_tenant(&pool, "lnk01-b").await;
    let live_ctx = TenantContext::new(ctx.tenant_id(), EnvironmentMode::Live);
    let repo = SqlxPaymentLinkRepository::new();

    // 1. Create fixed-amount link (max_verified_payments = 2, amount = 25000 INR).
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

    // 2. Server-owned amount/currency/max_verified_payments are immutable in DB.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx immut");
        let mut_res = sqlx::query("UPDATE app.payment_links SET amount_minor = 1 WHERE id = $1")
            .bind(Uuid::from_bytes(*link.id.as_uuid().as_bytes()))
            .execute(&mut *tx)
            .await;
        assert!(mut_res.is_err());
        tx.rollback().await.expect("rb immut");
    }

    // 3. Cross-tenant & cross-mode isolation (RLS).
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

        let mut tx_live = begin_scoped_tx(&pool, &live_ctx).await.expect("tx live");
        assert!(matches!(
            repo.get_link_in_tx(&mut tx_live, &live_ctx, link.id).await,
            Err(DbError::NotFound)
        ));
        tx_live.rollback().await.expect("rb live");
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

    // 6. UNKNOWN retains its slot (third caller must still be rejected).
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
        tx.commit().await.expect("commit unk");
    }

    // 7. Definitive failure releases slot; verified paid consumes slot permanently.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx fail+paid");
        let rel = repo
            .release_reservation_failed_in_tx(&mut tx, &ctx, winner.id)
            .await
            .expect("release failed");
        assert_eq!(rel.status, PaymentLinkReservationStatus::ReleasedFailed);

        let paid1 = repo
            .confirm_reservation_paid_in_tx(&mut tx, &ctx, res1.id)
            .await
            .expect("confirm paid1");
        assert_eq!(paid1.status, PaymentLinkReservationStatus::VerifiedPaid);

        // Now 1 paid, 0 active -> 1 slot open again.
        let ReserveLinkSlotResult::Reserved(res2) = repo
            .reserve_slot_in_tx(&mut tx, &ctx, link.id, "idem-4", "h-4")
            .await
            .expect("res2")
        else {
            panic!("expected Reserved");
        };
        let paid2 = repo
            .confirm_reservation_paid_in_tx(&mut tx, &ctx, res2.id)
            .await
            .expect("confirm paid2");
        assert_eq!(paid2.status, PaymentLinkReservationStatus::VerifiedPaid);

        let cur = repo
            .get_link_in_tx(&mut tx, &ctx, link.id)
            .await
            .expect("get");
        assert_eq!(cur.verified_paid_count, 2);
        assert_eq!(cur.active_reserved_count, 0);

        // Exhausted: no more reservations allowed.
        let extra = repo
            .reserve_slot_in_tx(&mut tx, &ctx, link.id, "idem-5", "h-5")
            .await;
        assert!(matches!(extra, Err(DbError::InvalidState(_))));
        tx.commit().await.expect("commit fail+paid");
    }

    // 8. Revocation and expiry reject new reservations.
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

        let exp_link = repo
            .create_link_in_tx(
                &mut tx,
                &ctx,
                CreatePaymentLinkCmd {
                    reference_code: "lnk-exp-1".to_owned(),
                    amount: Money::new(10_000, Currency::Inr).expect("money"),
                    max_verified_payments: 1,
                    expires_in_seconds: 3600,
                },
            )
            .await
            .expect("create exp link");
        sqlx::query(
            "UPDATE app.payment_links SET expires_at = now() - interval '1 second' WHERE id = $1",
        )
        .bind(Uuid::from_bytes(*exp_link.id.as_uuid().as_bytes()))
        .execute(&mut *tx)
        .await
        .expect("force expire");
        assert!(matches!(
            repo.reserve_slot_in_tx(&mut tx, &ctx, exp_link.id, "idem-exp", "h-exp")
                .await,
            Err(DbError::InvalidState(_))
        ));
        tx.commit().await.expect("commit rev");
    }
}
