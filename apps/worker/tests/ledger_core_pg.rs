//! Isolated PostgreSQL acceptance tests for canonical generic ledger persistence (`0200_ledger_core.sql` + `SqlxLedgerRepository`).
//!
//! Fails closed unless `LEDGER_CORE_DISPOSABLE_TARGET=1` and localhost disposable URLs
//! targeting `ledger_core_disposable` are explicitly provided.

use database::{SqlxLedgerRepository, SqlxLedgerTxPort, connect_runtime_pool};
use domain::{
    AccountId, EconomicEventId, EconomicEventIdentity, EconomicEventKind, EnvironmentMode,
    JournalDirection, JournalEntryInput, JournalId, JournalLineInput, Money, PortError,
    TenantContext, TenantId,
};
use sqlx::PgPool;
use sqlx::types::Uuid;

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

fn derived_uuid(base: domain::Uuid, tag: u8) -> Uuid {
    let mut b = *base.as_bytes();
    b[0] ^= tag;
    b[15] = b[15].wrapping_add(tag);
    Uuid::from_bytes(b)
}

fn to_sqlx_uuid(id: domain::Uuid) -> Uuid {
    Uuid::from_bytes(*id.as_bytes())
}

async fn begin_tx_with_scope(
    pool: &PgPool,
    ctx: &TenantContext,
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, sqlx::Error> {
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

#[test]
fn ledger_core_target_guard_fails_closed() {
    assert!(
        validate_disposable_url(
            "postgres://user@127.0.0.1:25435/ledger_core_disposable",
            false
        )
        .is_err()
    );
    assert!(
        validate_disposable_url("postgres://user@127.0.0.1:15432/gateway_sandbox", true).is_err()
    );
    assert!(
        validate_disposable_url(
            "postgres://user@db.example.com:5432/ledger_core_disposable",
            true
        )
        .is_err()
    );
    assert!(
        validate_disposable_url(
            "postgresql://user@127.0.0.1:25435/ledger_core_disposable",
            true
        )
        .is_ok()
    );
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
    eprintln!("DATABASE_URL / LEDGER_CORE_TEST_RUNTIME_URL not set; skipping ledger_core_pg");
    None
}

async fn seed_test_tenant(
    pool: &PgPool,
    slug_prefix: &str,
    mode: EnvironmentMode,
) -> TenantContext {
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
         VALUES ($1, $2 || '-' || replace($1::text, '-', ''), $3, 'active', $4::app.environment_mode)",
    )
    .bind(id)
    .bind(slug_prefix)
    .bind(format!("Test {slug_prefix}"))
    .bind(mode.as_str())
    .execute(&mut *tx)
    .await
    .expect("seed tenant");
    tx.commit().await.expect("commit seed tenant");
    TenantContext::new(TenantId::from_bytes(*id.as_bytes()), mode)
}

#[tokio::test]
async fn canonical_ledger_core_pg_acceptance() {
    let Some(runtime_url) = require_runtime_url() else {
        return;
    };

    let runtime_pool = connect_runtime_pool(&runtime_url)
        .await
        .expect("connect runtime pool as app_runtime");

    let ctx_a_test = seed_test_tenant(&runtime_pool, "lc-a-test", EnvironmentMode::Test).await;
    let ctx_a_live_tenant =
        seed_test_tenant(&runtime_pool, "lc-a-live", EnvironmentMode::Live).await;
    let ctx_b_test = seed_test_tenant(&runtime_pool, "lc-b-test", EnvironmentMode::Test).await;
    let tenant_a = ctx_a_test.tenant_id();
    let tenant_b = ctx_b_test.tenant_id();
    let ctx_a_live = TenantContext::new(tenant_a, EnvironmentMode::Live);

    // Seed generic books & accounts under app_runtime with RLS scope.
    let book_a1 = derived_uuid(tenant_a.as_uuid(), 1);
    let book_a2 = derived_uuid(tenant_a.as_uuid(), 2);
    let book_b1 = derived_uuid(tenant_b.as_uuid(), 3);
    let acct_a1_dr = AccountId::from_bytes(*derived_uuid(tenant_a.as_uuid(), 11).as_bytes());
    let acct_a1_cr = AccountId::from_bytes(*derived_uuid(tenant_a.as_uuid(), 12).as_bytes());
    let acct_a2_cr = AccountId::from_bytes(*derived_uuid(tenant_a.as_uuid(), 13).as_bytes());
    let acct_b1_cr = AccountId::from_bytes(*derived_uuid(tenant_b.as_uuid(), 14).as_bytes());

    {
        let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx seed a");
        for (bid, code) in [(book_a1, "book_a1"), (book_a2, "book_a2")] {
            sqlx::query(
                "INSERT INTO app.ledger_books (id, tenant_id, mode, currency, code)
                 VALUES ($1, $2, 'test', 'INR', $3)",
            )
            .bind(bid)
            .bind(to_sqlx_uuid(tenant_a.as_uuid()))
            .bind(code)
            .execute(&mut *tx)
            .await
            .expect("insert book_a");
        }
        for (aid, bid, code) in [
            (to_sqlx_uuid(acct_a1_dr.as_uuid()), book_a1, "acct_1"),
            (to_sqlx_uuid(acct_a1_cr.as_uuid()), book_a1, "acct_2"),
            (to_sqlx_uuid(acct_a2_cr.as_uuid()), book_a2, "acct_3"),
        ] {
            sqlx::query(
                "INSERT INTO app.ledger_accounts (id, tenant_id, mode, book_id, currency, code, account_kind)
                 VALUES ($1, $2, 'test', $3, 'INR', $4, 'GENERIC')",
            )
            .bind(aid)
            .bind(to_sqlx_uuid(tenant_a.as_uuid()))
            .bind(bid)
            .bind(code)
            .execute(&mut *tx)
            .await
            .expect("insert acct_a");
        }
        tx.commit().await.expect("commit seed a");
    }

    {
        let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_b_test)
            .await
            .expect("tx seed b");
        sqlx::query(
            "INSERT INTO app.ledger_books (id, tenant_id, mode, currency, code)
             VALUES ($1, $2, 'test', 'INR', 'book_b1')",
        )
        .bind(book_b1)
        .bind(to_sqlx_uuid(tenant_b.as_uuid()))
        .execute(&mut *tx)
        .await
        .expect("insert book_b1");
        sqlx::query(
            "INSERT INTO app.ledger_accounts (id, tenant_id, mode, book_id, currency, code, account_kind)
             VALUES ($1, $2, 'test', $3, 'INR', 'acct_b1', 'GENERIC')",
        )
        .bind(to_sqlx_uuid(acct_b1_cr.as_uuid()))
        .bind(to_sqlx_uuid(tenant_b.as_uuid()))
        .bind(book_b1)
        .execute(&mut *tx)
        .await
        .expect("insert acct_b1");
        tx.commit().await.expect("commit seed b");
    }

    let repo = SqlxLedgerRepository::new();

    // 1. Concurrent identical replay returns the same JournalId.
    let ev_1 = EconomicEventIdentity {
        event_id: EconomicEventId::from_bytes(*derived_uuid(tenant_a.as_uuid(), 21).as_bytes()),
        tenant_id: tenant_a,
        mode: EnvironmentMode::Test,
        kind: EconomicEventKind::PaymentCaptured,
        template_version: 1,
    };
    let entry_1 = JournalEntryInput {
        journal_id: JournalId::from_bytes(*derived_uuid(tenant_a.as_uuid(), 31).as_bytes()),
        tenant: ctx_a_test,
        source_event: ev_1,
        lines: vec![
            JournalLineInput {
                account_id: acct_a1_dr,
                direction: JournalDirection::Debit,
                amount: Money::inr(12_500).expect("12500"),
            },
            JournalLineInput {
                account_id: acct_a1_cr,
                direction: JournalDirection::Credit,
                amount: Money::inr(12_500).expect("12500"),
            },
        ],
    };

    let (r1, r2) = tokio::join!(
        async {
            let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_a_test).await?;
            let id = repo
                .post_journal_in_tx(&mut tx, entry_1.clone())
                .await
                .map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
            tx.commit().await?;
            Ok::<JournalId, sqlx::Error>(id)
        },
        async {
            let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_a_test).await?;
            let id = repo
                .post_journal_in_tx(&mut tx, entry_1.clone())
                .await
                .map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
            tx.commit().await?;
            Ok::<JournalId, sqlx::Error>(id)
        },
    );
    let jid_1 = r1.expect("concurrent post 1");
    let jid_2 = r2.expect("concurrent post 2");
    assert_eq!(jid_1, jid_2);

    // 2. Conflicting replay for same EconomicEventIdentity is rejected.
    let mut conflicting = entry_1.clone();
    conflicting.lines[0].amount = Money::inr(12_501).expect("12501");
    conflicting.lines[1].amount = Money::inr(12_501).expect("12501");
    {
        let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx conflict");
        let err = repo
            .post_journal_in_tx(&mut tx, conflicting)
            .await
            .expect_err("conflicting replay must fail");
        assert!(matches!(err, PortError::Conflict(_)));
        tx.rollback().await.expect("rollback conflict");
    }

    // 3. Cross-book and cross-tenant isolation via repository & RLS.
    {
        let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx cross book");
        let cross_book = JournalEntryInput {
            journal_id: JournalId::from_bytes(*derived_uuid(tenant_a.as_uuid(), 32).as_bytes()),
            tenant: ctx_a_test,
            source_event: EconomicEventIdentity {
                event_id: EconomicEventId::from_bytes(
                    *derived_uuid(tenant_a.as_uuid(), 22).as_bytes(),
                ),
                tenant_id: tenant_a,
                mode: EnvironmentMode::Test,
                kind: EconomicEventKind::PaymentCaptured,
                template_version: 1,
            },
            lines: vec![
                JournalLineInput {
                    account_id: acct_a1_dr,
                    direction: JournalDirection::Debit,
                    amount: Money::inr(500).expect("500"),
                },
                JournalLineInput {
                    account_id: acct_a2_cr,
                    direction: JournalDirection::Credit,
                    amount: Money::inr(500).expect("500"),
                },
            ],
        };
        let err = repo
            .post_journal_in_tx(&mut tx, cross_book)
            .await
            .expect_err("cross-book lines must fail");
        assert!(matches!(err, PortError::Validation(_)));
        tx.rollback().await.expect("rollback cross book");
    }

    {
        let mut tx = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx cross tenant");
        let cross_tenant = JournalEntryInput {
            journal_id: JournalId::from_bytes(*derived_uuid(tenant_a.as_uuid(), 33).as_bytes()),
            tenant: ctx_a_test,
            source_event: EconomicEventIdentity {
                event_id: EconomicEventId::from_bytes(
                    *derived_uuid(tenant_a.as_uuid(), 23).as_bytes(),
                ),
                tenant_id: tenant_a,
                mode: EnvironmentMode::Test,
                kind: EconomicEventKind::PaymentCaptured,
                template_version: 1,
            },
            lines: vec![
                JournalLineInput {
                    account_id: acct_a1_dr,
                    direction: JournalDirection::Debit,
                    amount: Money::inr(500).expect("500"),
                },
                JournalLineInput {
                    account_id: acct_b1_cr,
                    direction: JournalDirection::Credit,
                    amount: Money::inr(500).expect("500"),
                },
            ],
        };
        let err = repo
            .post_journal_in_tx(&mut tx, cross_tenant)
            .await
            .expect_err("cross-tenant account must fail");
        assert!(matches!(err, PortError::Validation(_)));
        tx.rollback().await.expect("rollback cross tenant");
    }

    // Tenant B, Tenant A (live mode), and live Tenant C see 0 of Tenant A test mode journals under RLS.
    for other_ctx in [&ctx_b_test, &ctx_a_live, &ctx_a_live_tenant] {
        let mut tx = begin_tx_with_scope(&runtime_pool, other_ctx)
            .await
            .expect("tx rls read");
        let visible: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM app.ledger_journals")
            .fetch_one(&mut *tx)
            .await
            .expect("count rls");
        assert_eq!(visible, 0);
        tx.rollback().await.expect("rollback rls read");
    }

    // 4. Immutability: UPDATE, DELETE, and post-commit line INSERT are rejected under app_runtime.
    {
        let mut tx_upd = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx upd");
        assert!(
            sqlx::query(
                "UPDATE app.ledger_journals SET event_kind = 'adjustment_posted' WHERE id = $1"
            )
            .bind(to_sqlx_uuid(jid_1.as_uuid()))
            .execute(&mut *tx_upd)
            .await
            .is_err()
        );
        tx_upd.rollback().await.expect("rb upd");
    }
    {
        let mut tx_del = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx del");
        assert!(
            sqlx::query("DELETE FROM app.ledger_lines WHERE journal_id = $1")
                .bind(to_sqlx_uuid(jid_1.as_uuid()))
                .execute(&mut *tx_del)
                .await
                .is_err()
        );
        tx_del.rollback().await.expect("rb del");
    }
    {
        let mut tx_post_commit = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx post commit insert");
        let insert_res = sqlx::query(
            "INSERT INTO app.ledger_lines
               (journal_id, tenant_id, mode, book_id, currency, account_id, direction, amount_minor)
             VALUES
               ($1, $2, 'test', $3, 'INR', $4, 'DEBIT', 100),
               ($1, $2, 'test', $3, 'INR', $5, 'CREDIT', 100)",
        )
        .bind(to_sqlx_uuid(jid_1.as_uuid()))
        .bind(to_sqlx_uuid(tenant_a.as_uuid()))
        .bind(book_a1)
        .bind(to_sqlx_uuid(acct_a1_dr.as_uuid()))
        .bind(to_sqlx_uuid(acct_a1_cr.as_uuid()))
        .execute(&mut *tx_post_commit)
        .await;
        assert!(
            insert_res.is_err(),
            "post-commit line insertion into committed journal must be rejected"
        );
        tx_post_commit
            .rollback()
            .await
            .expect("rollback post commit");
    }

    // 4b. Empty (0-line) journal commit is rejected by deferred constraint trigger on ledger_journals.
    {
        let mut tx_empty = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx empty");
        let empty_jid = derived_uuid(tenant_a.as_uuid(), 96);
        sqlx::query(
            "INSERT INTO app.ledger_journals
               (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version, canonical_fingerprint)
             VALUES ($1, $2, 'test', $3, 'INR', $4, 'payment_captured', 1, 'empty-test')",
        )
        .bind(empty_jid)
        .bind(to_sqlx_uuid(tenant_a.as_uuid()))
        .bind(book_a1)
        .bind(derived_uuid(tenant_a.as_uuid(), 97))
        .execute(&mut *tx_empty)
        .await
        .expect("insert empty journal");
        assert!(
            tx_empty.commit().await.is_err(),
            "empty 0-line journal must fail deferred constraint trigger on commit"
        );
    }

    // 5. Direct unbalanced SQL insert fails deferred constraint trigger on commit.
    {
        let mut tx_unbal = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx unbal");
        let unbal_jid = derived_uuid(tenant_a.as_uuid(), 34);
        sqlx::query(
            "INSERT INTO app.ledger_journals
               (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version, canonical_fingerprint)
             VALUES ($1, $2, 'test', $3, 'INR', $4, 'payment_captured', 1, 'unbal-test')",
        )
        .bind(unbal_jid)
        .bind(to_sqlx_uuid(tenant_a.as_uuid()))
        .bind(book_a1)
        .bind(derived_uuid(tenant_a.as_uuid(), 24))
        .execute(&mut *tx_unbal)
        .await
        .expect("insert unbal journal");
        sqlx::query(
            "INSERT INTO app.ledger_lines
               (journal_id, tenant_id, mode, book_id, currency, account_id, direction, amount_minor)
             VALUES
               ($1, $2, 'test', $3, 'INR', $4, 'DEBIT', 500),
               ($1, $2, 'test', $3, 'INR', $5, 'CREDIT', 400)",
        )
        .bind(unbal_jid)
        .bind(to_sqlx_uuid(tenant_a.as_uuid()))
        .bind(book_a1)
        .bind(to_sqlx_uuid(acct_a1_dr.as_uuid()))
        .bind(to_sqlx_uuid(acct_a1_cr.as_uuid()))
        .execute(&mut *tx_unbal)
        .await
        .expect("insert unbal lines");
        assert!(tx_unbal.commit().await.is_err());
    }

    // 6. Transaction rollback leaves zero extra journals/lines.
    {
        let mut tx_rb = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
            .await
            .expect("tx rb");
        let rb_entry = JournalEntryInput {
            journal_id: JournalId::from_bytes(*derived_uuid(tenant_a.as_uuid(), 35).as_bytes()),
            tenant: ctx_a_test,
            source_event: EconomicEventIdentity {
                event_id: EconomicEventId::from_bytes(
                    *derived_uuid(tenant_a.as_uuid(), 25).as_bytes(),
                ),
                tenant_id: tenant_a,
                mode: EnvironmentMode::Test,
                kind: EconomicEventKind::PaymentCaptured,
                template_version: 1,
            },
            lines: vec![
                JournalLineInput {
                    account_id: acct_a1_dr,
                    direction: JournalDirection::Debit,
                    amount: Money::inr(9_000).expect("9000"),
                },
                JournalLineInput {
                    account_id: acct_a1_cr,
                    direction: JournalDirection::Credit,
                    amount: Money::inr(9_000).expect("9000"),
                },
            ],
        };
        let _ = repo
            .post_journal_in_tx(&mut tx_rb, rb_entry)
            .await
            .expect("post before rollback");
        tx_rb.rollback().await.expect("rollback");
    }

    let mut tx_verify = begin_tx_with_scope(&runtime_pool, &ctx_a_test)
        .await
        .expect("tx verify");
    let count_journals: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM app.ledger_journals")
        .fetch_one(&mut *tx_verify)
        .await
        .expect("count journals");
    let count_lines: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM app.ledger_lines")
        .fetch_one(&mut *tx_verify)
        .await
        .expect("count lines");
    assert_eq!(count_journals, 1);
    assert_eq!(count_lines, 2);
    tx_verify.commit().await.expect("commit verify");
}
