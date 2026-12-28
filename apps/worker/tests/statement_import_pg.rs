//! Focused PostgreSQL integration tests for durable `Test`-mode statement-import
//! batch & row deduplication (`IMP-01` – `IMP-06`).

use std::collections::BTreeSet;
use std::sync::Arc;

use database::{DbError, begin_scoped_tx, connect_runtime_pool};
use domain::{Currency, EnvironmentMode, Money, TenantContext, TenantId};
use sqlx::PgPool;
use sqlx::types::Uuid;
use tokio::sync::Barrier;
use worker::{
    PersistStatementRowInput, RecordImportBatchResult, SqlxStatementImportRepository,
    StatementFormat, StatementImportLimits, StatementRowKind, parse_bounded_statement_stream,
};

fn require_db_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping statement_import_pg DB test");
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
async fn statement_import_pg_enforces_manifest_counts_concurrency_immutability_and_rls() {
    let Some(db_url) = require_db_url() else {
        return;
    };
    let pool = connect_runtime_pool(&db_url).await.expect("runtime pool");
    let ctx = seed_test_tenant(&pool, "imp02-a").await;
    let other_ctx = seed_test_tenant(&pool, "imp02-b").await;
    let live_ctx = TenantContext::new(ctx.tenant_id(), EnvironmentMode::Live);
    let repo = SqlxStatementImportRepository::new();

    let csv_data = "\
external_ref,mode,kind,amount_minor,currency,occurred_at_rfc3339
ref_1,test,credit,15000,INR,2026-12-28T00:00:00Z
ref_1,test,credit,15000,INR,2026-12-28T00:00:00Z
ref_bad,live,credit,15000,INR,2026-12-28T00:00:00Z
ref_2,test,settlement,25000,INR,2024-02-29T23:59:59+05:30
";
    let report = parse_bounded_statement_stream(
        &ctx,
        StatementFormat::Csv,
        &StatementImportLimits::default(),
        &BTreeSet::new(),
        csv_data.as_bytes(),
    )
    .expect("parse csv");
    let candidates = PersistStatementRowInput::from_report(&report).expect("from_report");

    // 1. Live mode rejected fail-closed.
    {
        let mut tx = begin_scoped_tx(&pool, &live_ctx).await.expect("tx live");
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &live_ctx,
                "imp-live",
                StatementFormat::Csv,
                4,
                &candidates,
                1,
                1,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        tx.rollback().await.expect("rb live");
    }

    // 2. Non-READ COMMITTED (REPEATABLE READ) rejected fail-closed.
    {
        let mut tx_rr = pool.begin().await.expect("begin rr");
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *tx_rr)
            .await
            .expect("set rr");
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx_rr)
            .await
            .expect("set tenant");
        sqlx::query("SELECT set_config('app.mode', 'test', true)")
            .execute(&mut *tx_rr)
            .await
            .expect("set mode");
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx_rr,
                &ctx,
                "imp-rr",
                StatementFormat::Csv,
                4,
                &candidates,
                1,
                1,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        tx_rr.rollback().await.expect("rb rr");
    }

    // 3. Count/overflow and invalid candidate rejections BEFORE any DB writes.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx invalid");
        // Over 10,000 record limit & i32 overflow
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-over",
                StatementFormat::Csv,
                10_001,
                &candidates,
                10_000,
                0,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-i32",
                StatementFormat::Csv,
                4,
                &candidates,
                i32::MAX,
                1,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        // Bad timestamp candidate
        let bad_ts = vec![PersistStatementRowInput {
            row_number: 1,
            external_ref: "r1".to_owned(),
            kind: StatementRowKind::Credit,
            amount: Money::new(1000, Currency::Inr).expect("inr"),
            occurred_at_rfc3339: "2026-02-29T00:00:00Z".to_owned(),
        }];
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-bad-ts",
                StatementFormat::Csv,
                1,
                &bad_ts,
                0,
                0,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        // Duplicate candidate content within candidate_rows
        let dup_cand = vec![candidates[0].clone(), {
            let mut c = candidates[0].clone();
            c.row_number = 9;
            c
        }];
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-dup-cand",
                StatementFormat::Csv,
                2,
                &dup_cand,
                0,
                0,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        // Duplicate candidate row_number with distinct external_ref
        let dup_row_num = vec![
            candidates[0].clone(),
            PersistStatementRowInput {
                row_number: candidates[0].row_number,
                external_ref: "distinct-ref".to_owned(),
                kind: StatementRowKind::Credit,
                amount: Money::new(2000, Currency::Inr).expect("inr"),
                occurred_at_rfc3339: "2026-12-28T00:00:00Z".to_owned(),
            },
        ];
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-dup-rownum",
                StatementFormat::Csv,
                2,
                &dup_row_num,
                0,
                0,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        // Oversize idempotency_key (> 256 bytes)
        let long_key = "k".repeat(257);
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                &long_key,
                StatementFormat::Csv,
                2,
                &candidates,
                0,
                0,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        // Oversize external_ref (> 256 bytes)
        let long_ref = vec![PersistStatementRowInput {
            row_number: 1,
            external_ref: "e".repeat(257),
            kind: StatementRowKind::Credit,
            amount: Money::new(1000, Currency::Inr).expect("inr"),
            occurred_at_rfc3339: "2026-12-28T00:00:00Z".to_owned(),
        }];
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-long-ref",
                StatementFormat::Csv,
                1,
                &long_ref,
                0,
                0,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        // Oversize aggregate candidate bytes (> 1 MiB) across valid-length rows
        let large_rows: Vec<PersistStatementRowInput> = (1..=4500_i32)
            .map(|i| PersistStatementRowInput {
                row_number: i,
                external_ref: format!("ref-{i:04}-{}", "x".repeat(220)),
                kind: StatementRowKind::Credit,
                amount: Money::new(100, Currency::Inr).expect("inr"),
                occurred_at_rfc3339: "2026-12-28T00:00:00Z".to_owned(),
            })
            .collect();
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-oversize-agg",
                StatementFormat::Csv,
                4500,
                &large_rows,
                0,
                0,
            )
            .await,
            Err(DbError::InvalidState(_))
        ));
        tx.rollback().await.expect("rb invalid");
    }

    // 4. Concurrent two-transaction race on same idempotency_key -> 1 Recorded, 1 Replayed.
    let barrier = Arc::new(Barrier::new(2));
    let (res_a, res_b) = tokio::join!(
        {
            let pool = &pool;
            let candidates = &candidates;
            let barrier = Arc::clone(&barrier);
            async move {
                let mut tx = begin_scoped_tx(pool, &ctx).await.expect("tx race a");
                barrier.wait().await;
                let out = repo
                    .record_import_batch_in_tx(
                        &mut tx,
                        &ctx,
                        "imp-batch-1",
                        StatementFormat::Csv,
                        4,
                        candidates,
                        1,
                        1,
                    )
                    .await;
                if out.is_ok() {
                    tx.commit().await.expect("commit race a");
                }
                out
            }
        },
        {
            let pool = &pool;
            let candidates = &candidates;
            let barrier = Arc::clone(&barrier);
            async move {
                let mut tx = begin_scoped_tx(pool, &ctx).await.expect("tx race b");
                barrier.wait().await;
                let out = repo
                    .record_import_batch_in_tx(
                        &mut tx,
                        &ctx,
                        "imp-batch-1",
                        StatementFormat::Csv,
                        4,
                        candidates,
                        1,
                        1,
                    )
                    .await;
                if out.is_ok() {
                    tx.commit().await.expect("commit race b");
                }
                out
            }
        }
    );
    let batch1 = match (res_a, res_b) {
        (Ok(RecordImportBatchResult::Recorded(b1)), Ok(RecordImportBatchResult::Replayed(b2)))
        | (Ok(RecordImportBatchResult::Replayed(b2)), Ok(RecordImportBatchResult::Recorded(b1))) => {
            assert_eq!(b1.id, b2.id);
            assert_eq!(b1.accepted_count, 2);
            assert_eq!(b1.duplicate_count, 1);
            assert_eq!(b1.quarantined_count, 1);
            b1
        }
        other => panic!("expected 1 Recorded and 1 Replayed, got {other:?}"),
    };

    // 5. Same idempotency_key with different format, counts, or row payload -> IdempotencyConflict.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx conflict");
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-batch-1",
                StatementFormat::JsonLines,
                4,
                &candidates,
                1,
                1,
            )
            .await,
            Err(DbError::IdempotencyConflict)
        ));
        let mut altered_candidates = candidates.clone();
        altered_candidates[0].amount = Money::new(15_001, Currency::Inr).expect("inr");
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-batch-1",
                StatementFormat::Csv,
                4,
                &altered_candidates,
                1,
                1,
            )
            .await,
            Err(DbError::IdempotencyConflict)
        ));
        // Valid counts-changed replay with identical candidates -> IdempotencyConflict.
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-batch-1",
                StatementFormat::Csv,
                5,
                &candidates,
                2,
                1,
            )
            .await,
            Err(DbError::IdempotencyConflict)
        ));
        tx.rollback().await.expect("rb conflict");
    }

    // 6. New idempotency_key with same rows deduplicates against DB row_sha256 (0 new rows).
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx 2");
        let out = repo
            .record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-batch-2",
                StatementFormat::Csv,
                4,
                &candidates,
                1,
                1,
            )
            .await
            .expect("record 2");
        let RecordImportBatchResult::Recorded(b2) = out else {
            panic!("expected Recorded");
        };
        assert_eq!(b2.accepted_count, 0);
        assert_eq!(b2.duplicate_count, 3);
        tx.commit().await.expect("commit 2");
    }

    // 7. Transaction rollback leaves zero committed batches/rows.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx rb");
        repo.record_import_batch_in_tx(
            &mut tx,
            &ctx,
            "imp-batch-rb",
            StatementFormat::Csv,
            4,
            &candidates,
            1,
            1,
        )
        .await
        .expect("record before rb");
        tx.rollback().await.expect("rollback");
    }

    // 8. Deferred count-integrity triggers block extra row append & mismatched batch counts.
    {
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let mut tx_append = begin_scoped_tx(&pool, &ctx).await.expect("tx append");
        sqlx::query(
            "INSERT INTO app.statement_import_rows
                (tenant_id, mode, batch_id, row_number, external_ref, kind,
                 amount_minor, currency, occurred_at_rfc3339, row_sha256)
             VALUES ($1, 'test', $2, 99, 'extra', 'credit', 100, 'INR', '2026-12-28T00:00:00Z', decode(repeat('aa', 32), 'hex'))",
        )
        .bind(tenant_uuid)
        .bind(batch1.id)
        .execute(&mut *tx_append)
        .await
        .expect("insert buffered until deferred check");
        assert!(tx_append.commit().await.is_err());

        let mut tx_bad_batch = begin_scoped_tx(&pool, &ctx).await.expect("tx bad batch");
        sqlx::query(
            "INSERT INTO app.statement_import_batches
                (tenant_id, mode, idempotency_key, request_hash, format,
                 total_rows, accepted_count, duplicate_count, quarantined_count)
             VALUES ($1, 'test', 'bad-cnt', 'h', 'CSV', 5, 5, 0, 0)",
        )
        .bind(tenant_uuid)
        .execute(&mut *tx_bad_batch)
        .await
        .expect("batch insert buffered until deferred check");
        assert!(tx_bad_batch.commit().await.is_err());
    }

    // 9. Separate UPDATE/DELETE rejections on both tables (each in its own fresh tx asserting
    // SQLSTATE 42501, not 25P02) + cross-tenant/mode RLS isolation.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx chk");
        let batch_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM app.statement_import_batches")
                .fetch_one(&mut *tx)
                .await
                .expect("batch_count");
        assert_eq!(batch_count, 2);
        tx.rollback().await.expect("rb chk");

        for sql in [
            "UPDATE app.statement_import_batches SET accepted_count = 99",
            "DELETE FROM app.statement_import_batches",
            "UPDATE app.statement_import_rows SET amount_minor = 1",
            "DELETE FROM app.statement_import_rows",
        ] {
            let mut tx_mut = begin_scoped_tx(&pool, &ctx).await.expect("tx mut");
            let err = sqlx::query(sql)
                .execute(&mut *tx_mut)
                .await
                .expect_err("expected append-only 42501 rejection");
            assert_eq!(
                err.as_database_error().and_then(|d| d.code()).as_deref(),
                Some("42501"),
                "expected SQLSTATE 42501 for `{sql}`, got {err:?}"
            );
            tx_mut.rollback().await.expect("rb mut");
        }

        let mut tx_other = begin_scoped_tx(&pool, &other_ctx).await.expect("tx other");
        let other_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM app.statement_import_batches")
                .fetch_one(&mut *tx_other)
                .await
                .expect("other_count");
        assert_eq!(other_count, 0);

        let other_report = parse_bounded_statement_stream(
            &other_ctx,
            StatementFormat::Csv,
            &StatementImportLimits::default(),
            &BTreeSet::new(),
            csv_data.as_bytes(),
        )
        .expect("parse other");
        let other_candidates =
            PersistStatementRowInput::from_report(&other_report).expect("other from_report");
        let other_rec = repo
            .record_import_batch_in_tx(
                &mut tx_other,
                &other_ctx,
                "imp-batch-1",
                StatementFormat::Csv,
                4,
                &other_candidates,
                1,
                1,
            )
            .await
            .expect("other record");
        assert!(matches!(
            other_rec,
            RecordImportBatchResult::Recorded(b) if b.accepted_count == 2
        ));
        tx_other.commit().await.expect("commit other");
    }
}
