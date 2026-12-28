//! Focused PostgreSQL integration tests for durable `Test`-mode statement-import
//! batch & row deduplication (`IMP-01` – `IMP-06`).

use std::collections::BTreeSet;

use database::{
    DbError, ImportBatchFormat, PersistStatementRowInput, RecordImportBatchResult,
    SqlxStatementImportRepository, begin_scoped_tx, connect_runtime_pool,
};
use domain::{EnvironmentMode, TenantContext, TenantId};
use sqlx::PgPool;
use sqlx::types::Uuid;
use worker::{StatementFormat, StatementImportLimits, parse_bounded_statement_stream};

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

fn to_persist_rows(rows: &[worker::ValidatedStatementRow]) -> Vec<PersistStatementRowInput> {
    rows.iter()
        .map(|r| PersistStatementRowInput {
            row_number: i32::try_from(r.row_number).expect("row_number"),
            external_ref: r.external_ref.clone(),
            kind: r.kind.as_str().to_owned(),
            amount: r.amount,
            occurred_at_rfc3339: r.occurred_at_rfc3339.clone(),
            row_sha256: r.row_sha256,
        })
        .collect()
}

#[tokio::test]
async fn statement_import_pg_enforces_dedup_idempotency_immutability_and_rls() {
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
    let candidates = to_persist_rows(&report.accepted);

    // 1. Live mode rejected fail-closed.
    {
        let mut tx = begin_scoped_tx(&pool, &live_ctx).await.expect("tx live");
        assert!(matches!(
            repo.record_import_batch_in_tx(
                &mut tx,
                &live_ctx,
                "imp-live",
                "hash-live",
                ImportBatchFormat::Csv,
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

    // 2. First import records batch + 2 unique rows.
    let batch1 = {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx 1");
        let out = repo
            .record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-batch-1",
                "req-hash-1",
                ImportBatchFormat::Csv,
                4,
                &candidates,
                1,
                1,
            )
            .await
            .expect("record 1");
        let RecordImportBatchResult::Recorded(b) = out else {
            panic!("expected Recorded");
        };
        assert_eq!(b.accepted_count, 2);
        assert_eq!(b.duplicate_count, 1);
        assert_eq!(b.quarantined_count, 1);
        tx.commit().await.expect("commit 1");
        b
    };

    // 3. Idempotent replay returns Replayed; mismatched request_hash returns IdempotencyConflict.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx replay");
        let replay = repo
            .record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-batch-1",
                "req-hash-1",
                ImportBatchFormat::Csv,
                4,
                &candidates,
                1,
                1,
            )
            .await
            .expect("replay");
        assert!(matches!(replay, RecordImportBatchResult::Replayed(b) if b.id == batch1.id));

        let conflict = repo
            .record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-batch-1",
                "req-hash-different",
                ImportBatchFormat::Csv,
                4,
                &candidates,
                1,
                1,
            )
            .await;
        assert!(matches!(conflict, Err(DbError::IdempotencyConflict)));
        tx.rollback().await.expect("rb replay");
    }

    // 4. New idempotency_key with same rows deduplicates against DB row_sha256 (0 new rows).
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx 2");
        let out = repo
            .record_import_batch_in_tx(
                &mut tx,
                &ctx,
                "imp-batch-2",
                "req-hash-2",
                ImportBatchFormat::Csv,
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

    // 5. Transaction rollback leaves zero committed batches/rows.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx rb");
        repo.record_import_batch_in_tx(
            &mut tx,
            &ctx,
            "imp-batch-rb",
            "req-hash-rb",
            ImportBatchFormat::Csv,
            4,
            &candidates,
            1,
            1,
        )
        .await
        .expect("record before rb");
        tx.rollback().await.expect("rollback");
    }

    // 6. Immutability (UPDATE/DELETE rejected) & cross-tenant RLS isolation.
    {
        let mut tx = begin_scoped_tx(&pool, &ctx).await.expect("tx chk");
        let batch_count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM app.statement_import_batches")
                .fetch_one(&mut *tx)
                .await
                .expect("batch_count");
        assert_eq!(batch_count, 2);

        let upd = sqlx::query("UPDATE app.statement_import_rows SET amount_minor = 1")
            .execute(&mut *tx)
            .await;
        assert!(upd.is_err());
        let del = sqlx::query("DELETE FROM app.statement_import_batches")
            .execute(&mut *tx)
            .await;
        assert!(del.is_err());
        tx.rollback().await.expect("rb chk");

        // Second tenant cannot see ctx's batches/rows and can import independently.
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
        let other_candidates = to_persist_rows(&other_report.accepted);
        let other_rec = repo
            .record_import_batch_in_tx(
                &mut tx_other,
                &other_ctx,
                "imp-batch-1",
                "req-hash-1",
                ImportBatchFormat::Csv,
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
