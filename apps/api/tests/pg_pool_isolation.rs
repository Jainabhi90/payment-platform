use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::types::Uuid;
use std::str::FromStr;

#[tokio::test]
async fn pg_pool_enforces_tenant_isolation_across_connection_reuse() {
    let database_url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("CI").is_ok() || std::env::var("REQUIRE_DB_TESTS").is_ok() => {
            panic!("DATABASE_URL must be set when CI or REQUIRE_DB_TESTS is enabled");
        }
        Err(_) => {
            eprintln!("DATABASE_URL not set; skipping PgPool integration test");
            return;
        }
    };

    let opts = PgConnectOptions::from_str(&database_url)
        .expect("valid DATABASE_URL")
        .application_name("f0-pg-pool-isolation-test");

    // Force a single pooled connection so every transaction reuses the exact same backend session.
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(5))
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET ROLE app_runtime").execute(conn).await?;
                Ok(())
            })
        })
        .connect_with(opts)
        .await
        .expect("connect to gateway_sandbox as gateway_app");

    let tenant_a = Uuid::parse_str("44444444-4444-4444-8444-444444444444").expect("uuid");
    let tenant_b = Uuid::parse_str("55555555-5555-4555-8555-555555555555").expect("uuid");
    let user_a = Uuid::parse_str("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa").expect("uuid");
    let user_b = Uuid::parse_str("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb").expect("uuid");

    // Seed two synthetic tenants inside a transaction, then verify isolation across separate
    // transactions reusing the single pooled connection. Clean up via rolled-back outer or
    // explicit test-only transaction? Since app_runtime has no DELETE, we use a dedicated
    // test transaction for inserts? Wait: a single transaction can't test pool release/reacquire!
    // Instead, check if tenants already exist or insert with unique slug & verify fail-closed
    // on reacquire. To leave DB clean, we query/use idempotent test tenants in test mode.
    let mut tx_a = pool.begin().await.expect("begin tx_a");
    sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
        .bind(tenant_a.to_string())
        .execute(&mut *tx_a)
        .await
        .expect("set tenant_a");
    sqlx::query("SELECT set_config('app.user_id', $1, true)")
        .bind(user_a.to_string())
        .execute(&mut *tx_a)
        .await
        .expect("set user_a");
    sqlx::query(
        "INSERT INTO app.tenants (id, slug, name, status, mode)
         VALUES ($1, 'pool-test-a', 'Pool Test A', 'active', 'test')
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(tenant_a)
    .execute(&mut *tx_a)
    .await
    .expect("insert tenant_a");

    let count_a: i64 = sqlx::query_scalar("SELECT count(*) FROM app.tenants")
        .fetch_one(&mut *tx_a)
        .await
        .expect("count tenant_a");
    assert_eq!(count_a, 1, "tenant_a must see exactly 1 tenant");
    tx_a.commit().await.expect("commit tx_a");

    // 2. Reacquire the SAME single connection without setting app.tenant_id -> must fail closed (0 rows)
    let mut tx_unset = pool.begin().await.expect("begin tx_unset");
    let count_unset: i64 = sqlx::query_scalar("SELECT count(*) FROM app.tenants")
        .fetch_one(&mut *tx_unset)
        .await
        .expect("count unset");
    assert_eq!(
        count_unset, 0,
        "pooled connection must fail closed when app.tenant_id is not set"
    );
    tx_unset.rollback().await.expect("rollback tx_unset");

    // 3. Reacquire and switch to tenant_b -> must see only tenant_b
    let mut tx_b = pool.begin().await.expect("begin tx_b");
    sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
        .bind(tenant_b.to_string())
        .execute(&mut *tx_b)
        .await
        .expect("set tenant_b");
    sqlx::query("SELECT set_config('app.user_id', $1, true)")
        .bind(user_b.to_string())
        .execute(&mut *tx_b)
        .await
        .expect("set user_b");
    sqlx::query(
        "INSERT INTO app.tenants (id, slug, name, status, mode)
         VALUES ($1, 'pool-test-b', 'Pool Test B', 'active', 'test')
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(tenant_b)
    .execute(&mut *tx_b)
    .await
    .expect("insert tenant_b");

    let visible_b: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM app.tenants")
        .fetch_all(&mut *tx_b)
        .await
        .expect("fetch tenant_b");
    assert_eq!(visible_b, vec![tenant_b]);

    // 4. Composite (tenant_id, mode) FK must reject 'live' credential for 'test' tenant_b
    let fk_err = sqlx::query(
        "INSERT INTO app.api_credentials (tenant_id, name, mode, key_prefix, secret_hash)
         VALUES ($1, 'bad mode', 'live', 'pk_live_pooltest1',
         '$argon2id$v=19$m=65536,t=3,p=4$c2FsdHNhbHRzYWx0$Zml4dHVyZWhhc2hmaXh0dXJlaGFzaA')",
    )
    .bind(tenant_b)
    .execute(&mut *tx_b)
    .await
    .expect_err("composite FK must reject mismatched mode");
    let db_err = fk_err.as_database_error().expect("pg error");
    assert_eq!(db_err.code().as_deref(), Some("23503"));

    tx_b.rollback().await.expect("rollback tx_b");
}
