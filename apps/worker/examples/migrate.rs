//! Applies canonical SQLx migrations (`migrations/gateway` and `migrations/fake-bank`).

use std::path::Path;

use sqlx::migrate::Migrator;
use sqlx::postgres::PgPoolOptions;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let gw_url = std::env::var("GATEWAY_MIGRATION_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .map_err(|_| "GATEWAY_MIGRATION_URL or DATABASE_URL must be set")?;

    let gw_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&gw_url)
        .await?;
    Migrator::new(Path::new("migrations/gateway"))
        .await?
        .run(&gw_pool)
        .await?;

    if let Ok(fb_url) = std::env::var("FAKE_BANK_MIGRATION_URL") {
        let fb_pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&fb_url)
            .await?;
        Migrator::new(Path::new("migrations/fake-bank"))
            .await?
            .run(&fb_pool)
            .await?;
    }

    Ok(())
}
