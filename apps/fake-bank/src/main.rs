mod http;
mod store;

use std::{
    env,
    net::{Ipv4Addr, SocketAddr},
};

use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};

use crate::http::{Config, Scope, parse_id, parse_key, valid_text};

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), &'static str> {
    let get = |name| env::var(name).map_err(|_| name);
    let id = |name| parse_id(&get(name)?).ok_or(name);
    let key = |name| parse_key(&get(name)?).ok_or(name);
    let provider = get("FAKE_BANK_PROVIDER")?;
    let key_id = get("FAKE_BANK_KEY_ID")?;
    let debit_account = id("FAKE_BANK_DEBIT_ACCOUNT")?;
    let account_id = id("FAKE_BANK_CREDIT_ACCOUNT")?;
    let request_key = key("FAKE_BANK_REQUEST_KEY_HEX")?;
    let inquiry_key = key("FAKE_BANK_INQUIRY_KEY_HEX")?;
    if !valid_text(&provider)
        || !valid_text(&key_id)
        || account_id == debit_account
        || request_key == inquiry_key
    {
        return Err("invalid fake-bank scope or signing key configuration");
    }
    let config = Config {
        scope: Scope {
            tenant_id: id("FAKE_BANK_TENANT_ID")?,
            provider,
            account_id,
            mode: "test".into(),
        },
        debit_account,
        key_id,
        request_key,
        inquiry_key,
    };
    // Fixed destination, role, and database. Ambient PGHOSTADDR and PGDATABASE cannot reroute it.
    let options = PgConnectOptions::new_without_pgpass()
        .host("127.0.0.1")
        .hostaddr(Ipv4Addr::LOCALHOST)
        .port(15433)
        .database("fake_bank_sandbox")
        .username("fakebank_app")
        .password(&get("FAKE_BANK_APP_PASSWORD")?)
        .ssl_mode(PgSslMode::Disable);
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .map_err(|_| "could not connect to the local fake-bank database")?;
    let listener = tokio::net::TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 8090)))
        .await
        .map_err(|_| "could not bind fake-bank localhost:8090")?;
    axum::serve(listener, http::router(config, pool))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .map_err(|_| "fake-bank server stopped")
}
