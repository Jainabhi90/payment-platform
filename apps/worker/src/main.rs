//! Payment worker entrypoint (production adapters gated on teammate crates C-002 and K-004).

use tracing::info;

#[tokio::main]
async fn main() {
    info!(
        "worker crate initialized; production provider, ledger (C-002), and outbox (K-004) adapters are gated"
    );
}
