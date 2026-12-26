# Local Development Guide

> **Status:** Active F0 Local Infrastructure (`PostgreSQL 17.12` via `compose.local.yaml`).

## 1. Toolchain Prerequisites

- Rust `1.100.1` (`rustup` + `rust-toolchain.toml`)
- Node.js `v22.23.3` (`.node-version`) & pnpm `12.3.4`
- Docker Desktop / Docker Compose
- PostgreSQL client tools (`psql`, `pg_dump`, `pg_restore`)

## 2. Port & Database Allocation

Host port `5432` is intentionally avoided to prevent conflicts with existing local PostgreSQL services:

| Service | Host Port | Container Port | Database | Admin Role | Migration Role | Runtime Role |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Gateway DB** | `15432` | `5432` | `gateway_sandbox` | `gateway_admin` | `gateway_migrator` | `gateway_app` |
| **Fake Bank DB** | `15433` | `5432` | `fake_bank_sandbox` | `fakebank_admin` | `fakebank_migrator` | `fakebank_app` |
| **Gateway API** | `8080` | — | — | — | — | — |
| **Fake Bank API** | `8090` | — | — | — | — | — |

## 3. Environment Files (Private, Never Committed)

1. Copy `.env.example` to `.env` and `.env.docker.local` (create `.env.docker.local` with the Docker password/port variables listed in `.env.example`).
2. Generate distinct strong local passwords for admin, migrator, and runtime roles (`chmod 600 .env .env.docker.local`).
3. Never commit `.env`, `.env.docker.local`, database dumps, or signing secrets.

## 4. Starting Local Databases & Role Initialization

Start the PostgreSQL 17 containers:
```bash
make docker-up
make docker-status
```

For a brand-new volume, initialize the least-privilege non-superuser, non-`BYPASSRLS` roles (using your `.env.docker.local` passwords):

```sql
-- In gateway_sandbox (as gateway_admin):
CREATE ROLE gateway_migrator LOGIN PASSWORD '<GATEWAY_MIGRATION_PASSWORD>' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
CREATE ROLE gateway_app LOGIN PASSWORD '<GATEWAY_APP_PASSWORD>' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
CREATE ROLE gateway_exporter LOGIN PASSWORD '<GATEWAY_EXPORTER_PASSWORD>' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
GRANT CONNECT ON DATABASE gateway_sandbox TO gateway_exporter;
GRANT USAGE, CREATE ON SCHEMA public TO gateway_migrator;
GRANT USAGE ON SCHEMA public TO gateway_app, gateway_exporter;

-- In fake_bank_sandbox (as fakebank_admin):
CREATE ROLE fakebank_migrator LOGIN PASSWORD '<BANK_MIGRATION_PASSWORD>' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
CREATE ROLE fakebank_app LOGIN PASSWORD '<BANK_APP_PASSWORD>' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE;
GRANT USAGE, CREATE ON SCHEMA public TO fakebank_migrator;
GRANT USAGE ON SCHEMA public TO fakebank_app;
```

## 5. Applying Migrations & Verifying F0 Checks

```bash
make db-migrate   # Apply migrations/gateway/*.sql and migrations/fake-bank/*.sql
make db-verify    # Verify runtime role limits, two-tenant RLS, pool safety, and fake-bank separation
make check        # Run cargo fmt --check, clippy, test, and build
```

Run the minimal API skeleton:
```bash
cargo run -p api
curl http://127.0.0.1:8080/healthz
```

Run the standalone sandbox-only fake-bank HTTP simulator (`127.0.0.1:8090`, separate `fake_bank_sandbox` DB on `127.0.0.1:15433` — use a fresh disposable DB per acceptance run and dummy local test keys from `.env.example`):
```bash
# 1. Activate local dummy configuration (never commit .env)
cp .env.example .env
set -a && source .env && set +a

# 2. Apply fake-bank migrations and seed synthetic virtual accounts
sqlx migrate run --source migrations/fake-bank --database-url "$FAKE_BANK_MIGRATION_DATABASE_URL"
psql "$FAKE_BANK_MIGRATION_DATABASE_URL" -v ON_ERROR_STOP=1 -c \
  "INSERT INTO public.bank_virtual_accounts (account_id, balance_minor) VALUES
     ('00000000-0000-0000-0000-000000000003', 100000),
     ('00000000-0000-0000-0000-000000000002', 0)
   ON CONFLICT (account_id) DO NOTHING;"

# 3. Start fake-bank (contract: contracts/openapi/fake-bank-sandbox.yaml)
cargo run --locked -p fake-bank
```
