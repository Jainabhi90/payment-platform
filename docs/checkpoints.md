# Engineering Checkpoints

> **Status:** Active Tracking Log (F0 Closure & Schema Reconciliation).

| Checkpoint | Scope | Status | Verified Evidence / Notes |
| :--- | :--- | :--- | :--- |
| **F0-GIT-01** | Repo init, `main` bootstrap, foundation PR #1 | **Done** | Merged into `main` (`0abf236`); CI toolchain fix merged (`00bfe1a`) |
| **F0-GIT-02** | GitHub governance (3-member simplified workflow) | **Done** | No enforced branch protection, required approvals, blocking checks, or `CODEOWNERS`; feature branches + squash merges + non-blocking CI; repo visibility remains owner's choice |
| **F0-DOC-01** | 9 root governance & product docs | **Done** | Updated `README.md` with `15432`/`15433` ports & Docker/DB commands |
| **F0-DOC-02** | 13 engineering specs + 15 ADRs | **Done** | Updated `docs/database.md` & `docs/local-development.md` for `app.*` UUID schema |
| **F0-REPO-01** | Cargo/pnpm workspace & minimal `apps/api` | **Done** | `cargo fmt/clippy/test/build` (`1 passed; 0 failed`) |
| **F0-INFRA-01** | Local Docker PostgreSQL 17 (`compose.local.yaml`) | **Done** | `gateway-db` (`15432->5432`) & `fake-bank-db` (`15433->5432`) healthy; both `PostgreSQL 17.12` |
| **F0-INFRA-02** | Canonical `app.*` UUID schema (`0001`–`0006`) & 22-check RLS suite | **Done** | Reconciled with `F0-database-foundation.zip`; `tests/f0_verification.sql` (`22/22 PASS`) + `scripts/verify-f0-db.sh` (`PASS`) |
| **F0-INFRA-03** | Isolated backup & restore test | **Done** | `pg_dump -Fc` restored to `gateway_restore_test`, verified, and dropped |
| **F0-INFRA-04** | SQLx `_sqlx_migrations` runner & Rust `PgPool` test | **Done** | `sqlx 0.9.1` + `sqlx-cli 0.9.1`; fresh/upgrade/baseline migrations verified; `pg_pool_isolation` (`max_connections(1)`) passed |
| **F0-INFRA-05** | Shared Supabase (`gfwbcugcycnezguxwfts`) remote sync | **Gated / Blocked** | `supabase_mcp` disconnected (`404 No such refresh token found`); `0006` not applied remotely |
| **F0-CI-01** | GitHub Actions CI (`ci.yml`) | **Done** | `rust`, `security` (`gitleaks`, `cargo-audit`), and `postgres-integration` (`0001`–`0006` + `22/22` + runtime checks) |
| **K-002 / K-002B** | Standalone fake-bank HTTP transfer & signed inquiry slice (`apps/fake-bank`, `migrations/fake-bank`) | **Done (Merged to `main` #8)** | Merged `70394ae` (`ci.yml` PG17/Rust/Security green in run `51955474736`); insufficient-funds outcome policy & gateway runtime adapter wiring remain gated |
| **C-002D1 / D2 / D3** | Policy-neutral ledger (`0200`, `0202`) & transactional outbox (`0201`), `SqlxLedgerRepository`, `SqlxOutboxRepository`, `EventEnvelope` | **Done (Merged to `main` #9)** | Merged `1e44e01` (`ci.yml` PG17/Rust/Security green in run `51957118600`) |
| **K-002C / D04-Draft** | Confirmed `fake-bank` `422 insufficient_funds` (`is_final: false`, `bank_virtual_balance_sufficient`) & proposed versioned D04 chart-of-accounts / maker-checker draft (`crates/domain/src/ledger_policy.rs`) | **Done (Merged to `main` #10)** | Merged `728eef7` (`ci.yml` PG17/Rust/Security green in run `52193406338`) |
| **WHK-02..03 (Sandbox)** | Sandbox-only outbound HMAC-SHA256 webhook signer & `SqlxOutboxRepository` dispatcher (`apps/worker/src/webhook_dispatcher.rs`) | **Partial (Merged to `main` #12)** | Merged `12c5c2f` (`ci.yml` PG17/Rust/Security green in run `52211909636`); strictly `EnvironmentMode::Test`, bound `tenant_id`, numeric loopback + `no_proxy`/no-redirect, redacted `Debug`, `x-webhook-outbox-id` (row UUID, canonical event `id` in signed body), pre-send `attempt_count > max_attempts` fence to `DEAD_LETTER`; live SSRF DNS-after-resolution, key rotation, replay, & jitter deferred |
| **ADP-01** | Sandbox `fake-bank` HTTP `ProviderPort` / `SignedInquiryTransport` & `FakeBankInquiryAuthenticator` (`apps/worker/src/fake_bank_adapter.rs`) | **Hold (PR #11; `serde_json` Pending)** | Reconciled with `main` (`9b82604`, `ci.yml` run `52215434144` green); `#[serde(deny_unknown_fields)]` structural parsing & simulator `verify_inquiry` round-trip pending `serde_json = "=1.0.157"` approval |
| **M4-DRILL-01** | Reproducible isolated PG17 `pg_dump -Fc` / `pg_restore` drill for gateway & fake-bank (`scripts/verify-backup-restore.sh`) | **Partial (Local PG17 Verified; PR Pending)** | Ephemeral local PG 17.11 cluster (`mktemp -d`); verifies `_sqlx_migrations` parity (gateway 24, fake-bank 4), `app.*` table parity (29), synthetic counts/minor-unit sums (`40000`/`7500` INR, `150000`/`15000`), and restored `gateway_app`/`fakebank_app` RLS & least-privilege; does not establish full M4/G1 or RPO/RTO guarantees |
| **M0 / M1 (V0)** | V0 business modules & full-stack Compose | **Not Started** | Out of F0 scope |
