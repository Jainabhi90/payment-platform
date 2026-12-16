# Engineering Checkpoints

> **Status:** Active Tracking Log (F0 Final Infrastructure Integration).

| Checkpoint | Scope | Status | Verified Evidence / Notes |
| :--- | :--- | :--- | :--- |
| **F0-GIT-01** | Repo init, `main` bootstrap, foundation PR #1 | **Done** | Merged into `main` (`0abf236`); CI toolchain fix merged (`00bfe1a`) |
| **F0-GIT-02** | GitHub governance (private repo, branch protection) | **Pending Decision** | Repo is currently **public**; branch protection & visibility require founder action in GitHub UI |
| **F0-DOC-01** | 9 root governance & product docs | **Done** | Updated `README.md` with `15432`/`15433` ports & Docker/DB commands |
| **F0-DOC-02** | 13 engineering specs + 15 ADRs | **Done** | Updated `docs/local-development.md` with role init & port allocation |
| **F0-REPO-01** | Cargo/pnpm workspace & minimal `apps/api` | **Done** | `cargo fmt/clippy/test/build` (`1 passed; 0 failed`) |
| **F0-INFRA-01** | Local Docker PostgreSQL 17 (`compose.local.yaml`) | **Done** | `gateway-db` (`15432->5432`) & `fake-bank-db` (`15433->5432`) healthy; both `PostgreSQL 17.12` |
| **F0-INFRA-02** | Roles, canonical SQLx migrations, RLS & pool safety | **Done** | `gateway_app`/`fakebank_app` (`NOSUPERUSER NOBYPASSRLS`); `make db-verify` passed (`tenant_a=1`, `unset=0`, `cross_mode_live=0`, cross-tenant write rejected) |
| **F0-INFRA-03** | Isolated backup & restore test | **Done** | `pg_dump -Fc` from `gateway_sandbox` restored to `gateway_restore_test` (`tenants=2`, `probes=2`), then dropped |
| **F0-INFRA-04** | Shared Supabase (`gfwbcugcycnezguxwfts`) parity | **Blocked** | `supabase_mcp` unauthenticated (`404 No such refresh token found`); remote migrations not applied |
| **F0-CI-01** | GitHub Actions CI (`ci.yml`) | **Done** | Added `postgres-integration` job (`postgres:17` services + `scripts/verify-f0-db.sh`) |
| **M0 / M1 (V0)** | V0 business modules & full-stack Compose | **Not Started** | Out of F0 scope |
