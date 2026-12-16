# CHANGELOG.md

All notable changes to `payment-platform` will be documented in this file.

## [Unreleased] — F0 Engineering Foundation

### Added
- Bootstrapped `main` branch and created `chore/f0-engineering-foundation`.
- Root governance and architecture documentation (`README.md`, `AGENTS.md`, `ARCHITECTURE.md`, `PRD.md`, `ROLES.md`, `CONTRIBUTING.md`, `SECURITY.md`, `ROADMAP.md`, `CHANGELOG.md`).
- Engineering specifications under `docs/` and 15 ADRs under `docs/adr/`.
- Minimal Cargo workspace (`apps/api` with `GET /healthz` and smoke test), `rust-toolchain.toml`, `rustfmt.toml`, `Cargo.lock`.
- Local Docker PostgreSQL 17.12 infrastructure (`compose.local.yaml` on host ports `15432` and `15433`), canonical F0 SQLx migrations (`migrations/gateway/`, `migrations/fake-bank/`), least-privilege RLS/pool-safety verification (`scripts/verify-f0-db.sh`), and CI `postgres-integration` job.
- Minimal pnpm/Node workspace configuration (`package.json`, `pnpm-workspace.yaml`, `.node-version`), `.editorconfig`, `.gitignore`, `.dockerignore`, `.env.example`, and `Makefile`.
- GitHub Actions CI workflow (`.github/workflows/ci.yml`), `CODEOWNERS`, PR template, and issue/ADR/module-assignment templates.

### Pending
- PostgreSQL schemas, SQLx migrations, Docker Compose infrastructure, Supabase sandbox setup, frontend packages, and business modules (intentionally deferred to post-F0 phases).
- License and IP ownership selection (pending founder decision).
