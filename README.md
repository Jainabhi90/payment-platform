# Payment & Financial Intelligence Platform

> **Status:** F0 Engineering Foundation (Pre-V0). No business modules, database schemas, or Docker infrastructure are implemented yet. V0 and V1 are **sandbox-only**; the platform never independently takes custody of real merchant funds.

## 1. Project Overview

A self-hostable, multi-tenant, non-custodial, UPI-first **Payment & Financial Intelligence Platform** built for India-first online merchants (with initial discovery focused on education and similar online businesses).

The platform unifies:
1. **Direct-to-merchant UPI acceptance (A)** — mobile intent / desktop dynamic QR simulation, authenticated inquiry, and direct-credit reconciliation.
2. **Payment gateway & checkout surfaces (B)** — hosted checkout, embedded TypeScript SDK, fixed-amount payment links, refunds, and merchant/admin consoles.
3. **Payment orchestration (C)** — eligibility-first provider selection, ranked routing, safe retry/fallback, and independent provider adapters.
4. **Owned double-entry ledger & settlement** — immutable, balanced subledger journals, expected settlement schedules, and payout simulation.
5. **Owned two-leg reconciliation** — payment-to-provider and settlement-to-bank-credit matching covering all 13 reconciliation outcomes and maker-checker exception resolution.
6. **Financial intelligence (V2)** — isolated, read-only analytical processing over committed facts using Apache Arrow, Parquet, and DataFusion.

## 2. Product Scope

- **V0 (Internal Slice):** Reproducible local environment, tenancy boundary, minimal self-serve test setup, independent fake bank, atomic payment/ledger/outbox commit, and both reconciliation legs on a clean fixture.
- **V1 (Complete Sandbox):** All A+B+C capabilities, self-service merchant onboarding, full ledger templates, settlement/payout simulation, imports, all 13 reconciliation outcomes, maker-checker case workbench, and operational analytics/deterministic copilot. Virtual money only.
- **V2 (Intelligence & Gated Live Pilot):** Eight read-only financial intelligence capabilities (DataFusion/Arrow/Parquet) and independently gated live pilot/expansion subject to partner, legal, security, and operational approvals (`G2-A` through `G2-F`).

See [PRD.md](PRD.md) and [ROADMAP.md](ROADMAP.md) for full scope and release gates.

## 3. Technology Stack

| Layer | Approved Selection |
| :--- | :--- |
| **Backend** | Rust, Axum, Tokio, SQLx, Serde, Reqwest, Tracing |
| **Database** | PostgreSQL (OLTP authoritative store; SQLx migrations; Postgres-backed durable jobs) |
| **Shared Sandbox DB** | Supabase PostgreSQL (separate from local Docker DBs; not yet provisioned) |
| **Frontend & SDK** | Next.js, TypeScript, pnpm workspace |
| **Analytics (V2)** | Apache DataFusion, Apache Arrow, Apache Parquet (read-only, derived) |
| **Contracts & CI** | REST + OpenAPI, GitHub Actions, Docker Compose (configured separately) |
| **Later Cloud Option** | AWS Mumbai (only at a later approved deployment stage) |

## 4. Architecture Summary

The system is a **modular monolith** with **hexagonal architecture (ports and adapters)**, **explicit state machines**, **event-driven processing**, and a **transactional outbox**:
- **Single transactional core:** Payment state, verified evidence claims, double-entry ledger journals, and outbox events commit atomically in PostgreSQL.
- **Independent fake bank:** Runs with its own database, balances, and signed APIs; the gateway never manufactures bank evidence from its own payment rows.
- **OLTP / OLAP separation:** PostgreSQL owns financial truth. V2 analytics reads immutable Parquet exports/manifests via DataFusion and never writes to money tables.

See [ARCHITECTURE.md](ARCHITECTURE.md) for boundaries, lifecycle, and Mermaid diagrams.

## 5. Repository Navigation

```text
payment-platform/
├── .github/            # CI workflows, PR/issue templates, CODEOWNERS
├── apps/
│   └── api/            # Minimal Axum API skeleton (/healthz)
├── crates/             # Planned Rust workspace crates (domain, application, database, etc.)
├── packages/           # Planned TypeScript packages (sdk, api-types, ui)
├── migrations/         # Planned SQLx migrations (gateway/, fake-bank/)
├── contracts/          # Planned OpenAPI, event, and provider contracts
├── docs/               # Engineering specifications and ADRs (docs/adr/)
├── tests/              # Planned cross-module & fault-injection suites
├── benchmarks/         # Planned Criterion / analytics benchmarks
├── infrastructure/     # Planned Docker Compose & deployment configs
└── scripts/            # Planned developer & verification scripts
```

Directories marked *planned* are documented in [ARCHITECTURE.md](ARCHITECTURE.md) and [docs/local-development.md](docs/local-development.md) and do not yet contain business modules.

## 6. Development Prerequisites

Verified local toolchain baseline at F0:
- **Rust:** `1.100.1` (`rustc` / `cargo` via `rustup`, pinned in `rust-toolchain.toml`)
- **Node.js:** `v22.23.3` (pinned in `.node-version`)
- **pnpm:** `12.3.4`
- **Git:** `main` + feature-branch workflow

Optional/CI security & linting tools (not installed in the initial local shell; see *Setup Blockers*):
- `gitleaks` (pre-commit secret scan)
- `semgrep` and `trivy` (pre-merge/deploy SAST and container/dependency scan)
- `gh` (GitHub CLI for PRs and governance)

## 7. Available Commands

Via `Makefile` or direct CLI:
- `make fmt` / `cargo fmt --all` — format Rust workspace
- `make fmt-check` / `cargo fmt --all -- --check` — verify Rust formatting
- `make lint` / `cargo clippy --workspace --all-targets --locked -- -D warnings` — strict Clippy lints
- `make test` / `cargo test --workspace --locked` — run Rust workspace tests
- `make build` / `cargo build --workspace --locked` — build Rust workspace
- `make check` — run formatting check, Clippy, tests, and build
- `make docker-up` / `make docker-down` / `make docker-status` / `make docker-logs` — manage local PostgreSQL 17 containers (`compose.local.yaml`, ports `15432` & `15433`)
- `make db-migrate` / `make db-verify` — apply canonical F0 migrations and verify roles, RLS, pool safety, and fake-bank separation

## 8. Current Development Status

- **Phase F0 (Engineering Foundation + Local DB Integration):**
  - **Implemented & Verified:** Cargo workspace (`apps/api` with `GET /healthz` + smoke test), root governance docs, engineering specs, 15 ADRs, `compose.local.yaml` (PostgreSQL 17.12 on host ports `15432` and `15433`), canonical F0 SQLx migrations (`migrations/gateway/`, `migrations/fake-bank/`), least-privilege roles + RLS + pool-safety verification, isolated backup/restore test, and GitHub Actions CI (Rust + Security + PostgreSQL 17 integration).
  - **Not yet implemented:** V0 business modules (payment engine, ledger postings, reconciliation, fake-bank API), Next.js frontend apps, and V2 analytics.

## 9. Setup Blockers & Pending Decisions

- **GitHub repository visibility:** Currently **public** (reported during F0); requires founder decision/action to revert to **Private** per `F0-GIT-02`.
- **Supabase MCP / Remote Schema:** `supabase_mcp` is unauthenticated in the current session (`404 No such refresh token found`); remote `gfwbcugcycnezguxwfts` (`ap-south-1`, PostgreSQL `17.12`) schema parity has not yet been verified.
- **Local tools missing in current environment:** `gh`, `sqlx-cli`, `gitleaks`, `semgrep`, `trivy`, and `cargo-audit` are not installed locally (`psql`, `pg_dump`, `pg_restore` are available).
- **License & IP:** Open-source or proprietary license and IP ownership are **pending founder decisions** (do not assume MIT/Apache).
- **Module ownership:** Final module owners among the three-member founding team remain unassigned in [ROLES.md](ROLES.md).

## 10. Detailed Documentation

- [AGENTS.md](AGENTS.md) — Rules for AI agents and engineers working in this repo
- [ARCHITECTURE.md](ARCHITECTURE.md) — System architecture, boundaries, and diagrams
- [PRD.md](PRD.md) — Authoritative Product & Engineering Requirements (Revision 2.0)
- [ROLES.md](ROLES.md) — Module ownership map, dependencies, and handoff rules
- [CONTRIBUTING.md](CONTRIBUTING.md) — Branching, commits, PRs, and review policy
- [SECURITY.md](SECURITY.md) — Security policy, trust boundaries, and vulnerability reporting
- [ROADMAP.md](ROADMAP.md) — V0, V1, and V2 milestones and gates
- [CHANGELOG.md](CHANGELOG.md) — Versioned change history
- [docs/](docs/) — Detailed engineering specs and [ADRs](docs/adr/)
