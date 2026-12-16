# AGENTS.md — Engineering & AI Agent Operating Contract

This file defines mandatory rules for every engineer and AI coding agent operating in `payment-platform`.

## 1. Mandatory Reading Order

Before proposing or writing code, read in order:
1. [README.md](README.md) — current status and scope
2. [AGENTS.md](AGENTS.md) — this contract
3. [PRD.md](PRD.md) — authoritative product & engineering requirements
4. [ARCHITECTURE.md](ARCHITECTURE.md) — module boundaries, trust boundaries, and invariants
5. [ROLES.md](ROLES.md) — module ownership and review boundaries
6. Relevant specs in [docs/](docs/) and ADRs in [docs/adr/](docs/adr/)

## 2. Project Context

- **Product:** Self-hostable, multi-tenant, non-custodial, UPI-first Payment & Financial Intelligence Platform.
- **Scope:** V0 and V1 are **sandbox-only**. V2 introduces read-only financial intelligence and separately gated live integrations.
- **Custody rule:** The platform must **never** independently take custody of real merchant funds.

## 3. Approved Technology Stack

- **Backend:** Rust, Axum, Tokio, SQLx, PostgreSQL, Serde, Reqwest, Tracing.
- **Frontend & SDK:** Next.js, TypeScript, pnpm workspace.
- **Analytics (V2 only):** Apache DataFusion, Apache Arrow, Apache Parquet.
- **Infrastructure & CI:** Cargo workspace, REST/OpenAPI, GitHub Actions, Docker Compose (configured separately), SQLx migrations, PostgreSQL-backed durable jobs, Supabase PostgreSQL (shared sandbox), AWS Mumbai (later approved stage only).

## 4. Architecture Restrictions

- **Modular monolith** with hexagonal boundaries (ports and adapters), explicit state machines, and transactional outbox.
- **Prohibited without explicit approval:** Redis, Kafka, Kubernetes, microservices split, additional databases, Elasticsearch, paid services, or any PayVault API dependency.
- **Domain isolation:** Domain crates must never depend on HTTP frameworks (`axum`), provider wire payloads, `reqwest`, or `datafusion`.
- **Fake bank independence:** `apps/fake-bank` must maintain its own database, balances, and signing keys. The gateway must never manufacture bank evidence from gateway tables.
- **OLTP/OLAP separation:** Analytics is strictly derived and read-only. It must never write to payment, evidence, ledger, or outbox tables.

## 5. Module Ownership & Edit Boundaries

- Respect module boundaries in [ROLES.md](ROLES.md).
- Do not bypass application commands or ledger posting templates with raw SQL mutations on financial tables.
- Do not add `apps/` or `crates/` outside the approved structure without an ADR.

## 6. Coding Standards

- Follow [docs/engineering-standards.md](docs/engineering-standards.md).
- **Minimalism:** Make the smallest complete change that solves the task. Avoid speculative abstractions or unused wrappers.
- **Rust discipline:**
  - Documented MSRV and locked `Cargo.lock`.
  - No `unwrap()` or `expect()` in money or request-handling paths.
  - No unchecked numeric casts (`as i64`, `as u64`) on money values.
  - No blocking I/O inside Tokio async tasks.
  - Explicit typed errors; never leak raw SQL, stack traces, or secrets in API responses.
- **TypeScript discipline:** Strict mode, OpenAPI-aligned types, no secret keys in browser bundles.

## 7. Financial Correctness Rules (Non-Negotiable)

1. **Exact money representation:** Authoritative money calculations must use checked integer minor units (`i64` storage, `i128` intermediates with checked conversion) or explicitly approved exact decimal representations. **Never** use floating-point arithmetic (`f32`/`f64`) for authoritative financial amounts.
2. **Verified finality only:** Never mark a payment `PAID` using unverified frontend events, redirects, screenshots, SMS/email alerts, or customer-entered UTRs.
3. **Unknown outcome safety:** `UNKNOWN` payment or refund outcomes must **never** trigger unsafe retries through another provider. Only definitive no-credit failure or proven never-dispatched state permits a new attempt.
4. **Immutable ledger:** Posted financial journals and lines must be immutable (append-only). No `UPDATE` or `DELETE` by application roles.
5. **Reversals & adjustments:** Financial corrections require separate, linked reversal or adjustment entries with evidence and independent maker-checker approval.
6. **Atomic commit:** Verified payment state transition, evidence claim, balanced ledger journal, and outbox event must commit in one PostgreSQL transaction.
7. **Idempotency:** Every financial command, webhook event, and economic posting must be idempotent within its `tenant + mode` scope.
8. **Tenant isolation:** Every tenant must be strictly isolated across API, workers, database (RLS + composite scope), and analytics.
9. **Fake-bank independence:** Fake-bank financial records must remain independent from gateway records.
10. **Analytics isolation:** Analytics must never directly mutate payment or ledger records.
11. **Sandbox isolation:** Sandbox activity must never access live payment rails or live credentials.

## 8. Database Migration Policy

- All schema changes use version-controlled SQLx migrations under `migrations/`.
- Follow expand/migrate/contract for backward-compatible changes.
- Never rewrite or delete already-applied migrations or erase committed money history.
- Runtime application roles must be non-owner, least-privilege roles; migration credentials are separate from runtime credentials.

## 9. Security Rules

- Follow [SECURITY.md](SECURITY.md) and [docs/threat-model.md](docs/threat-model.md).
- Never commit `.env` files, private keys, bank credentials, or Supabase credentials.
- Never use Supabase `service_role` or unrestricted PostgreSQL superuser credentials for normal application traffic.
- Financially sensitive tables must never be directly writable from browsers.
- Validate all untrusted inputs at trust boundaries (API, webhooks, CSV/file imports, SDK `postMessage`).
- Before every commit, run `gitleaks` on staged changes (or document if unavailable locally and verify in CI). Before merge/deploy, run `semgrep` and `trivy`.

## 10. Testing Requirements

- Follow [docs/testing-strategy.md](docs/testing-strategy.md).
- Test economic outcomes (row counts, exact minor-unit sums, ledger balance, idempotency, race conditions), not just HTTP status codes.
- Never skip tests, weaken assertions, or use `continue-on-error` to hide failures.

## 11. Dependency Approval Policy

- **Never add a dependency** (Rust crate, npm package, external service, or GitHub Action) without explicit user/founder approval.
- See [docs/adr/ADR-0013-dependency-approval.md](docs/adr/ADR-0013-dependency-approval.md).

## 12. Git & Pull Request Workflow

- All changes go through short-lived feature branches (e.g., `feat/PAY-001-payment-intent`, `fix/LED-004-journal-validation`, `docs/...`, `chore/...`).
- Use **Squash and merge** PRs into `main`; delete merged branches.
- No enforced branch protection, required approvals, mandatory status checks, or `CODEOWNERS` enforcement: any collaborator with write access may merge independently.
- Keep CI, tests, and security scans enabled as non-blocking checks; review results before merging.
- Never force-push `main`, rewrite shared history, or delete `main`.

## 13. Definition of Done

A task is done only when:
- Scope matches the request and adheres to [PRD.md](PRD.md) and [ARCHITECTURE.md](ARCHITECTURE.md).
- Formatting, linting, build, and tests pass without suppressed warnings or relaxed assertions.
- Security scans (`gitleaks`, and `semgrep`/`trivy` before merge) are run or explicitly reported if unavailable.
- Documentation and contracts are updated alongside code.
- Any untested, incomplete, or blocked work is explicitly disclosed.

## 14. Prohibited Operations

- Adding unapproved dependencies, Redis, Kafka, Kubernetes, or microservices.
- Using floating-point arithmetic for money.
- Marking payments `PAID` from client callbacks or unverified evidence.
- Force-pushing `main`, deleting `main`, or exposing secrets/credentials.
- Claiming unrun tests, unverified documents, or production readiness.

## 15. Mandatory Disclosure

You **must** explicitly disclose any untested paths, incomplete specifications, missing local tools, unverified external documents, or blocked steps in every report.
