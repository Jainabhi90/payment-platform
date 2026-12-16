# ROLES.md — Module Ownership, Dependencies & Handoff Rules

> **Status:** Draft Ownership Framework. The founding team consists of three members. Final module assignments, finance/security reviewer designations, and GitHub handles for the other two founders remain **unassigned** pending founder confirmation (`D02`).

## 1. Team & Governance Structure

- **Founding Team Size:** 3 members.
- **Known GitHub Identity:** `@Jainabhi90` (Abhi). Other two founder GitHub identities are not yet recorded.
- **Dual-Reviewer Policy for Financially Sensitive Changes:** Any change touching payment state machines, evidence verification, ledger posting templates, refunds, settlement, reconciliation, tenant isolation/RLS, or money arithmetic **must** be reviewed and approved by **both** non-author team members.
- **Maker-Checker Separation:** In both code review and operational workflows, maker and approver must be distinct identities.

## 2. Module Ownership Matrix

| Module | Code Path (Planned) | Primary Owner | Secondary / Reviewer | Upstream Dependencies | Downstream Consumers |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **F0 / Repo, CI & Infra** | `.github/`, `infrastructure/`, `scripts/` | *Unassigned* | *Unassigned* | None | All modules |
| **Identity & Tenancy** | `crates/domain`, `crates/database`, `apps/api` | *Unassigned* | *Unassigned* | PostgreSQL, RLS policy | All tenant-scoped modules |
| **Payment Engine** | `crates/domain`, `crates/application` | *Unassigned* | *Unassigned* | Tenancy, Routing, Verification | Checkout, Links, Ledger, Recon |
| **Routing Engine** | `crates/domain`, `crates/application` | *Unassigned* | *Unassigned* | Tenancy, Provider Adapters | Payment Engine |
| **Verification Engine** | `crates/domain`, `crates/provider-adapters` | *Unassigned* | *Unassigned* | Provider Adapters | Payment Engine, Refunds |
| **Ledger Engine** | `crates/domain`, `crates/database` | *Unassigned* | *Unassigned* (Finance Reviewer req.) | Payment, Refunds, Settlement | Reporting, Recon, Exports |
| **Webhook & Outbox Engine** | `apps/worker`, `crates/database` | *Unassigned* | *Unassigned* | Payment, Refunds, Recon | Merchant Servers |
| **Refund Engine** | `crates/domain`, `crates/application` | *Unassigned* | *Unassigned* | Payment, Ledger, Adapters | Settlement, Recon |
| **Settlement & Payout Sim** | `crates/domain`, `crates/application` | *Unassigned* | *Unassigned* | Payment, Refunds, Ledger | Recon, Merchant UI |
| **Reconciliation & Cases** | `crates/domain`, `crates/application` | *Unassigned* | *Unassigned* (Finance Reviewer req.) | Imports, Ledger, Settlement | Consoles, Copilot |
| **Fake Bank Simulator** | `apps/fake-bank`, `migrations/fake-bank/` | *Unassigned* | *Unassigned* | Independent Fake Bank DB | Provider Adapters, Tests |
| **Frontend & TypeScript SDK** | `apps/merchant-web`, `apps/admin-web`, `apps/checkout-web`, `packages/` | *Unassigned* | *Unassigned* | OpenAPI Contracts, API | Merchants, Payers, Operators |
| **Financial Intelligence (V2)** | `apps/analytics-worker` (V2) | *Unassigned* | *Unassigned* (Security + Analytics Reviewer) | Committed PG Exports | V2 Analytics UI & Query API |

## 3. Reviewer Responsibilities

1. **Technical / Architecture Reviewer:** Verifies hexagonal boundaries, no blocking I/O in async paths, idempotency, locking, and OpenAPI contract parity.
2. **Finance Systems Reviewer:** Verifies minor-unit exact arithmetic, balanced journal templates, immutable postings, reversal lineage, and all 13 reconciliation outcomes.
3. **Security Reviewer:** Verifies tenant isolation (server auth + RLS), raw-byte signature checks, SSRF protections, secret redaction, and absence of unapproved dependencies.
4. **QA / Release Reviewer:** Verifies reproducible fault-injection tests, economic count/sum assertions, and evidence attachment before milestone gates (`G0`, `G1`, `G2`).

## 4. Handoff Rules

- No module handoff is complete without:
  1. Updated OpenAPI / event contracts in `contracts/`.
  2. Unit, property, and PostgreSQL integration tests covering failure and concurrency cases.
  3. Updated documentation in `docs/` if behaviour or state transitions changed.
  4. Explicit disclosure of any `UNVERIFIED` assumptions or pending dependencies.
- To assign a module, use the `.github/ISSUE_TEMPLATE/module_assignment.md` template and update this table via PR.
