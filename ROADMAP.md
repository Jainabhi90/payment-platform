# ROADMAP.md — Delivery Milestones & Gates

> **Planning Note:** Schedule by demonstrable outcomes and evidence gates. Calendar ranges in the PRD (14–24 weeks total across V0–V2) are unvalidated planning hypotheses to be re-estimated after V0.

## Phase F0 — Engineering Foundation (Current)
- Git repository initialization, governance policy, and `chore/f0-engineering-foundation` branch.
- Root documentation, engineering specifications, and 15 Architecture Decision Records (ADRs).
- Minimal Cargo workspace (`apps/api` health skeleton + smoke test), pnpm workspace config, security ignores, and `.env.example`.
- GitHub Actions CI pipeline and PR/issue/ADR templates.

## Phase M0 — Design Baseline & Setup (Next)
- Confirm module owners and finance/security reviewers (`D02`).
- Provision Docker Compose local stack (Gateway PostgreSQL, Fake Bank PostgreSQL, local object storage, mail sink) and SQLx migrations.
- Freeze V0 OpenAPI and event contracts in `contracts/`.

## Phase M1 — V0 Internal Slice (`G0-01` – `G0-08`)
- Minimal self-serve test tenant & two-tenant isolation (`AUTH-01`, `ONB-02`).
- Independent Fake Bank with separate DB and signed inquiry API.
- One complete, recoverable payment-to-reconciliation slice:
  - Order + Intent + Attempt persistence before dispatch (`PAY-01`, `PAY-02`).
  - Atomic `PAID` + evidence claim + balanced capture journal + outbox event (`PAY-03`, `LED-07`).
  - Signed webhook delivery with merchant deduplication.
  - `UNKNOWN` outcome recovery via inquiry without duplicate charge (`G0-06`).
  - Both reconciliation legs on a clean canonical fixture (`G0-05`).

## Phase M2 — V1 Payment Surfaces
- Full self-serve onboarding (`ONB-01`..`ONB-06`), team roles, and key rotation.
- Hosted checkout, embedded TypeScript SDK, fixed-amount payment links with last-slot reservation (`CHK-*`, `LNK-*`, `SDK-*`).
- Multi-provider orchestration with >= 2 fake provider identities, eligibility, ranking, and safe fallback (`RTE-*`, `ADP-*`).
- Full/partial refunds with balance reservation (`REF-*`) and webhook replay/SSRF controls (`WHK-*`).

## Phase M3 — V1 Finance Operations
- Full double-entry ledger templates (fees, tax, refunds, disputes, reversals, excess credit).
- Settlement policies, calendars, batch simulation, and fake beneficiary/payout sim (`SET-*`, `SIM-01`).
- Streaming imports, **all 13 reconciliation outcomes**, maker-checker case workbench, operational analytics, and deterministic copilot (`IMP-*`, `REC-*`, `CAS-*`, `COP-01`, `ADM-*`, `ANA-*`).

## Phase M4 — V1 Release Evidence (`G1`)
- Full fault-injection suite, concurrency races, security/role matrix, accessibility (WCAG 2.2 AA target), load/import benchmarks, and isolated backup/restore drill.

## Phase M5-I — V2 Financial Intelligence (`G2-I1` – `G2-I6`)
- Independent of live bank approval.
- Committed PostgreSQL -> Parquet/manifest export pipeline + DataFusion/Arrow read-only query engine (`FI-01`..`FI-08`).

## Phase M5 / M6 — V2 Gated Live Pilot & Expansion (`G2-A` – `G2-F`)
- Separately gated on written partner/counsel authority, RBI/CERT-In residency/logging review, certified live adapters, AWS Mumbai (if approved) deployment, finance playbooks, and bounded pilot cohort.
