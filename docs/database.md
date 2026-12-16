# Database Architecture & Migration Policy

> **Status:** Draft Baseline (F0) — Authoritative reference for PostgreSQL schema rules, tenancy, roles, and migrations. Physical schemas will be created in M0/M1.

## 1. Authoritative Databases

- **Gateway PostgreSQL:** Owns tenancy, orders, payment intents/attempts, evidence claims, idempotency, double-entry ledger, outbox/inbox, settlement, reconciliation, and audit logs.
- **Fake Bank PostgreSQL:** Logically and physically independent database for `apps/fake-bank` (virtual balances, bank references, synthetic statements).
- **Shared Sandbox (Optional Later):** Supabase PostgreSQL may be used for shared sandbox testing, separate from local Docker PostgreSQL ([ADR-0015](adr/ADR-0015-supabase-sandbox-vs-local-databases.md)).

## 2. Role Separation & Least Privilege

| Credential / Role | Purpose | Privileges |
| :--- | :--- | :--- |
| **Migration Role** | Runs versioned SQLx migrations in CI/deploy | DDL (`CREATE`, `ALTER`), table ownership |
| **Gateway Runtime Role** | `apps/api` and `apps/worker` normal traffic | Non-owner; `SELECT`/`INSERT` (plus scoped `UPDATE` on mutable operational tables); **no** `UPDATE`/`DELETE` on `ledger_journals`, `ledger_postings`, `evidence_records`, `audit_events` |
| **Analytics Role (V2)** | V2 export / read-only queries | `SELECT` only on committed source tables; **zero** write privileges |

- **Prohibited:** Never use Supabase `service_role` or PostgreSQL superuser credentials for normal application traffic.

## 3. Multi-Tenancy & Row-Level Security (`DB-01`, `AUTH-01`)

- Every tenant-scoped table includes `tenant_id` and `mode` (`test` | `live`).
- Enforce composite foreign keys `(tenant_id, mode, ...)` so cross-tenant or cross-mode joins are structurally impossible.
- Enable PostgreSQL **Row-Level Security (RLS)** on all tenant-scoped tables, bound to transaction-scoped settings (`SET LOCAL app.tenant_id = ...`, `SET LOCAL app.mode = ...`).
- Background workers must set and reset transaction-scoped tenant context for every leased job.

## 4. Migration Policy

- All migrations live under `migrations/gateway/` and `migrations/fake-bank/` using SQLx versioned `.sql` files.
- Use **expand / migrate / contract** for backward-compatible schema evolution.
- Never edit or delete an already-applied migration.
- Never cascade-delete financial or audit history when a user or team membership is removed.
