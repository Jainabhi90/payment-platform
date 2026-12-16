# ADR-0008: Multi-Tenant Isolation Strategy

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
A multi-tenant payment platform must guarantee that no tenant can read, mutate, or export another tenant's orders, keys, journals, or analytics, nor mix `test` and `live` data.

## Considered Alternatives
1. **Application-layer `WHERE tenant_id = $1` only:** Single missed query or join leaks data.
2. **Database-per-tenant:** Operational and migration explosion for self-serve onboarding.
3. **Defense-in-depth (Server RBAC + Composite `(tenant_id, mode)` FKs + PostgreSQL RLS):** Shared schema with database-enforced isolation.

## Decision
Enforce **server-side authorization** on every API/worker/support path, **composite `(tenant_id, mode)` foreign keys**, and **PostgreSQL Row-Level Security (RLS)** using a non-owner runtime role and transaction-scoped tenant context.

## Consequences
- Strong structural protection against cross-tenant and cross-mode leaks.
- Every worker job and integration test must explicitly establish transaction-scoped tenant context.
