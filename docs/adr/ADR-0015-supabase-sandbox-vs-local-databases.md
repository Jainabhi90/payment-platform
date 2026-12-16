# ADR-0015: Shared Supabase Sandbox vs Independent Local Databases

- **Approval Status:** Approved (PRD Revision 2.0; Supabase provisioning deferred post-F0)

## Context
Founders need fast isolated local testing (including destructive resets and fault injection) alongside a shared sandbox database for team integration and demos.

## Considered Alternatives
1. **Shared Supabase DB for all local dev:** Developers overwrite each other's seed data, migrations, and fault tests; requires constant internet.
2. **Local Docker DBs only:** Harder to share a persistent sandbox state across team members.
3. **Independent local Docker PostgreSQL (Gateway + Fake Bank) + separate Supabase PostgreSQL for shared sandbox:** Best of both worlds.

## Decision
Use **independent local Docker PostgreSQL** instances for local development/CI, and **Supabase PostgreSQL** strictly for the **shared sandbox environment** (with least-privilege runtime roles — never `service_role` in app traffic).

## Consequences
- Local tests and resets remain fast, offline-capable, and isolated.
- Shared sandbox requires separate credential management and strict non-superadmin runtime role configuration.
