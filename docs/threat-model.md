# Threat Model & Security Controls

> **Status:** Draft Baseline (F0) — Design-level threat model from PRD §09. No penetration test or code audit has been performed.

| Threat | Primary Controls | Required Verification |
| :--- | :--- | :--- |
| **Forged or replayed bank evidence** | Raw-byte HMAC/signature check, trusted key IDs, `mode`/source binding, replay window, authenticated inquiry, unique credit claim | Mutated signature/body and cross-mode replay tests |
| **Tenant isolation failure** | Server RBAC on all endpoints/jobs, PostgreSQL RLS, composite `(tenant_id, mode)` FKs, worker context hygiene, audited support elevation | Two-tenant permission matrix, direct-object access, export & worker reuse tests |
| **Secret / session theft** | `HttpOnly` Secure cookies, `SameSite`/CSRF protection, separate checkout/admin origins, MFA for privileged roles, scoped keys, redacted logs | Origin/session isolation tests; `gitleaks` secret scans |
| **Duplicate charge or refund** | Persist-before-dispatch, stable provider idempotency, locked reservations, `UNKNOWN` blocks fallback, unique economic-event keys | Concurrency races and fault-injection asserting economic counts/sums |
| **Webhook SSRF / callback hijack** | HTTPS outside local test, post-DNS IP filtering (block private/loopback/metadata), redirect disabled, signed events | Metadata/private IP and DNS-rebinding fixtures |
| **Import or export abuse** | Streaming/bounded parser, size/row/encoding limits, SHA-256 quarantine, formula-safe CSV export | Malicious header/encoding/formula-injection fixtures |
| **Financial insider abuse** | No mark-paid override, append-only journals/evidence, distinct maker-checker approval, protected audit logs | Maker == approver rejection tests |
| **Analytics leakage (V2)** | Per-request DataFusion session with only tenant-authorised manifests, logical-plan inspection, no DDL/DML/arbitrary file reads | Cross-tenant, malicious SQL/plan, and quota exhaustion tests (`G2-I3`) |
| **Supply chain / container** | Approved dependencies only ([ADR-0013](adr/ADR-0013-dependency-approval.md)), lockfiles, `semgrep`, `trivy`, minimal non-root runtime | CI and pre-merge scan reviews |
