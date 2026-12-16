# SECURITY.md — Security Policy & Controls

## 1. Security Posture & Scope

- **Current Phase:** F0 Engineering Foundation (pre-implementation).
- **V0 / V1 Boundary:** Sandbox and virtual money only. No real funds, live banking credentials, PAN/CVV data, or production customer PII are permitted in V0/V1.
- **Non-Custodial Principle:** The platform must never independently hold or custody merchant funds.

## 2. Trust Boundaries

1. **Browser / Checkout:** Untrusted for payment truth. Cannot set amount/payee or mark orders `PAID`. Isolated origin from Admin console; publishable key + opaque expiring session capability only.
2. **Merchant Server:** Authenticated via scoped secret keys (`sk_test_*` in sandbox). Webhooks signed with HMAC-SHA256 over `timestamp + "." + raw_body`.
3. **Gateway Core & PostgreSQL:** Enforces server-side RBAC, Row-Level Security (RLS) with non-owner application role, transaction-scoped tenant context, and composite `tenant + mode` foreign keys.
4. **Independent Fake Bank / Live PSP (V2):** Separate credentials, separate database, raw-body signature verification, authenticated inquiry before finality.
5. **V2 Analytics:** Read-only derived Parquet/DataFusion layer; zero write privileges on OLTP money tables; per-request tenant-scoped sessions and logical-plan inspection.

## 3. Credential & Environment Hygiene

- **Ignore rules:** `.env*` (except `.env.example`), private keys (`*.pem`, `*.key`), bank/Supabase credentials, DB dumps, and local Parquet datasets are gitignored.
- **Role separation:** Runtime application credentials must be least-privilege non-owner roles. Migration credentials are separate and used only during migrations.
- **Prohibited:** Never use Supabase `service_role` keys or PostgreSQL superuser credentials for normal application traffic. Never allow direct browser writes to financially sensitive tables.
- **Rotation:** Sandbox keys must support creation, rotation with overlap window, and immediate revocation.

## 4. Required Security Checks

- **Pre-commit:** Run `gitleaks` on staged changes.
- **Pre-merge / deploy:** Run `semgrep` and `trivy`, review findings, and attach results.
- **CI:** Automated secret scanning, dependency vulnerability auditing, and strict Clippy/lint checks.

## 5. Reporting a Vulnerability

**Do NOT open a public GitHub issue for security vulnerabilities.**

If you discover a security issue, secret exposure, or tenant-isolation flaw:
1. Report it privately to the founding engineering team via direct encrypted/private channel (or GitHub Private Vulnerability Reporting once enabled in repository settings).
2. Include steps to reproduce, affected component/branch, and potential impact.
3. Do not disclose details publicly until a fix and rotation (if applicable) are verified.
