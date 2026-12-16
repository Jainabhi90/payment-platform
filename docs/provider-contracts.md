# Provider Adapter & Fake Bank Contracts

> **Status:** Draft Baseline (F0) — Authoritative reference for `crates/provider-adapters` and `apps/fake-bank`.

## 1. Provider Port (`ADP-01`, `ADP-02`)

Every provider adapter implements a typed port exposing:
- `capabilities()` — supported methods, currencies, amount bounds, authenticated inquiry, idempotent initiation/refund, signed callbacks, finality semantics, statement export, beneficiary/payout support.
- `initiate_payment(cmd)` — requires stable `operation_id` / `idempotency_key`, `tenant_id`, `mode`, `amount_minor`, `currency`, `order_ref`, timeout budget.
- `inquire_payment(query)` — authenticated finality check using original operation/reference identity.
- `initiate_refund(cmd)` / `inquire_refund(query)` — idempotent refund execution and inquiry.
- Optional: `register_beneficiary`, `initiate_payout`, `fetch_statement` (returns `capability_unsupported` if absent).

**Normalization:** Adapters return normalized status (`PENDING` | `UNKNOWN` | `FAILED` | `SUCCEEDED`), finality boolean, raw-code mapping, `mode`, `observed_at`, `provider_timestamp`, and raw-body SHA-256 hash. Provider URLs and wire payloads never leak into `crates/domain`.

## 2. Routing & Error Decision Table (`RTE-01` – `RTE-04`)

1. **Eligibility first:** Filter by tenant enablement, `mode`, rail/method, currency, amount bounds, operation support, and provider health freshness.
2. **Ranking:** Deterministic priority + configurable tie-break; freeze policy version and candidate snapshot on the attempt.
3. **Retry / Fallback:** Only definitive no-credit failure or proven never-dispatched state allows trying another provider. `UNKNOWN` or timeout **never** triggers fallback.

## 3. Independent Fake Bank (`apps/fake-bank`)

- Runs as an independent process with its own PostgreSQL database, seeded virtual accounts, and signing keys.
- Supports at least two distinct simulated provider identities in V1.
- Exposes fault-injection controls (dropped response, delayed finality, amount/payee mismatch, duplicate credit) **strictly in sandbox/dev builds** — never compiled or enabled in live builds.
