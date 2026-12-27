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

### Local HTTP transfer slice (K-002)

The standalone `fake-bank` binary listens on `127.0.0.1:8090` and uses the separate `fake_bank_sandbox` database at `127.0.0.1:15433` as `fakebank_app`. Apply the tracked fake-bank migrations and seed virtual accounts in a disposable local database before starting it with `cargo run --locked -p fake-bank`. Configure one test tenant, one simulated provider and two distinct virtual accounts through `FAKE_BANK_TENANT_ID`, `FAKE_BANK_PROVIDER`, `FAKE_BANK_DEBIT_ACCOUNT` and `FAKE_BANK_CREDIT_ACCOUNT`. Supply the existing local database password as `FAKE_BANK_APP_PASSWORD`. Use two distinct sandbox-only 32-byte keys encoded as hex in `FAKE_BANK_REQUEST_KEY_HEX` and `FAKE_BANK_INQUIRY_KEY_HEX`, plus the inquiry signing key identifier in `FAKE_BANK_KEY_ID`.

- `POST /sandbox/v1/transfers` accepts JSON fields `scope`, `operation_id`, `attempt_id`, `order_id`, `order_reference`, `amount_minor` and `currency`. The operation UUID in canonical lowercase form is also the `Idempotency-Key` header. The amount is a positive INR minor-unit digit string. A successful call returns `operation_id` and `outcome: "accepted"`. Identical retries in the same scope return the same acknowledgment. A changed payload for that operation returns `409 idempotency_conflict`.
- `POST /sandbox/v1/transfers/inquiry` accepts `scope` and the original `operation_id`. The scope on both routes is an object with `tenant_id`, `provider`, `account_id` (the merchant virtual credit account), and `mode: "test"`. All fields must match the server scope. An unknown operation returns `404 operation_unknown` with `is_final: false`. Unavailable storage returns `503 outcome_unavailable`, also non-final. Retry the original operation or inquire about it after a lost response.
- Send `x-fake-bank-timestamp` as canonical UTC epoch seconds and `x-fake-bank-signature` as hex HMAC-SHA256 of the ASCII timestamp, a period, and the exact JSON body bytes. Requests use the request key and allow 300 seconds of skew. Successful inquiry responses use the same byte convention with the separate inquiry key, include `x-fake-bank-key-id`, and repeat the key ID and signed timestamp inside the JSON. The signed response binds the test scope, source (`fake-bank-local`), beneficiary, original operation/attempt/order/reference, INR amount, and stable bank credit ID. Only that response carries final success. An acknowledgment, error, or timeout carries no finality. The caller's `InquiryAuthenticator` must verify the exact signed bytes and match the frozen `ExpectedInquiry` before accepting evidence.
- Machine-readable sandbox-only contract: `contracts/openapi/fake-bank-sandbox.yaml` (separate from `contracts/openapi/v1-core.yaml`). Run acceptance against a fresh disposable local PostgreSQL database per run. Confirmed virtual-balance insufficiency (`bank_virtual_balance_sufficient`) returns `422 insufficient_funds` (`is_final: false` — non-final until durable authenticated rejection policy is approved); any other DB constraint violation or storage error remains `503 outcome_unavailable` (`is_final: false`, unknown/retryable).
