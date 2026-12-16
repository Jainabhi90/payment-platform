# PRD.md — Product & Engineering Requirements (Revision 2.0)

> **Source of Truth:** Faithfully derived from `Payment_Financial_Intelligence_PRD_v2.docx` (Revision 2.0, 16 December 2026).
> **Status:** Partner-review design baseline (`UNVERIFIED` against live implementation, bank access, performance, or legal clearance).
> **Note on Unaccessed Sources:** The earlier Google Doc (`S1`) and Excalidraw board (`S7`) URLs were not directly fetched; Revision 2.0 supersedes conflicting older decisions and consolidates `S1`.

## 1. Product Vision & Custody Boundary

Build a **self-hostable, multi-tenant, non-custodial, UPI-first Payment & Financial Intelligence Platform** (India-first, INR-only V1) combining:
- **A: Direct-to-merchant UPI** — mobile intent / desktop dynamic QR simulation, inquiry, and direct-credit proof.
- **B: Gateway surfaces** — hosted checkout, embedded TypeScript SDK, fixed-amount payment links, refunds, and merchant/admin consoles.
- **C: Payment orchestration** — eligibility-first provider selection, ranked routing, safe retry/fallback, and normalized adapters.
- **Owned Double-Entry Subledger & Settlement** — immutable, balanced merchant-operations subledger and settlement/payout simulation.
- **Owned Two-Leg Reconciliation** — payment-to-provider and settlement-to-bank-credit matching covering all **13 reconciliation outcomes** and maker-checker exception workbench.
- **Financial Intelligence (V2)** — read-only analytical processing over committed facts (DataFusion / Arrow / Parquet).

**Non-Custodial Invariant (`AGREED`):** Startup custody of real merchant funds is excluded. Customer funds must never pass through the startup's own current account. V0 and V1 use virtual money and an independent fake bank only.

## 2. Release Scope Summary

| Release | Scope | Money Boundary |
| :--- | :--- | :--- |
| **V0** | Internal foundation and one complete, recoverable payment-to-reconciliation slice (`G0-01` to `G0-08`). | Fake bank and synthetic data only. |
| **V1** | Complete sandbox product: all A+B+C features, self-serve onboarding, full ledger templates, settlement/payout sim, all 13 recon outcomes, case approvals, operational analytics, and deterministic copilot. | Virtual money only; no live credentials or real statements. |
| **V2** | **V2-I:** Eight read-only financial intelligence capabilities (`FI-01`..`FI-08`). **V2-L:** Separately gated live pilot & expansion (`G2-A`..`G2-F`). | Authorised partners move funds; startup custody excluded. |

**Explicitly Excluded from V1:** Real funds, real bank statements/PII, live banking credentials, startup-held merchant funds, wallet, payment aggregator operation, PAN/CVV handling, real card processing, unapproved dependencies, or a PayVault API dependency.

## 3. Functional Requirements

### 3.1 Self-Serve Onboarding & Tenancy (`ONB-*`, `AUTH-*`)
- `ONB-01`: Signup, email verification, sign-in, recovery, and secure session logout with abuse controls.
- `ONB-02`: Self-serve merchant profile and test tenant creation; sandbox terms and synthetic-data warning; idempotent submission; no manual platform approval.
- `ONB-03`: Provision enabled fake providers; show secret once; masked key IDs visible; secrets never in browser logs.
- `ONB-04`: Persistent onboarding checklist (profile, keys, test checkout, webhook, refund, recon scenario) backed by server evidence.
- `ONB-05`: Invite team members with bounded roles and tenant-scoped permissions; prevent self-escalation.
- `ONB-06`: Readiness register separating `simulated`, `tested`, `unsupported`, and `provider-verified`; live activation disabled in V1.
- `AUTH-01`: Server-side authorization on all paths (list, get, create, export, import, background job, support) + PostgreSQL RLS (non-owner role, transaction-scoped tenant context, composite tenant/mode FKs).
- `AUTH-02`: Separate origins/scopes for admin and checkout; audited support elevation with reason and expiry; redacted audit logs.

### 3.2 Checkout, Payment Links & SDK (`CHK-*`, `LNK-*`, `SDK-*`)
- `CHK-01`: Hosted checkout displays merchant name, exact INR amount, reference, expiry, method, and persistent `SANDBOX / VIRTUAL MONEY` label; server authority over amount/payee.
- `CHK-02`: Simulated mobile UPI intent and desktop dynamic QR; returning from an app never marks an order `PAID`.
- `CHK-03`: Embedded SDK with isolated checkout session, verified `postMessage` origin/sender/schema, and no secret keys in client bundles.
- `CHK-04`: Public status limited to opaque expiring session capability; never exposes evidence payloads, internal notes, or secrets.
- `LNK-01` / `LNK-02`: Fixed-amount links with server-enforced expiry, max verified-payment count, revocation, and transactional last-slot reservation held during `UNKNOWN`.
- `SDK-01`: Typed TypeScript SDK, server example, browser wrapper, API errors, and webhook signature verification example.

### 3.3 Orders, Payments, Verification & State Machines (`PAY-*`, `VER-*`)
- `PAY-01`: Order stores immutable `amount_minor` and `currency` after first dispatch; unique `merchant_reference` per tenant scope; one intent per order, multiple attempts.
- `PAY-02`: Persist `operation_id`, attempt, provider choice, route policy, and idempotency key **before** external dispatch.
- `VER-01`: Only authenticated final inquiry evidence confirms payment in V1 (verify raw signature, trusted key, source, mode, timestamp, order/reference, payee, exact amount/currency, finality).
- `VER-02`: Claim each provider credit identity once in `provider/account/mode` namespace; store normalized evidence and raw SHA-256 hash.
- `VER-03`: Screenshots, SMS/email alerts, user-entered UTR, and frontend redirects are investigation hints only.
- `PAY-03`: Payment, attempt, evidence claim, balanced journal, and outbox event commit atomically in one PostgreSQL transaction.
- `PAY-04`: Genuine second credit is recorded as a separate excess-credit economic event and flagged for review (no second fulfilment).
- **Independent State Dimensions:** Order (`OPEN`, `EXPIRED`, `CLOSED`), Intent (`UNPAID`, `PROCESSING`, `ACTION_REQUIRED`, `FAILED`, `PAID`), Attempt (`CREATED`, `DISPATCHED`, `PENDING`, `UNKNOWN`, `FAILED`, `SUCCEEDED`), Refund (`REQUESTED`, `SUBMITTING`, `PENDING`, `UNKNOWN`, `SUCCEEDED`, `FAILED`, `REJECTED`), Settlement (`EXPECTED`, `SCHEDULED`, `PROCESSING`, `PAID_OUT`, `FAILED`), Recon (`OPEN`, `PARTIAL`, `MATCHED`, `EXCEPTION`), Review Case (`OPEN`, `INVESTIGATING`, `AWAITING_EVIDENCE`, `AWAITING_APPROVAL`, `RESOLVED`, `CLOSED`).

### 3.4 Routing, Idempotency, Concurrency & Webhooks (`RTE-*`, `ADP-*`, `IDM-*`, `CON-*`, `REC-*`, `WHK-*`)
- `RTE-01`..`RTE-04`: Eligibility-before-ranking; frozen route snapshot per attempt; `UNKNOWN` blocks fallback to another provider; versioned error decision table.
- `ADP-01` / `ADP-02`: Provider port (`Capabilities`, `initiatePayment`, `inquirePayment`, `initiateRefund`, `inquireRefund`, optional beneficiary/payout/statement) with normalized output and raw hash. V1 demonstrates >= 2 fake provider identities.
- `IDM-01` / `IDM-02`: Scope by `tenant + mode + operation/route + caller key`; canonical request hash (`409 idempotency_conflict` on body mismatch); transactional reservation.
- `CON-01` / `CON-02`: Ordered row locks / `SERIALIZABLE` with bounded retry; unique economic-event/evidence/inbox/ledger source keys.
- `REC-01` / `REC-02`: Bounded inquiry backoff on `UNKNOWN`; worker lease recovery without unsafe resubmission.
- `WHK-01`..`WHK-05`: Raw-byte HMAC-SHA256 verification, durable inbox triggering inquiry, `SKIP LOCKED` outbox delivery with exponential backoff, audited manual replay, SSRF egress controls (HTTPS outside local test, block private/loopback/metadata IPs).

### 3.5 Refunds, Ledger, Settlement & Reconciliation (`REF-*`, `DSP-*`, `REV-*`, `LED-*`, `SET-*`, `SIM-*`, `IMP-*`, `CAS-*`, `COP-*`)
- `REF-01`..`REF-04`: Full/partial refunds; transactional balance reservation; `UNKNOWN` inquiry; original payment stays `PAID` with separate refunded aggregate (`NONE`, `PARTIAL`, `FULL`).
- `DSP-01` / `REV-01`: Simulated dispute lifecycle and post-payment reversal tracking without fabricated debits.
- `LED-01`..`LED-07`: Balanced journals (`>= 2` lines, equal debit/credit per currency, integer minor units); tenant/mode/book agreement; unique economic event + template version; append-only (no `UPDATE`/`DELETE`); deferred commit validation; atomic with verified money events.
- `SET-01`..`SET-05`, `SIM-01`: Versioned settlement policies/calendars; immutable expected batch lines; separate provider-reported vs actual bank-credit observations; 1:1 and N:1 sum-constrained allocations; fake beneficiary/payout simulation.
- `REC-01`..`REC-04` (Recon), `IMP-01`..`IMP-06`: Two-leg matching; streaming/bounded import parsing with SHA-256 deduplication and quarantine; **all 13 reconciliation outcomes** in V1 (`CLEAN_MATCH`, `TIMING_OPEN`, `SETTLEMENT_LATE`, `FEE_TAX_VARIANCE`, `AMOUNT_VARIANCE`, `MISSING_SETTLEMENT`, `MISSING_PAYMENT`, `DUPLICATE`, `REFUND_MISMATCH`, `DISPUTE_UNPOSTED`, `SETTLEMENT_FAILED`, `REVERSAL_OVERDUE`, `SOURCE_DATA_INVALID`).
- `CAS-01`..`CAS-06`, `COP-01`: Exception queue with deduplicated exposure; maker-checker correction proposals (distinct identities); audited snooze/close; deterministic tenant-scoped V1 copilot.

### 3.6 Experience, Operations & V2 Financial Intelligence (`ADM-*`, `ANA-*`, `NTF-*`, `FI-*`)
- `ADM-01`..`ADM-03`: Admin health, audited tenant support, explicit inquiry/replay/disable (no mark-paid override or raw journal editor).
- `ANA-01`..`ANA-03`, `NTF-01`: Cohort-accurate success rates, ageing, simulated savings labels, and notifications.
- `FI-01`..`FI-08`, `FI-RTE-*`, `FI-ANM-01`, `FI-REC-01`, `FI-COST-01`: V2 read-only DataFusion/Arrow/Parquet intelligence, per-request tenant-scoped sessions, logical-plan validation, and no automatic money authority.

## 4. Non-Functional & Security Requirements

- `DB-01`: Composite tenant+mode scope constraints, integer minor units with range checks, scoped indexes.
- `API-01` / `API-02`: OpenAPI as executable contract; canonical digit-string minor units (`"299900"`); RFC3339 UTC timestamps; stable event IDs and `aggregate_version`.
- `SEC-01` / `SEC-02`: Runtime validation of all inputs, parameterized SQL, rate limits, formula-safe CSV exports, zero PAN/CVV storage.
- **Proposed Sandbox Targets (Not Measured):** 25 create/prepare ops/s sustained for 30 min (4 API vCPU/8 GB RAM, 2 vCPU/4 GB DB), p95 local API `< 300 ms` excluding provider I/O, `5xx < 0.5%`, 100k recon rows `< 10 min`, shared-sandbox RPO `<= 15 min` / RTO `<= 4 hours`.

## 5. Acceptance Gates

- **V0 (`G0-01`..`G0-08`):** Reproducible Docker setup, two-tenant isolation, normal money loop, webhook dedupe, both recon legs, `UNKNOWN` recovery, atomic failure rollback, evidence review.
- **V1 (`G1`):** All retained V1 capabilities evidenced, all 13 recon fixtures passing, fault/load/restore/UX/security tests passed, zero unresolved critical/high findings.
- **V2 (`G2-I1`..`G2-I6`, `G2-A`..`G2-F`):** Independent tracks for V2-I (synthetic analytics) and V2-L (authorised live pilot with partner, legal, RBI/CERT-In residency/logging review, security, finance, and ops gates).

## 6. Unresolved Decisions (`D01`–`D13` + Governance)

- `D01` Product & legal entity name (Pending Founder)
- `D02` Named owners, reviewers, and budget (Pending Founders; M0)
- `D03` V1 operating targets calibration (Post-V0)
- `D04` Ledger chart & accounting policy sign-off (Before full ledger)
- `D05` Routing priorities, circuit, and error mapping (M2)
- `D06` Refund authority & maker-checker thresholds (M2/M3)
- `D07` Identity implementation, MFA, and retention/deletion rules (Shared sandbox)
- `D08` Commercial pricing & merchant validation (Paid pilot)
- `D09` First live bank/PSP partner & rail (G2-A/B)
- `D10` Cloud hosting (AWS Mumbai) & live ops policy (G2-C/F)
- `D11` Future rails, currencies, ERP integrations (Post-pilot)
- `D12` V2 analytics export/checkpoint/tenant contract (Before V2-I)
- `D13` V2 recommendation policy & quotas (Before V2-I)
- **License & IP Ownership:** Open-source vs proprietary license and IP ownership remain **pending founder decisions**.
