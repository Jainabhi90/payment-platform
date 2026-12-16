# ARCHITECTURE.md

> **Status:** Authoritative F0 Architecture Baseline (derived from `Payment_Financial_Intelligence_PRD_v2.docx`). Implementation modules are not yet built.

## 1. System Context

The platform is a **self-hostable, multi-tenant, non-custodial, UPI-first Payment & Financial Intelligence Platform**. It connects direct-to-merchant UPI acceptance (A), gateway checkout/links/SDK (B), and payment orchestration (C) over a single shared money model, owned double-entry subledger, and owned two-leg reconciliation engine.

```mermaid
flowchart LR
    MerchantServer["Merchant Server"] -->|"REST API + Secret Key"| GatewayAPI["Gateway API (Rust / Axum)"]
    PayerBrowser["Payer Browser / Checkout"] -->|"Isolated Origin + Session Cap"| GatewayAPI
    MerchantConsole["Merchant & Admin Consoles (Next.js)"] -->|"Session + CSRF"| GatewayAPI

    GatewayAPI <-->|"SQLx Transactions"| GatewayDB[("Gateway PostgreSQL\n(OLTP Truth)")]
    Worker["Durable Workers (Tokio)"] <-->|"SKIP LOCKED / Outbox"| GatewayDB

    Worker -->|"Signed Adapter Calls"| FakeBank["Independent Fake Bank\n(V0/V1 Sandbox)"]
    FakeBank <--> FakeBankDB[("Fake Bank PostgreSQL\n(Independent State)")]
    Worker -.->|"V2 Gated Live Only"| LivePSP["Authorised Live PSP / Bank"]

    GatewayDB -->|"V2 Committed Export"| Parquet["Parquet + Manifests"]
    Parquet -->|"Read-Only"| DataFusion["DataFusion / Arrow\n(V2 Analytics)"]
```

## 2. Modular Monolith & Hexagonal Architecture

The backend is a **modular monolith** structured with **hexagonal architecture (ports and adapters)**:
- **Consistency boundary:** API and workers share one PostgreSQL transactional core so payment state, evidence claims, ledger postings, and outbox events commit atomically.
- **Process deployment:** API (`apps/api`), background workers (`apps/worker`), independent fake bank (`apps/fake-bank`), and V2 analytics (`apps/analytics-worker`) run as separate processes from the same Cargo workspace.
- **No microservices/broker sprawl:** No Kafka, Redis, or Kubernetes in baseline.

## 3. Module Boundaries & Dependency Directions

```mermaid
flowchart TD
    Edge["apps/api & apps/worker\n(HTTP, Auth, Job Loops)"] --> App["crates/application\n(Use Cases, Orchestration)"]
    App --> Domain["crates/domain\n(Money, State Machines, Ledger Rules)"]
    App --> Ports["Provider & Storage Ports\n(Traits)"]
    Adapters["crates/provider-adapters"] -.->|"implements"| Ports
    DB["crates/database\n(SQLx Repos, RLS Context)"] -.->|"implements"| App
    Contracts["crates/contracts\n(OpenAPI / Event DTOs)"] --> Edge
```

| Module | Owns | Boundary / Failure Rule |
| :--- | :--- | :--- |
| **Identity & Tenancy** | Profiles, memberships, roles, API keys, onboarding | Never trust client-supplied tenant as authority. |
| **Payment Engine** | Orders, intents, attempts, transitions, link reservations | Only verified final evidence establishes `PAID`. |
| **Routing Engine** | Eligibility filters, ranked candidates, policy versions | Cannot dispatch a second charge from `UNKNOWN`. |
| **Verification Engine** | Signature checks, normalized evidence, credit claims | Mismatch opens review; no optimistic credit. |
| **Ledger Engine** | Accounts, journals, postings, template versions | Append-only; commits with verified money event. |
| **Webhook Engine** | Inbound inbox, outbound outbox, deliveries, replay | At-least-once delivery; deduplicated effects. |
| **Refund Engine** | Requests, balance reservations, provider refund status | Concurrent refunds respect refundable balance. |
| **Settlement Engine** | Expected schedules, batches, reserves, payout sim | Capture is independent of settlement. |
| **Reconciliation Engine** | Imports, runs, claims, matches, 13 outcomes, cases | Never rewrites payment status. |
| **Operations & Reporting** | Read models, maker-checker approvals, audit, copilot | No hidden write path into financial records. |
| **Financial Intelligence (V2)** | Derived snapshots, DataFusion queries, recommendations | Strictly read-only; payment core stays independent. |

**Dependency rule:** `crates/domain` depends on no I/O, HTTP, SQLx, Reqwest, or DataFusion crates.

## 4. Payment Lifecycle & Atomic Commit

```mermaid
sequenceDiagram
    participant M as Merchant Server
    participant G as Gateway API / Worker
    participant DB as Gateway PostgreSQL
    participant B as Fake Bank (Independent)

    M->>G: POST /v1/orders (Idempotency-Key)
    G->>DB: Persist Order + Intent (UNPAID)
    M->>G: POST /v1/payments/{id}/attempts
    G->>DB: Persist Attempt + Operation Key + Dispatch Job
    G->>B: Idempotent Debit/Credit Request
    alt Response Lost
        G->>DB: Attempt = UNKNOWN (blocks fallback)
    end
    G->>B: Signed Inquiry (Original Operation Key)
    B-->>G: Signed Final Evidence
    G->>DB: BEGIN TX: Lock Intent + Claim Evidence + PAID + Balanced Journal + Outbox Event -> COMMIT
    G->>M: Signed Webhook (payment.paid)
```

- **State dimensions are independent:** Order, Payment Intent, Payment Attempt, Refund, Settlement, Reconciliation, and Review Case each have their own state machine (see [docs/payment-lifecycle.md](docs/payment-lifecycle.md)).
- **No distributed 2PC:** Persist before dispatch, use durable provider idempotency keys, and inquire on `UNKNOWN`.

## 5. Provider Adapter Boundaries & Fake Bank Independence

- Provider URLs, wire payloads, and raw error codes stay inside `crates/provider-adapters`.
- Adapters normalize responses into canonical status, finality, timestamps, and raw-body SHA-256 hash.
- **Fake Bank (`apps/fake-bank`)** owns a separate PostgreSQL database, virtual account balances, and signing keys. Dev fault-injection endpoints must never ship in a live build.

## 6. Transactional Outbox & Durable Jobs

- Outbox events (`payment.paid`, `payment.failed`, `refund.updated`, etc.) are inserted in the **same** PostgreSQL transaction as the payment state and ledger journal.
- Workers lease jobs using `SKIP LOCKED` with lease expiry and bounded exponential backoff.
- Inbound webhooks enter a durable inbox after raw-byte signature verification and trigger authenticated inquiry rather than trusting webhook payloads alone.

## 7. Ledger & Reconciliation Architecture

- **Owned Double-Entry Subledger:** Merchant operations subledger (not a corporate GL, wallet, or custody proof). Every journal has `>= 2` lines and balanced debits/credits per currency in checked integer minor units.
- **Two-Leg Reconciliation:**
  - **Leg 1:** Gateway capture/refund facts <-> Provider transaction report.
  - **Leg 2:** Provider settlement batch net <-> Independent bank credit/statement.
  - Covers all **13 reconciliation outcomes** in V1 and maker-checker case resolution.

## 8. Multi-Tenancy & Trust Boundaries

- **Client boundary:** Merchant server (secret key), Next.js consoles (session + CSRF), isolated Checkout origin (publishable key + opaque session capability).
- **Server & DB boundary:** Server-side authorization enforced on every path; PostgreSQL Row-Level Security (RLS) with non-owner application role, transaction-scoped tenant context, and composite `tenant + mode` foreign keys.
- **External / derived boundary:** Independent Fake Bank (sandbox) or Gated Live PSP (V2); read-only V2 DataFusion/Parquet analytics.

## 9. OLTP and OLAP Separation (V0 / V1 / V2)

- **V0:** Basic PostgreSQL queries for the thin slice.
- **V1:** Operational PostgreSQL analytics and deterministic tenant-scoped copilot.
- **V2:** Committed PostgreSQL facts -> incremental durable export -> validated Parquet + atomic manifest -> per-request tenant-scoped DataFusion/Arrow queries. Analytics failure or saturation never impacts OLTP payment processing.

## 10. Architectural Constraints & ADRs

Key architectural constraints and decisions are recorded in [docs/adr/](docs/adr/):
- [ADR-0001: Rust Backend](docs/adr/ADR-0001-rust-backend.md)
- [ADR-0002: Modular Monolith](docs/adr/ADR-0002-modular-monolith.md)
- [ADR-0003: PostgreSQL Authoritative Datastore](docs/adr/ADR-0003-postgresql-authoritative-datastore.md)
- [ADR-0004: Exact Money Representation](docs/adr/ADR-0004-exact-money-representation.md)
- [ADR-0005: Owned Double-Entry Ledger](docs/adr/ADR-0005-owned-double-entry-ledger.md)
- [ADR-0006: Transactional Outbox](docs/adr/ADR-0006-transactional-outbox.md)
- [ADR-0007: Independent Fake Bank](docs/adr/ADR-0007-independent-fake-bank.md)
- [ADR-0008: Tenant Isolation](docs/adr/ADR-0008-tenant-isolation.md)
- [ADR-0009: Docker-First Development](docs/adr/ADR-0009-docker-first-development.md)
- [ADR-0010: OLTP / OLAP Separation](docs/adr/ADR-0010-oltp-olap-separation.md)
- [ADR-0011: DataFusion, Arrow, and Parquet](docs/adr/ADR-0011-datafusion-arrow-parquet.md)
- [ADR-0012: Non-Custodial Payment Processing](docs/adr/ADR-0012-non-custodial-payment-processing.md)
- [ADR-0013: Dependency Approval](docs/adr/ADR-0013-dependency-approval.md)
- [ADR-0014: OpenAPI Contracts](docs/adr/ADR-0014-openapi-contracts.md)
- [ADR-0015: Shared Supabase Sandbox vs Independent Local Databases](docs/adr/ADR-0015-supabase-sandbox-vs-local-databases.md)
