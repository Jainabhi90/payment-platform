# Payment Lifecycle & State Machines

> **Status:** Draft Baseline (F0) — Authoritative reference for independent state dimensions and transition guards.

## 1. Independent State Dimensions

Order, Payment Intent, Payment Attempt, Refund, Settlement, Reconciliation, and Review Case are **independent** dimensions. One dimension must never overwrite another (e.g., `SUCCEEDED` attempt does not mean `SETTLED`; `REFUNDED` does not change `PAID` intent status).

| Dimension | Proposed States | Key Transition Rules |
| :--- | :--- | :--- |
| **Order** | `OPEN`, `EXPIRED`, `CLOSED` | `OPEN -> EXPIRED` blocks new initiation; verified late credit may close/fulfil with `late_credit` flag. |
| **Payment Intent** | `UNPAID`, `PROCESSING`, `ACTION_REQUIRED`, `FAILED`, `PAID` | `FAILED -> PROCESSING` allowed on a safe new attempt; `PAID` is terminal for collection (refunds tracked separately). |
| **Payment Attempt** | `CREATED`, `DISPATCHED`, `PENDING`, `UNKNOWN`, `FAILED`, `SUCCEEDED` | `UNKNOWN`/`PENDING` resolve **only** via authenticated final inquiry. `UNKNOWN` blocks fallback to another provider. |
| **Refund** | `REQUESTED`, `SUBMITTING`, `PENDING`, `UNKNOWN`, `SUCCEEDED`, `FAILED`, `REJECTED` | Reserve refundable balance before dispatch; timeout never implies failure. |
| **Settlement** | `EXPECTED`, `SCHEDULED`, `PROCESSING`, `PAID_OUT`, `FAILED` | `PAID_OUT` is provider-reported; independent bank matching is tracked in Recon. |
| **Reconciliation** | `OPEN`, `PARTIAL`, `MATCHED`, `EXCEPTION` | Never rewrites payment finality. |
| **Review Case** | `OPEN`, `INVESTIGATING`, `AWAITING_EVIDENCE`, `AWAITING_APPROVAL`, `RESOLVED`, `CLOSED` | Reopens on new contradictory evidence while preserving prior decisions. |

## 2. Attempt State Flow

```mermaid
stateDiagram-v2
    [*] --> CREATED: Persist attempt + op_key
    CREATED --> DISPATCHED: External call sent
    DISPATCHED --> PENDING: Provider accepted async
    DISPATCHED --> UNKNOWN: Timeout / dropped response
    DISPATCHED --> FAILED: Definitive no-credit rejection or final inquiry
    DISPATCHED --> SUCCEEDED: Authenticated final inquiry
    PENDING --> SUCCEEDED: Authenticated final inquiry
    PENDING --> FAILED: Authenticated final inquiry
    UNKNOWN --> SUCCEEDED: Authenticated final inquiry
    UNKNOWN --> FAILED: Authenticated final no-credit
```

## 3. Orthogonal Flags & Transition Audit

- Orthogonal flags (`late_credit`, `excess_credit`, `evidence_mismatch`, `refund_pending`, `settlement_late`) attach without overwriting primary states.
- Every state transition records: `previous_state`, `next_state`, `actor`, `reason`, `evidence_id`, `expected_version` (CAS / row lock), and `occurred_at`.

## 4. Domain Rules and Application Handoff

- Use the server clock for expiry. At the deadline, the order is ineligible for new attempts or dispatch even if its stored status is still open. Only verified credit may close an expired order. When merchant policy leaves the order expired for review, record the late credit and mark the intent paid without authorizing fulfilment.
- Start the first attempt on an open, unpaid order. A failed intent can retry only when all prior attempts have been retired. Retire an attempt only on proven no-credit failure or proof that the original operation was never sent. A new route uses fresh attempt and operation IDs and excludes previously tried providers.
- Filter providers by tenant, sandbox mode, supported payment method, exact currency and amount bounds, authenticated inquiry capability, and fresh health. Rank by configured priority, then health and fee in the configured order, then provider key. Persist the attempt, operation, idempotency key and complete route snapshot before dispatch. Recover the original route from that snapshot even if configuration changes.
- Treat timeouts and unresolved outcomes as inquiry-only. A matched, authenticated dispatch rejection follows the frozen policy's error table. A retry of the same operation requires proof that it was unsent or a mapped retry with provider idempotency. The same route, operation ID and idempotency key apply. Inquiry backoff starts immediately, doubles to a configured cap, and escalates to review when exhausted while preserving the unresolved attempt.
- The provider adapter authenticates the signed inquiry bytes and decodes them using the configured source and key. The domain matches the signed identity, currency, amount, timestamp and finality to the original attempt before producing a final decision. Webhooks and frontend reports can trigger inquiry. Provisional outcomes leave authoritative state intact.
- Look up a provider credit by provider, account, mode and credit ID across tenants. A repeat for the same owner and amount has no economic effect. A conflicting owner requires review. A distinct credit on a paid intent is excess credit and never causes another fulfilment. Record unexpected credit from an inactive or terminal attempt for review without overwriting collection state.
- Application commands load the scoped order and intent under lock, verify active attempt ownership, and persist the state, claim, journal, audit record and outbox together. If the credit claim races another transaction, reload the winner and re-evaluate. Workers persist inquiry counts and timestamps and lease the original operation before sending.
