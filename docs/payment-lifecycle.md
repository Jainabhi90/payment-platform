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
    DISPATCHED --> FAILED: Definitive no-credit rejection
    PENDING --> SUCCEEDED: Authenticated final inquiry
    PENDING --> FAILED: Authenticated final inquiry
    UNKNOWN --> SUCCEEDED: Authenticated final inquiry
    UNKNOWN --> FAILED: Authenticated final no-credit
```

## 3. Orthogonal Flags & Transition Audit

- Orthogonal flags (`late_credit`, `excess_credit`, `evidence_mismatch`, `refund_pending`, `settlement_late`) attach without overwriting primary states.
- Every state transition records: `previous_state`, `next_state`, `actor`, `reason`, `evidence_id`, `expected_version` (CAS / row lock), and `occurred_at`.

## 4. Domain Rules and Application Handoff

- Start the first attempt on an open, unpaid order. Retry a failed intent only on an open order and only when every prior attempt has been retired as failed. Retire a prepared attempt only after proving its operation was never sent. An unresolved attempt keeps its original operation ID for inquiry.
- Dispatch requires a durable created attempt on an open order with a processing intent and no competing attempt. A definitive no-credit response can fail a dispatched attempt. For a lost response, record `UNKNOWN` before applying authenticated final inquiry. A provisional result leaves the existing state unchanged.
- Verified late credit can mark a collecting intent paid. Record the late-credit flag even when merchant policy keeps the order expired for review. A closed order and a paid intent cannot be reopened by this state machine.
- Application commands must authenticate and match inquiry evidence, verify that the attempt belongs to the same tenant, mode, intent and order, confirm failure applies to the active attempt, and serialize attempt reservation and dispatch decisions. Deduplicate replayed events before calling the rules. Atomically commit accepted changes, their audit records, evidence claims, journal and outbox as applicable. Route a genuine second credit to excess-credit handling.
