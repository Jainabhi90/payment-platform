# Money Model & Ledger Invariants

> **Status:** Draft Baseline (F0) — Authoritative reference for exact money representation and double-entry accounting rules.

## 1. Exact Money Representation (`LED-01`)

- **API / JSON Wire Format:** Canonical non-negative integer digit strings in minor units (e.g., `"299900"` for INR 2,999.00) paired with explicit ISO-4217 currency (`"INR"`).
- **Rust Domain & Arithmetic:**
  - Storage type: `i64` minor units (validated non-negative where required, within product bounds).
  - Intermediate calculations (fees, taxes, allocations): `i128` using checked arithmetic (`checked_mul`, `checked_div`, `checked_add`, `checked_sub`) with explicit rounding rules and `checked` conversion back to `i64`.
  - **Forbidden:** `f32`, `f64`, or unchecked `as` casts anywhere in financial calculations.
- **PostgreSQL Storage:** `BIGINT` with `CHECK` constraints enforcing valid bounds and non-negative amounts where applicable.

## 2. Owned Double-Entry Subledger (`LED-01` – `LED-07`)

The ledger is a **merchant operations subledger** (explicit book, no custody implied).

### Non-Negotiable Invariants
1. **Balanced Journals:** Every posted journal has `>= 2` posting lines and `SUM(debits) == SUM(credits)` per currency, enforced at commit (deferred constraint trigger or trusted posting boundary).
2. **Scope Consistency:** Journal, accounts, and postings must share the same `book`, `tenant_id`, `mode`, and `currency`.
3. **Idempotent Posting:** Unique `(tenant_id, mode, source_event_id, template_version)` prevents duplicate economic postings.
4. **Immutability:** Posted journals and lines cannot be `UPDATE`d or `DELETE`d by application roles.
5. **Reversals & Adjustments:** Corrections append a new linked reversal or replacement journal referencing the original journal, evidence, and independent maker-checker approval.
6. **Atomic Commit:** Payment `PAID` transition, evidence claim, capture journal, and outbox event commit in one PostgreSQL transaction.
7. **Rounding:** Defined at fee-line or batch level per versioned fee contract; unavoidable residuals route to an explicit `rounding` account.

### Shared journal input validation

`JournalEntryInput::validate` checks non-nil journal, economic event and posting account IDs, a template version in the positive PostgreSQL `integer` range, and exact balance. Capture and refund reuse this validation before enforcing their verified amount and account rules. The SQLx writer must resolve account records to enforce matching book, tenant, mode and currency, and enforce the scoped posting key in the caller's transaction.

## 3. Proposed Chart of Accounts (Pending Finance Sign-Off `D04`)

- `provider_receivable`
- `merchant_bank_control`
- `customer_collection_clearing`
- `processing_fee_expense`
- `fee_tax_clearing`
- `refund_clearing`
- `excess_credit_liability`
- `dispute_receivable_expense`
- `settlement_variance_suspense`
- `rounding`
