# ADR-0004: Exact Money Representation

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
Floating-point arithmetic (`f32`/`f64`) introduces binary rounding errors unacceptable in financial ledgers, fee calculations, and reconciliation.

## Considered Alternatives
1. **Floating-point (`f64`):** Unacceptable rounding drift.
2. **Arbitrary-precision decimal crate everywhere:** Adds dependency overhead; minor units in integer form are simpler and faster for INR/ISO-4217.
3. **Checked integer minor units (`i64` storage, `i128` intermediates) + canonical digit-string JSON:** Exact, fast, and explicit.

## Decision
Store money as `BIGINT` minor units in PostgreSQL, `i64` in Rust domain types with `i128` checked intermediates (`checked_add`/`sub`/`mul`/`div`), and canonical non-negative digit strings (`"299900"`) in JSON APIs paired with explicit currency.

## Consequences
- Eliminates floating-point drift.
- Requires explicit overflow handling and documented per-fee-line/batch rounding rules routing residuals to a `rounding` account.
