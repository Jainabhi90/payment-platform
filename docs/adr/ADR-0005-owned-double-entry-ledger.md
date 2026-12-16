# ADR-0005: Owned Double-Entry Subledger

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
Earlier research considered external ledger services (e.g., PayVault). The platform requires tight atomic coupling between verified payment evidence, fee/tax templates, refunds, settlement expectations, and reconciliation cases.

## Considered Alternatives
1. **External ledger service (e.g., PayVault):** Introduces distributed transaction/sync complexity and external dependency risk.
2. **Mutable balance columns only:** No audit trail, no double-entry proof, and fragile corrections.
3. **Owned double-entry merchant operations subledger in PostgreSQL:** Append-only journals and postings committed atomically with verified money events.

## Decision
Build an **owned double-entry merchant operations subledger** in PostgreSQL with immutable postings, deferred balance validation, unique `(source_event, template_version)` keys, and maker-checker reversal/adjustment workflows.

## Consequences
- Complete auditability and atomic consistency with payment state.
- Team owns ledger invariants, template correctness, and accounting policy sign-off (`D04`).
