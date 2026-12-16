# ADR-0012: Non-Custodial Payment Processing Boundary

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
Operating as a custodial Payment Aggregator (PA) or wallet carries heavy regulatory, capital, and settlement-account obligations.

## Considered Alternatives
1. **Collect funds into startup's own account and settle to merchants:** Custodial PA model; out of scope and prohibited.
2. **Non-custodial technology & operations platform:** Authorised banks/PSPs move funds directly; platform provides orchestration, verification, subledger tracking, and reconciliation.

## Decision
The platform **must never independently take custody of real merchant funds**. Customer funds must never pass through the startup's own current account. V0/V1 operate exclusively on virtual money; V2 live rails require written partner/counsel clearance (`G2-A`).

## Consequences
- Owned subledger is explicitly a merchant operations subledger, not a wallet or custody proof.
- Legal and partner contracts must still verify exact regulatory boundaries (e.g., RBI PA directions) before V2 live activation.
