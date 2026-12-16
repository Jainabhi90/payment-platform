# ADR-0014: OpenAPI Contracts as Source of Truth

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
With a Rust backend and TypeScript/Next.js frontends + SDK, hand-maintaining DTOs across two languages causes schema drift and subtle money/enum bugs.

## Considered Alternatives
1. **Manual TypeScript types:** Prone to drift from Rust Serde structs.
2. **GraphQL:** Adds schema/caching complexity not needed for REST payment APIs.
3. **OpenAPI specs under `contracts/openapi/`:** Executable contract shared by Rust validators, contract tests, and TypeScript SDK/client types.

## Decision
Use **REST + OpenAPI** under `contracts/openapi/` as the authoritative API contract before M1/M2 endpoint implementation.

## Consequences
- Consistent error envelopes, canonical digit-string minor units, and SDK type parity.
- Requires contract tests verifying examples and actual API responses match the OpenAPI spec.
