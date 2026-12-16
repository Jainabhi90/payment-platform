# ADR-0002: Modular Monolith Architecture

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
Payment state, evidence claims, double-entry ledger postings, and outbox events must commit atomically. The founding team has three engineers.

## Considered Alternatives
1. **Microservices with distributed sagas/Kafka:** High operational overhead, eventual consistency across money/ledger boundaries, and premature complexity for a 3-person team.
2. **Unstructured monolith:** Fast initially, but leads to tangled domain and provider code.
3. **Modular monolith with hexagonal boundaries:** Single transactional core, strict module/port boundaries, and separate runnable binaries (`api`, `worker`, `fake-bank`, `analytics-worker`) from one Cargo workspace.

## Decision
Build a **modular monolith** with hexagonal ports and adapters, explicit state machines, and a transactional outbox.

## Consequences
- Atomic ACID commits across payment state, ledger, and outbox.
- Simpler local Docker development and CI.
- Requires strict discipline (enforced via Cargo crate boundaries and code review) to keep domain logic decoupled from HTTP and provider wire formats.
