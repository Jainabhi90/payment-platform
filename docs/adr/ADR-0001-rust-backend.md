# ADR-0001: Rust Backend (Axum, Tokio, SQLx)

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
The platform requires strict money-type safety, explicit state machines, high concurrency for payment/webhook workers, and native integration with Apache DataFusion/Arrow/Parquet in V2. Revision 1.0 proposed an all-TypeScript backend, which Revision 2.0 superseded.

## Considered Alternatives
1. **TypeScript / Node.js backend:** Faster initial hiring, but weaker static guarantees for numeric/state-machine invariants and requires cross-language bridges for DataFusion.
2. **Go backend:** Strong concurrency, but weaker sum types/enums for state machines and less native Arrow/DataFusion integration.
3. **Rust (Axum, Tokio, SQLx):** Strong type system, checked arithmetic, algebraic enums, async runtime, and native DataFusion ecosystem.

## Decision
Use **Rust** with **Axum**, **Tokio**, **SQLx**, **Serde**, **Reqwest**, and **Tracing** for all backend APIs, workers, fake-bank simulator, and V2 analytics. Keep **TypeScript / Next.js** for frontend consoles, checkout, and merchant SDK.

## Consequences
- Stronger compile-time guarantees for money and state transitions.
- Higher initial Rust ramp-up cost for the three-member team; requires strict async hygiene and MSRV/lockfile discipline.
