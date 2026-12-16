# Engineering Standards

> **Status:** Draft Baseline (F0) — Authoritative reference for Rust, TypeScript, API, and code quality standards.

## 1. Rust Standards

- **Toolchain:** Pinned via `rust-toolchain.toml` (`1.100.1` at F0).
- **Formatting & Linting:** `cargo fmt --all -- --check` and `cargo clippy --workspace --all-targets --locked -- -D warnings` must pass with zero warnings.
- **Safety & Panics:**
  - Never use `unwrap()`, `expect()`, or `panic!()` in production/money/request paths (allowed only in tests).
  - Never use unchecked casts (`as i64`, `as u64`, `as usize`) on monetary or external values; use `TryFrom`/`TryInto` and checked arithmetic (`checked_add`, `checked_sub`, `checked_mul`).
  - Never use `f32`/`f64` for money (see [money-model.md](money-model.md)).
- **Async Hygiene:**
  - Never perform blocking I/O (`std::fs`, `std::thread::sleep`, synchronous DNS/HTTP) inside Tokio async tasks.
  - Set explicit timeouts, bounded connection pools, and bounded response sizes on all `reqwest` clients.
  - Ensure graceful shutdown on `SIGTERM`/`SIGINT`.
- **Error Handling:** Use typed domain/application errors; map to the canonical API error envelope at the HTTP edge without leaking SQL, stack traces, or secrets.

## 2. TypeScript & Frontend Standards (When Present)

- Strict TypeScript (`"strict": true`), no `any` in API/SDK boundaries.
- Align request/response types with OpenAPI contracts ([api-contracts.md](api-contracts.md)).
- Never bundle secret keys (`sk_*`) into browser code.
- Target WCAG 2.2 AA accessibility for checkout and consoles.

## 3. Logging & Observability

- Use `tracing` with structured JSON logs and correlation IDs (`request_id`, `tenant_id`, `mode`, `operation_id`, `attempt_id`).
- **Redaction:** Never log passwords, API secrets, webhook signing secrets, raw provider credentials, or PII.
- Keep metric labels low-cardinality (never put `order_id`, `payment_id`, or `amount` in Prometheus/metric labels).

## 4. Dependency & Simplicity Discipline

- Keep changes minimal and avoid speculative abstractions.
- Never add dependencies without explicit approval ([ADR-0013](adr/ADR-0013-dependency-approval.md)).
