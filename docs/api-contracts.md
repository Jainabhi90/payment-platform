# API Contracts & Conventions

> **Status:** Draft Baseline (F0) — Proposed `/v1` REST contracts. Authoritative OpenAPI specs will live under `contracts/openapi/` before M1 implementation.

## 1. Wire Conventions (`API-01`)

- **Base Path:** `/v1`
- **Money:** Canonical non-negative integer digit strings (`"amount_minor": "299900"`, `"currency": "INR"`).
- **Timestamps:** RFC 3339 UTC (e.g., `"2026-12-16T15:00:00Z"`).
- **Environment:** Explicit `"mode": "test" | "live"` on resources and events.
- **Pagination:** Stable cursor ordering by `(created_at, id)` with bounded page size.
- **Idempotency (`IDM-01`):** Mutating commands require `Idempotency-Key`, scoped by `tenant + mode + route + key` with canonical request hash (`409 idempotency_conflict` on body mismatch).

## 2. Proposed `/v1` Endpoint Inventory (Not Yet Implemented)

- **Orders & Payments:** `POST /v1/orders`, `GET /v1/orders/{id}`, `POST /v1/payments`, `GET /v1/payments/{id}`, `GET /v1/payments`, `POST /v1/payments/{id}/attempts`, `POST /v1/payments/{id}/inquiries`
- **Checkout & Links:** `POST /v1/checkout-sessions`, `GET /v1/checkout-sessions/{id}`, `POST /v1/payment-links`, `GET /v1/payment-links/{id}`, `POST /v1/payment-links/{id}/revoke`
- **Refunds:** `POST /v1/refunds`, `GET /v1/refunds/{id}`, `POST /v1/refunds/{id}/inquiries`
- **Ledger & Settlements:** `GET /v1/ledger/journals`, `GET /v1/ledger/accounts/{id}/entries`, `GET /v1/settlements`, `GET /v1/settlements/{id}`
- **Reconciliation & Adjustments:** `POST /v1/recon/imports`, `POST /v1/recon/runs`, `GET /v1/recon/runs/{id}`, `GET /v1/recon/cases`, `GET /v1/recon/cases/{id}`, `POST /v1/recon/cases/{id}/actions`, `POST /v1/adjustments`, `POST /v1/adjustments/{id}/approvals`
- **V2 Analytics:** `GET /v1/analytics/summary`, `GET /v1/analytics/providers`, `GET /v1/analytics/costs`, `GET /v1/analytics/recovery`, `GET /v1/analytics/anomalies`, `POST /v1/analytics/queries`, `GET /v1/analytics/queries/{id}`, `POST /v1/analytics/queries/{id}/cancel`
- **Currently Implemented (F0):** `GET /healthz` only.

## 3. Canonical Error Envelope

```json
{
  "error": {
    "code": "idempotency_conflict",
    "message": "Idempotency key reused with a different request payload.",
    "request_id": "req_example",
    "operation_id": "op_example",
    "field_errors": []
  }
}
```

Standard codes: `400 validation_error`, `401 invalid_credential`, `403 forbidden`, `404 resource_not_found`, `409 idempotency_conflict` / `operation_in_progress`, `422 capability_unsupported`, `429 rate_limited`, `503 temporarily_unavailable`. Never expose raw SQL, stack traces, or secrets.
