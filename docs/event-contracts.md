# Event Contracts & Webhook Delivery

> **Status:** Draft Baseline (F0) — Authoritative reference for transactional outbox events and inbound/outbound webhooks.

## 1. Canonical Event Envelope (`API-02`, `WHK-02`)

```json
{
  "id": "evt_example",
  "type": "payment.paid",
  "schema_version": "1",
  "mode": "test",
  "tenant_id": "ten_example",
  "occurred_at": "2026-12-16T10:00:00Z",
  "aggregate_id": "pi_example",
  "aggregate_version": 4,
  "data": {
    "order_id": "ord_example",
    "amount_minor": "299900",
    "currency": "INR",
    "status": "PAID",
    "settlement_status": "EXPECTED"
  }
}
```

Required V1 event types: `payment.processing`, `payment.paid`, `payment.failed`, `payment.review_opened`, `refund.updated`, `settlement.updated`, `recon.case_updated`.

## 2. Outbound Webhook Security & Delivery (`WHK-02` – `WHK-05`)

- **Signing:** `HMAC-SHA256` over `timestamp + "." + raw_body` using active signing key ID; constant-time verification; 5-minute default skew window; key rotation with overlap.
- **Delivery:** `SKIP LOCKED` worker leasing; bounded exponential backoff + jitter (`immediate`, `30s`, `2m`, `10m`, `1h`, `6h`, `24h`) to dead-letter; audited manual replay reuses immutable event bytes with fresh delivery timestamp/signature.
- **SSRF Protection:** Outside isolated local test mode, require HTTPS and block loopback, private, link-local, metadata (`169.254.169.254`), and reserved IPs after DNS resolution and on every retry; disallow redirects.

## 3. Inbound Webhook Inbox (`WHK-01`)

- Verify raw-byte signature, key ID, timestamp window, and body size limit before acceptance.
- Persist to durable `inbox_events` (deduplicated by provider event ID / raw hash) and enqueue an authenticated **inquiry** job. Webhooks never directly mark a payment `PAID`.
