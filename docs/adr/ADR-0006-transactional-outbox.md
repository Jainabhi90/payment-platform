# ADR-0006: Transactional Outbox & Durable Inbox

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
No distributed transaction spans PostgreSQL and external banks or merchant webhook endpoints. Crashing after a DB commit must not lose merchant notifications, and duplicate webhooks must not trigger duplicate money effects.

## Considered Alternatives
1. **Fire-and-forget HTTP calls after DB commit:** Loses events on process crash.
2. **External message broker (Kafka/RabbitMQ):** Unapproved infrastructure sprawl and dual-write risk without CDC.
3. **PostgreSQL transactional outbox + durable inbox:** Outbox rows commit in the same ACID transaction as payment/ledger changes; workers lease via `SKIP LOCKED`.

## Decision
Use the **transactional outbox** pattern for outbound merchant events and a **durable inbox** for inbound provider webhooks (which trigger authenticated inquiry rather than direct status writes).

## Consequences
- Guaranteed at-least-once event delivery with stable `event_id` and `aggregate_version`.
- Merchants must deduplicate by `event_id` and ignore stale `aggregate_version` deliveries.
