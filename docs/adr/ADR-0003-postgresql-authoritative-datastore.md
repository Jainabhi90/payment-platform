# ADR-0003: PostgreSQL as Authoritative OLTP Datastore

- **Approval Status:** Approved (PRD Revision 2.0)

## Context
The platform needs ACID transactions, row-level locking, Row-Level Security (RLS) for multi-tenancy, deferred constraint checks for balanced ledger journals, and durable job leasing without extra infrastructure.

## Considered Alternatives
1. **PostgreSQL + Redis + Kafka:** Adds two extra stateful systems to operate, secure, and keep consistent.
2. **MySQL / Document DB:** Lacks PostgreSQL's RLS maturity, `SKIP LOCKED` ergonomics, and deferred constraint triggers.
3. **PostgreSQL alone for OLTP + durable jobs:** Single transactional truth for payments, ledger, inbox/outbox, and `SKIP LOCKED` worker queues.

## Decision
Use **PostgreSQL** (via SQLx) as the sole authoritative OLTP datastore and durable background job queue for V0/V1.

## Consequences
- Zero dual-write consistency bugs between database and queue.
- Must monitor table bloat, vacuuming, lock contention, and connection pooling as load grows.
