# Testing Strategy & Fault Catalogue

> **Status:** Draft Baseline (F0) — Only the F0 API `/healthz` smoke test exists today. Full test suites will be built in M1–M4.

## 1. Test Layers

1. **Unit / Deterministic:** Money constructors/checked arithmetic/rounding, evidence verifier, fee schedules, route eligibility, exhaustive state transition tables.
2. **Property / Model:** Generated journals balance per currency; repeated events preserve totals; state sequences obey guards.
3. **Database / Integration (Real PostgreSQL):** RLS/tenant isolation, atomic rollback, unique claims, concurrent intent success, refund balance reservations, last link slot races, `SKIP LOCKED` lease recovery.
4. **Adapter Contract:** Stable initiation/refund keys, authenticated inquiry, finality mapping, raw-byte signature checks, `mode` isolation, `capability_unsupported`.
5. **E2E / Merchant & SDK:** Self-serve tenant -> checkout -> fake payment -> verified paid -> journal -> signed webhook -> partial refund -> two-leg recon.
6. **Reconciliation Golden Fixtures:** All **13 outcomes** (`CLEAN_MATCH` through `SOURCE_DATA_INVALID`), overlapping/duplicate files, holds, split captures, mixed exposure.
7. **Security, UX & Load/Recovery:** Two-tenant role matrix, SSRF/replay, WCAG 2.2 AA keyboard/mobile checks, sustained sandbox load, isolated backup/restore drill.

## 2. Mandatory Failure Injections

- Bank succeeds but response drops (`UNKNOWN`) -> worker restart + inquiry -> 1 bank debit, 1 gateway credit, 0 fallback attempts.
- Late response / provisional success / forged signature / wrong amount, payee, or currency.
- Same bank reference claimed across two orders; duplicate and out-of-order webhooks; genuine second credit (`excess_credit`).
- Order expires before late final credit; failed attempt followed by valid retry; concurrent partial refunds exceeding refundable balance.
- Worker lease expires after dispatch; process crashes mid-transaction before commit; corrupt/incomplete import file.

## 3. Evidence Standard

Every test report must record: requirement ID, scenario seed, commit SHA, schema version, exact command run, expected vs actual economic counts and minor-unit sums. A checked box without an observed run is not evidence.
