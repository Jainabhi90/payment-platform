# Release Process & Gates

> **Status:** Draft Baseline (F0) — Authoritative release gate checklist from PRD §10.

## 1. Release Gates Summary

- **F0 (Foundation):** Repo governance, docs, specs, ADRs, Cargo/pnpm workspace skeleton, CI passing.
- **V0 (`G0-01` – `G0-08`):** Reproducible Docker setup, two-tenant isolation, normal money loop, webhook dedupe, both recon legs, `UNKNOWN` recovery, atomic crash rollback, technical & finance evidence review.
- **V1 (`G1`):** Complete sandbox with all A+B+C features, all 13 recon fixtures passing, fault/load/restore/UX/security tests passed, `semgrep`/`trivy`/`gitleaks` reviewed, zero unresolved critical/high or money-invariant failures.
- **V2-I (`G2-I1` – `G2-I6`):** Synthetic data release for financial intelligence (pipeline parity, golden SQL vs PG parity, tenant/plan security, OLTP isolation, 100k/1m/10m benchmarks, all 8 engines evidenced).
- **V2-L (`G2-A` – `G2-F`):** Separately gated live pilot requiring written partner/counsel authority, certified live adapters, security/RBI/CERT-In residency & logging review, finance playbooks, approved hosting (e.g., AWS Mumbai), and bounded pilot cohort.

## 2. Artifact & Rollback Discipline

- Build artifacts once, inspect/scan them (`semgrep`, `trivy`), and promote the same artifact.
- Code rollback may revert application binaries, but must **never** erase or rewind committed money history. Reconcile external operations before resuming dispatch after any restore.
