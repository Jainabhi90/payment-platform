# Local Development Guide

> **Status:** Draft Baseline (F0) — Docker Compose and PostgreSQL are **not yet configured** (deferred to post-F0).

## 1. Current F0 Local Setup

Verified F0 toolchain:
- Rust `1.100.1` (`rustup` + `rust-toolchain.toml`)
- Node.js `v22.23.3` (`.node-version`)
- pnpm `12.3.4`

Run F0 checks:
```bash
make check
```
Run the minimal API skeleton locally:
```bash
cargo run -p api
# In another terminal:
curl http://127.0.0.1:8080/healthz
```

## 2. Environment Files

- Copy `.env.example` to `.env` for local development (`.env` is gitignored).
- Never put real bank, Supabase, or production credentials in `.env` or any tracked file.

## 3. Planned Docker-First Stack (Post-F0)

Per [ADR-0009](adr/ADR-0009-docker-first-development.md), upcoming M0/M1 work will add Docker Compose under `infrastructure/` for:
- Gateway PostgreSQL + independent Fake Bank PostgreSQL (named volumes).
- Gateway API, Worker, Fake Bank, and Next.js surfaces.
- Local object storage (artifact port) and local mail sink.
- One start command with health checks, SQLx migrations, and deterministic synthetic seed data.
