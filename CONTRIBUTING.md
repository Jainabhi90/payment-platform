# CONTRIBUTING.md

Thank you for contributing to `payment-platform`. Because this is a financial infrastructure codebase, correctness, auditability, and security take precedence over speed.

## 1. Before You Start

1. Read [AGENTS.md](AGENTS.md), [PRD.md](PRD.md), [ARCHITECTURE.md](ARCHITECTURE.md), and [ROLES.md](ROLES.md).
2. Confirm the task maps to an approved issue/milestone and does not introduce unapproved dependencies ([ADR-0013](docs/adr/ADR-0013-dependency-approval.md)).
3. Never commit secrets, `.env` files, or real credentials.

## 2. Branching & Naming

All work happens on short-lived branches off `main`:
- Features: `feat/<ID>-<short-slug>` (e.g., `feat/PAY-001-payment-intent`)
- Bug fixes: `fix/<ID>-<short-slug>` (e.g., `fix/LED-004-journal-validation`)
- Documentation: `docs/<short-slug>` (e.g., `docs/update-architecture`)
- Chores / foundation / CI: `chore/<short-slug>` (e.g., `chore/f0-engineering-foundation`)

Use short-lived feature branches off `main`; avoid direct force-pushes to `main` or deleting `main`.

## 3. Commit Guidelines

- Keep commits small, logical, and atomic.
- Use conventional prefixes: `feat:`, `fix:`, `docs:`, `chore:`, `refactor:`, `test:`, `ci:`.
- Run `gitleaks` on staged changes before committing (if unavailable locally, perform a thorough secret check and verify in CI).

## 4. Pull Request Process

1. Open a PR against `main` using `.github/pull_request_template.md`.
2. CI checks (`cargo fmt --check`, `cargo clippy -- -D warnings`, `cargo test`, `cargo build`, PostgreSQL integration, and security scans) run automatically as **non-blocking** checks; inspect any failures before merging.
3. No enforced branch protection, required approvals, or `CODEOWNERS` rules apply—all collaborators with write access may merge independently.
4. Use **Squash and merge**; delete the feature branch after merge.

## 5. Issue Lifecycle & Project Board

Recommended GitHub Project Board columns:
`Backlog` -> `Ready (Spec Approved)` -> `In Progress` -> `In Review` -> `Verification / Gate Evidence` -> `Done`

## 6. Licensing & IP

No open-source license has been selected yet. Licensing and intellectual property ownership are **pending founder decisions**. Do not add a `LICENSE` file without explicit founder approval.
