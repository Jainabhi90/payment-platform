# Engineering Checkpoints

> **Status:** Active Tracking Log (F0).

| Checkpoint | Scope | Status | Evidence / Notes |
| :--- | :--- | :--- | :--- |
| **F0-GIT-01** | Repo inspection, `main` bootstrap, `chore/f0-engineering-foundation` branch | **Done** | Remote verified empty; `main` bootstrapped; foundation branch active |
| **F0-GIT-02** | GitHub governance (private, squash merge, branch protection, dual review) | **Pending Manual** | `gh` CLI unavailable locally; manual GitHub UI steps documented |
| **F0-DOC-01** | 9 root governance & product docs | **Done** | Created `README`, `AGENTS`, `ARCHITECTURE`, `PRD`, `ROLES`, `CONTRIBUTING`, `SECURITY`, `ROADMAP`, `CHANGELOG` |
| **F0-DOC-02** | 13 engineering specs + 15 ADRs under `docs/` | **Done** | All specs marked Draft where implementation is pending |
| **F0-REPO-01** | Monorepo skeleton, Cargo workspace (`apps/api`), pnpm config, `Makefile` | **Done** | `cargo fmt/clippy/test/build` verified |
| **F0-SEC-01** | `.gitignore`, `.dockerignore`, `.env.example`, security docs | **Done** | Secret patterns ignored; placeholders only |
| **F0-CI-01** | GitHub Actions CI (`ci.yml`) | **Done** | Rust checks active; DB/Docker/frontend marked pending |
| **F0-WORKFLOW-01** | PR/Issue/ADR/Module templates + `CODEOWNERS` | **Done** | `@Jainabhi90` only; other founders unassigned |
| **M0 / M1 (V0)** | Docker Compose, SQLx migrations, Fake Bank, V0 slice | **Not Started** | Out of F0 scope |
