## Summary
<!-- Briefly describe what this PR changes and why. -->

## Related Issue / Milestone
<!-- e.g., Closes #12, Milestone M1 / PAY-001 -->

## Checklist
- [ ] Read and followed `AGENTS.md` and `ARCHITECTURE.md`
- [ ] Smallest complete change; no unapproved dependencies added (`ADR-0013`)
- [ ] `cargo fmt --all -- --check` and `cargo clippy --workspace --all-targets --locked -- -D warnings` pass
- [ ] `cargo test --workspace --locked` passes (or untested paths explicitly disclosed)
- [ ] Secret scan (`gitleaks`) and pre-merge security scans (`semgrep`, `trivy`) reviewed

## Financially Sensitive Change?
<!-- Check if this PR touches money math, payment state, verification, ledger, refunds, settlement, recon, or tenant isolation/RLS. -->
- [ ] Yes — requires **both** non-author founding team members to review and approve (`ROLES.md`)
- [ ] No — standard 1-reviewer approval

## Disclosure of Untested / Pending Work
<!-- Explicitly list any untested paths, mocked assumptions, or pending dependencies. -->
