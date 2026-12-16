# ADR-0009: Docker-First Local Development

- **Approval Status:** Approved (PRD Revision 2.0; supersedes immediate AWS recommendation)

## Context
The three-member founding team needs reproducible local environments across machines without incurring premature cloud spend or AWS setup delays during V0/V1.

## Considered Alternatives
1. **Immediate AWS cloud dev environment:** High early cost, slower iteration, and premature residency/IAM complexity.
2. **Ad-hoc native local services:** "Works on my machine" drift across macOS/Linux setups.
3. **Docker Compose local-first:** One reproducible command for Gateway, Worker, Fake Bank, PostgreSQL instances, local storage, and mail sink.

## Decision
Adopt **Docker-first local development** (configured separately post-F0 under `infrastructure/`). **AWS Mumbai** remains a later cloud candidate only after explicit founder approval and `G2-E` readiness.

## Consequences
- Fast, reproducible local onboarding and CI parity.
- Cloud reliability, backups, and India data-residency controls must be designed and approved before `V2-L`.
