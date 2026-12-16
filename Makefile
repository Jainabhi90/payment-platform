.PHONY: fmt fmt-check lint test build check docker-up docker-down docker-status docker-logs db-migrate db-verify

COMPOSE_CMD := docker compose -f compose.local.yaml --env-file .env.docker.local

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all -- --check

lint:
	cargo clippy --workspace --all-targets --locked -- -D warnings

test:
	cargo test --workspace --locked

build:
	cargo build --workspace --locked

check: fmt-check lint test build

docker-up:
	$(COMPOSE_CMD) up -d --wait

docker-down:
	$(COMPOSE_CMD) down

docker-status:
	$(COMPOSE_CMD) ps

docker-logs:
	$(COMPOSE_CMD) logs --tail=100

db-migrate:
	@bash -c 'set -euo pipefail; set -a; source .env; set +a; \
		for f in migrations/gateway/000*.sql; do docker exec -i payment-platform-local-gateway-db-1 psql -U gateway_admin -d gateway_sandbox -v ON_ERROR_STOP=1 < "$$f"; done; \
		for f in migrations/fake-bank/*.sql; do psql "$$FAKE_BANK_MIGRATION_DATABASE_URL" -v ON_ERROR_STOP=1 -f "$$f"; done'

db-verify:
	@bash -c 'set -euo pipefail; \
		docker exec -i payment-platform-local-gateway-db-1 psql -U gateway_admin -d gateway_sandbox -v ON_ERROR_STOP=1 < tests/f0_verification.sql | tail -n 10; \
		bash scripts/verify-f0-db.sh'
