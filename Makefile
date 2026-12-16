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
	@bash -c 'set -euo pipefail; set -a; source .env; source .env.docker.local; set +a; \
		sqlx migrate run --source migrations/gateway --database-url "postgres://gateway_admin:$${GATEWAY_ADMIN_PASSWORD}@127.0.0.1:$${GATEWAY_DB_PORT:-15432}/gateway_sandbox"; \
		sqlx migrate run --source migrations/fake-bank --database-url "$$FAKE_BANK_MIGRATION_DATABASE_URL"'

db-verify:
	@bash -c 'set -euo pipefail; \
		docker exec -i payment-platform-local-gateway-db-1 psql -U gateway_admin -d gateway_sandbox -v ON_ERROR_STOP=1 < tests/f0_verification.sql | tail -n 10; \
		bash scripts/verify-f0-db.sh'
