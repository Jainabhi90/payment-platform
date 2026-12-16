#!/usr/bin/env bash
set -euo pipefail

# Verifies runtime least-privilege access, composite (tenant_id, mode) FK,
# transaction-scoped context (same-connection pool safety), and fake-bank separation.
# Runs all gateway mutations inside a rolled-back transaction (zero leftover test rows).

if [ -z "${DATABASE_URL:-}" ] && [ -f ".env" ]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

: "${DATABASE_URL:?DATABASE_URL is required}"
: "${FAKE_BANK_DATABASE_URL:?FAKE_BANK_DATABASE_URL is required}"

echo "=== 1. Verify runtime role (gateway_app -> app_runtime) cannot DDL ==="
if psql "$DATABASE_URL" -c "SET ROLE app_runtime; CREATE TABLE app.should_fail (id int);" 2>/dev/null; then
  echo "ERROR: gateway_app was able to CREATE TABLE in app" >&2
  exit 1
fi

echo "=== 2. Verify UUID tenancy, composite (tenant_id, mode) FK, and same-connection pool safety ==="
OUT=$(psql "$DATABASE_URL" -t -A -v ON_ERROR_STOP=1 <<'SQL'
BEGIN;
SET LOCAL ROLE app_runtime;

-- Self-serve create a test tenant (UUID)
INSERT INTO app.tenants (id, slug, name, status, mode)
VALUES ('33333333-3333-4333-8333-333333333333', 'f0-probe-co', 'F0 Probe Co', 'active', 'test');

SELECT set_config('app.tenant_id', '33333333-3333-4333-8333-333333333333', true);
SELECT 'scoped_tenants=' || count(*) FROM app.tenants;

-- Composite FK (tenant_id, mode) must reject a 'live' credential on a 'test' tenant
SAVEPOINT sp_composite_fk;
DO $$
BEGIN
  INSERT INTO app.api_credentials (tenant_id, name, mode, key_prefix, secret_hash)
  VALUES (
    '33333333-3333-4333-8333-333333333333',
    'invalid mode key',
    'live',
    'pk_live_12345678',
    '$argon2id$v=19$m=65536,t=3,p=4$c2FsdHNhbHRzYWx0$Zml4dHVyZWhhc2hmaXh0dXJlaGFzaA'
  );
  RAISE EXCEPTION 'composite FK did not reject mismatched mode';
EXCEPTION WHEN foreign_key_violation THEN
  NULL;
END
$$;
RELEASE SAVEPOINT sp_composite_fk;
SELECT 'composite_fk_enforced=1';
ROLLBACK;

-- Same connection, new transaction without set_config: must fail closed (0 rows)
BEGIN;
SET LOCAL ROLE app_runtime;
SELECT 'unset_tenants=' || count(*) FROM app.tenants;
SELECT 'unset_credentials=' || count(*) FROM app.api_credentials;
COMMIT;
SQL
)
echo "$OUT"
echo "$OUT" | grep -q "scoped_tenants=1"
echo "$OUT" | grep -q "composite_fk_enforced=1"
echo "$OUT" | grep -q "unset_tenants=0"
echo "$OUT" | grep -q "unset_credentials=0"

echo "=== 3. Verify fake-bank database separation ==="
psql "$FAKE_BANK_DATABASE_URL" -v ON_ERROR_STOP=1 -c "INSERT INTO bank_health_probes (probe_name) VALUES ('f0_separation_probe') ON CONFLICT (probe_name) DO NOTHING;" >/dev/null
if psql "$FAKE_BANK_DATABASE_URL" -c "SELECT 1 FROM app.tenants;" 2>/dev/null; then
  echo "ERROR: fake_bank_sandbox contains app.tenants" >&2
  exit 1
fi

echo "ALL RUNTIME & SEPARATION CHECKS PASSED"
