#!/usr/bin/env bash
set -euo pipefail

# Load .env if DATABASE_URL is not already exported (e.g., local runs vs CI).
if [ -z "${DATABASE_URL:-}" ] && [ -f ".env" ]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

: "${DATABASE_URL:?DATABASE_URL is required}"
: "${MIGRATION_DATABASE_URL:?MIGRATION_DATABASE_URL is required}"
: "${FAKE_BANK_DATABASE_URL:?FAKE_BANK_DATABASE_URL is required}"
: "${FAKE_BANK_MIGRATION_DATABASE_URL:?FAKE_BANK_MIGRATION_DATABASE_URL is required}"

echo "=== 1. Apply canonical F0 migrations ==="
for f in migrations/gateway/*.sql; do
  psql "$MIGRATION_DATABASE_URL" -v ON_ERROR_STOP=1 -f "$f" >/dev/null
done
for f in migrations/fake-bank/*.sql; do
  psql "$FAKE_BANK_MIGRATION_DATABASE_URL" -v ON_ERROR_STOP=1 -f "$f" >/dev/null
done

echo "=== 2. Verify runtime role restrictions (gateway_app cannot DDL) ==="
if psql "$DATABASE_URL" -c "CREATE TABLE should_fail (id int);" 2>/dev/null; then
  echo "ERROR: gateway_app was able to CREATE TABLE" >&2
  exit 1
fi

echo "=== 3. Verify two-tenant RLS, cross-mode isolation, and pool safety ==="
OUT=$(psql "$DATABASE_URL" -t -A -v ON_ERROR_STOP=1 <<'SQL'
BEGIN;
SET LOCAL app.tenant_id = 'ten_synth_a';
SET LOCAL app.mode = 'test';
INSERT INTO tenants (tenant_id, mode, display_name, status)
VALUES ('ten_synth_a', 'test', 'Synthetic Merchant A', 'ACTIVE_TEST')
ON CONFLICT (tenant_id, mode) DO NOTHING;
INSERT INTO tenant_isolation_probes (tenant_id, mode, label)
SELECT 'ten_synth_a', 'test', 'probe_a'
WHERE NOT EXISTS (SELECT 1 FROM tenant_isolation_probes WHERE label = 'probe_a');
COMMIT;

BEGIN;
SET LOCAL app.tenant_id = 'ten_synth_b';
SET LOCAL app.mode = 'test';
INSERT INTO tenants (tenant_id, mode, display_name, status)
VALUES ('ten_synth_b', 'test', 'Synthetic Merchant B', 'ACTIVE_TEST')
ON CONFLICT (tenant_id, mode) DO NOTHING;
INSERT INTO tenant_isolation_probes (tenant_id, mode, label)
SELECT 'ten_synth_b', 'test', 'probe_b'
WHERE NOT EXISTS (SELECT 1 FROM tenant_isolation_probes WHERE label = 'probe_b');
COMMIT;

BEGIN;
SET LOCAL app.tenant_id = 'ten_synth_a';
SET LOCAL app.mode = 'test';
SELECT 'tenant_a_tenants=' || count(*) FROM tenants;
SELECT 'tenant_a_probes=' || count(*) FROM tenant_isolation_probes;
COMMIT;

BEGIN;
SELECT 'unset_tenants=' || count(*) FROM tenants;
SELECT 'unset_probes=' || count(*) FROM tenant_isolation_probes;
COMMIT;

BEGIN;
SET LOCAL app.tenant_id = 'ten_synth_a';
SET LOCAL app.mode = 'live';
SELECT 'cross_mode_live=' || count(*) FROM tenants;
COMMIT;
SQL
)
echo "$OUT"
echo "$OUT" | grep -q "tenant_a_tenants=1"
echo "$OUT" | grep -q "tenant_a_probes=1"
echo "$OUT" | grep -q "unset_tenants=0"
echo "$OUT" | grep -q "unset_probes=0"
echo "$OUT" | grep -q "cross_mode_live=0"

echo "=== 4. Verify cross-tenant write rejection ==="
if psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -c "BEGIN; SET LOCAL app.tenant_id = 'ten_synth_a'; SET LOCAL app.mode = 'test'; INSERT INTO tenant_isolation_probes (tenant_id, mode, label) VALUES ('ten_synth_b', 'test', 'illegal'); COMMIT;" 2>/dev/null; then
  echo "ERROR: cross-tenant insert succeeded" >&2
  exit 1
fi

echo "=== 5. Verify fake-bank database separation ==="
psql "$FAKE_BANK_DATABASE_URL" -v ON_ERROR_STOP=1 -c "INSERT INTO bank_health_probes (probe_name) VALUES ('f0_separation_probe') ON CONFLICT (probe_name) DO NOTHING;" >/dev/null
if psql "$FAKE_BANK_DATABASE_URL" -c "SELECT 1 FROM tenants;" 2>/dev/null; then
  echo "ERROR: fake_bank_sandbox contains gateway tables" >&2
  exit 1
fi

echo "ALL F0 DB VERIFICATION CHECKS PASSED"
