#!/usr/bin/env bash
set -euo pipefail

# Isolated PostgreSQL 17 pg_dump/pg_restore drill (M4/G1 evidence).
# - Spins up an ephemeral local PG17 cluster in mktemp -d on 127.0.0.1.
# - Never touches existing databases, Docker volumes, .env files, or remote hosts.
# - Exercises gateway and fake-bank separately with strictly synthetic fixtures.
# - Scope limit: verifies schema, _sqlx_migrations parity, synthetic counts/minor-unit
#   sums, and restored least-privilege/RLS invariants only; does NOT establish full
#   M4/G1 sign-off or production RPO/RTO guarantees.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRILL_PG_PORT="${DRILL_PG_PORT:-25449}"

for cmd in initdb pg_ctl pg_dump pg_restore psql sqlx; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: required tool '$cmd' not found in PATH" >&2
    exit 1
  fi
done

PG_VER="$(pg_ctl --version)"
echo "Using PostgreSQL binary: ${PG_VER}"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/pp-backup-drill.XXXXXX")"
PG_DATA="${WORK_DIR}/pgdata"
DUMP_DIR="${WORK_DIR}/dumps"
mkdir -p "$DUMP_DIR"

cleanup() {
  pg_ctl -D "$PG_DATA" -m immediate stop >/dev/null 2>&1 || true
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

initdb -D "$PG_DATA" -U postgres --auth=trust >/dev/null
pg_ctl -D "$PG_DATA" -o "-p ${DRILL_PG_PORT} -k ${WORK_DIR} -h 127.0.0.1" -l "${WORK_DIR}/pg.log" start >/dev/null

# Least-privilege runtime roles matching gateway_app and fakebank_app contracts.
psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 \
  -c "CREATE ROLE gateway_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;" \
  -c "CREATE ROLE fakebank_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;" \
  -c "CREATE DATABASE gateway_src;" \
  -c "CREATE DATABASE gateway_restored;" \
  -c "CREATE DATABASE fakebank_src;" \
  -c "CREATE DATABASE fakebank_restored;" >/dev/null

echo "=== 1. Gateway: apply canonical migrations & seed synthetic scoped data ==="
sqlx migrate run \
  --source "${ROOT_DIR}/migrations/gateway" \
  --database-url "postgresql://postgres@127.0.0.1:${DRILL_PG_PORT}/gateway_src" >/dev/null

psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d gateway_src -v ON_ERROR_STOP=1 <<'SQL'
GRANT app_runtime TO gateway_app;

BEGIN;
SET LOCAL ROLE app_runtime;

INSERT INTO app.tenants (id, slug, name, status, mode) VALUES
  ('11111111-1111-4111-8111-111111111111', 'drill-tenant-a', 'Drill Tenant A', 'active', 'test'),
  ('22222222-2222-4222-8222-222222222222', 'drill-tenant-b', 'Drill Tenant B', 'active', 'test');

SELECT set_config('app.tenant_id', '11111111-1111-4111-8111-111111111111', true);
SELECT set_config('app.mode', 'test', true);

INSERT INTO app.orders (tenant_id, mode, merchant_reference, amount_minor, currency) VALUES
  ('11111111-1111-4111-8111-111111111111', 'test', 'drill-ord-a1', 15000, 'INR'),
  ('11111111-1111-4111-8111-111111111111', 'test', 'drill-ord-a2', 25000, 'INR');

INSERT INTO app.outbox_events (tenant_id, mode, event_type, aggregate_id, aggregate_version, payload_json) VALUES
  ('11111111-1111-4111-8111-111111111111', 'test', 'payment.paid', 'pi_drill_1', 1, '{"id":"evt_drill_1","type":"payment.paid"}');

SELECT set_config('app.tenant_id', '22222222-2222-4222-8222-222222222222', true);
INSERT INTO app.orders (tenant_id, mode, merchant_reference, amount_minor, currency) VALUES
  ('22222222-2222-4222-8222-222222222222', 'test', 'drill-ord-b1', 7500, 'INR');

COMMIT;
SQL

echo "=== 2. Gateway: pg_dump -Fc -> pg_restore -> verify parity & RLS ==="
pg_dump -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -Fc -f "${DUMP_DIR}/gateway.dump" gateway_src
pg_restore -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres --exit-on-error -d gateway_restored "${DUMP_DIR}/gateway.dump"

GW_SRC_MIG="$(psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d gateway_src -t -A -c "SELECT count(*), string_agg(version::text || ':' || encode(checksum, 'hex'), ',' ORDER BY version) FROM _sqlx_migrations WHERE success;")"
GW_RST_MIG="$(psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d gateway_restored -t -A -c "SELECT count(*), string_agg(version::text || ':' || encode(checksum, 'hex'), ',' ORDER BY version) FROM _sqlx_migrations WHERE success;")"
if [ "$GW_SRC_MIG" != "$GW_RST_MIG" ] || [ -z "$GW_RST_MIG" ]; then
  echo "ERROR: gateway _sqlx_migrations mismatch: src='$GW_SRC_MIG' rst='$GW_RST_MIG'" >&2
  exit 1
fi
GW_MIG_COUNT="${GW_RST_MIG%%|*}"
echo "Gateway _sqlx_migrations parity OK (count=${GW_MIG_COUNT})"

GW_SRC_TABLES="$(psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d gateway_src -t -A -c "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'app';")"
GW_RST_TABLES="$(psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d gateway_restored -t -A -c "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'app';")"
if [ "$GW_SRC_TABLES" != "$GW_RST_TABLES" ]; then
  echo "ERROR: gateway app.* table count mismatch: src=$GW_SRC_TABLES rst=$GW_RST_TABLES" >&2
  exit 1
fi
echo "Gateway app.* table count parity OK (tables=${GW_RST_TABLES})"

# Verify runtime role flags (no superuser, no bypassrls)
ROLE_FLAGS="$(psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d gateway_restored -t -A -c "SELECT bool_or(rolsuper), bool_or(rolbypassrls) FROM pg_roles WHERE rolname IN ('gateway_app', 'app_runtime');")"
if [ "$ROLE_FLAGS" != "f|f" ]; then
  echo "ERROR: unexpected privileged flags on gateway runtime roles: $ROLE_FLAGS" >&2
  exit 1
fi

# Verify restored DDL denial, fail-closed unset RLS, and exact per-tenant counts & minor-unit sums as gateway_app
if psql "postgresql://gateway_app@127.0.0.1:${DRILL_PG_PORT}/gateway_restored" -c "SET ROLE app_runtime; CREATE TABLE app.should_fail (id int);" 2>/dev/null; then
  echo "ERROR: gateway_app was able to CREATE TABLE on restored DB" >&2
  exit 1
fi

GW_VERIFY="$(psql "postgresql://gateway_app@127.0.0.1:${DRILL_PG_PORT}/gateway_restored" -t -A -v ON_ERROR_STOP=1 <<'SQL'
BEGIN;
SET LOCAL ROLE app_runtime;
SELECT 'unset_orders=' || count(*) FROM app.orders;

SELECT set_config('app.tenant_id', '11111111-1111-4111-8111-111111111111', true);
SELECT set_config('app.mode', 'test', true);
SELECT 'tenant_a_orders=' || count(*) || '|sum=' || coalesce(sum(amount_minor), 0) FROM app.orders;
SELECT 'tenant_a_outbox=' || count(*) FROM app.outbox_events;

SELECT set_config('app.tenant_id', '22222222-2222-4222-8222-222222222222', true);
SELECT 'tenant_b_orders=' || count(*) || '|sum=' || coalesce(sum(amount_minor), 0) FROM app.orders;
COMMIT;
SQL
)"
echo "$GW_VERIFY"
echo "$GW_VERIFY" | grep -q "unset_orders=0"
echo "$GW_VERIFY" | grep -q "tenant_a_orders=2|sum=40000"
echo "$GW_VERIFY" | grep -q "tenant_a_outbox=1"
echo "$GW_VERIFY" | grep -q "tenant_b_orders=1|sum=7500"

echo "=== 3. Fake-bank: apply migrations & seed synthetic virtual transfer ==="
sqlx migrate run \
  --source "${ROOT_DIR}/migrations/fake-bank" \
  --database-url "postgresql://postgres@127.0.0.1:${DRILL_PG_PORT}/fakebank_src" >/dev/null

psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d fakebank_src -v ON_ERROR_STOP=1 <<'SQL'
INSERT INTO public.bank_virtual_accounts (account_id, balance_minor) VALUES
  ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', 100000),
  ('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', 50000);

SELECT public.bank_transfer(
  'cccccccc-cccc-4ccc-8ccc-cccccccccccc',
  'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',
  'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb',
  15000
);
SQL

echo "=== 4. Fake-bank: pg_dump -Fc -> pg_restore -> verify parity & isolation ==="
pg_dump -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -Fc -f "${DUMP_DIR}/fakebank.dump" fakebank_src
pg_restore -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres --exit-on-error -d fakebank_restored "${DUMP_DIR}/fakebank.dump"

FB_SRC_MIG="$(psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d fakebank_src -t -A -c "SELECT count(*), string_agg(version::text || ':' || encode(checksum, 'hex'), ',' ORDER BY version) FROM _sqlx_migrations WHERE success;")"
FB_RST_MIG="$(psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d fakebank_restored -t -A -c "SELECT count(*), string_agg(version::text || ':' || encode(checksum, 'hex'), ',' ORDER BY version) FROM _sqlx_migrations WHERE success;")"
if [ "$FB_SRC_MIG" != "$FB_RST_MIG" ] || [ -z "$FB_RST_MIG" ]; then
  echo "ERROR: fake-bank _sqlx_migrations mismatch: src='$FB_SRC_MIG' rst='$FB_RST_MIG'" >&2
  exit 1
fi
FB_MIG_COUNT="${FB_RST_MIG%%|*}"
echo "Fake-bank _sqlx_migrations parity OK (count=${FB_MIG_COUNT})"

if psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d fakebank_restored -c "SELECT 1 FROM app.tenants;" 2>/dev/null; then
  echo "ERROR: fakebank_restored unexpectedly contains app.tenants" >&2
  exit 1
fi

FB_ROLE_FLAGS="$(psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d fakebank_restored -t -A -c "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = 'fakebank_app';")"
if [ "$FB_ROLE_FLAGS" != "f|f" ]; then
  echo "ERROR: unexpected privileged flags on fakebank_app: $FB_ROLE_FLAGS" >&2
  exit 1
fi

FB_ACCTS="$(psql -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d fakebank_restored -t -A -c "SELECT count(*), coalesce(sum(balance_minor), 0) FROM public.bank_virtual_accounts;")"
FB_XFER="$(psql "postgresql://fakebank_app@127.0.0.1:${DRILL_PG_PORT}/fakebank_restored" -t -A -c "SELECT count(*), coalesce(sum(amount_minor), 0) FROM public.bank_transfers;")"
echo "Fake-bank restored accounts=${FB_ACCTS}, transfers=${FB_XFER}"
if [ "$FB_ACCTS" != "2|150000" ] || [ "$FB_XFER" != "1|15000" ]; then
  echo "ERROR: fake-bank restored totals mismatch: accounts=$FB_ACCTS transfers=$FB_XFER" >&2
  exit 1
fi

echo "ISOLATED BACKUP/RESTORE DRILL PASSED (gateway + fake-bank)"
