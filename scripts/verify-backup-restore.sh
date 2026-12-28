#!/usr/bin/env bash
set -euo pipefail

# Isolated PostgreSQL 17 fresh-cluster pg_dumpall/pg_dump/pg_restore drill (M4/G1 evidence).
# - Sanitizes inherited libpq/psql environment variables (PGHOSTADDR, PGOPTIONS,
#   PGSERVICE, PSQLRC, etc.) so nothing can redirect connections or alter psql behavior.
# - Validates DRILL_PG_PORT and DRILL_RESTORE_PG_PORT as distinct numeric unprivileged
#   ports (1024..65535) and binds exclusively to 127.0.0.1 with private chmod 700 dirs.
# - Initializes TWO independent PG17 clusters (source + fresh target), verifies PG major=17
#   and cluster identities before any SQL, dumps global roles (pg_dumpall --globals-only
#   --no-role-passwords) plus gateway/fake-bank custom dumps, and restores into the fresh
#   target cluster.
# - Scope limit: verifies fresh-cluster global role recovery, schema, _sqlx_migrations
#   parity, exact table identities, synthetic counts/minor-unit sums, and restored
#   least-privilege/RLS invariants only; does NOT establish full M4/G1 sign-off or
#   production RPO/RTO guarantees.

# Sanitize inherited libpq / psql variables before any PostgreSQL client call.
unset PGHOST PGHOSTADDR PGPORT PGDATABASE PGUSER PGPASSWORD PGPASSFILE \
  PGSERVICE PGSERVICEFILE PGOPTIONS PGSSLMODE PGSSLROOTCERT PGSSLCERT \
  PGSSLKEY PGCLIENTENCODING PGTARGETSESSIONATTRS PSQLRC PSQL_HISTORY \
  2>/dev/null || true

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DRILL_PG_PORT="${DRILL_PG_PORT:-25449}"
DRILL_RESTORE_PG_PORT="${DRILL_RESTORE_PG_PORT:-25450}"

for port_var in "$DRILL_PG_PORT" "$DRILL_RESTORE_PG_PORT"; do
  if ! [[ "$port_var" =~ ^[0-9]+$ ]] || [ "$port_var" -lt 1024 ] || [ "$port_var" -gt 65535 ]; then
    echo "ERROR: drill port must be a numeric port in 1024..65535, got '${port_var}'" >&2
    exit 1
  fi
done
if [ "$DRILL_PG_PORT" -eq "$DRILL_RESTORE_PG_PORT" ]; then
  echo "ERROR: DRILL_PG_PORT and DRILL_RESTORE_PG_PORT must be distinct (${DRILL_PG_PORT})" >&2
  exit 1
fi

for cmd in initdb pg_ctl pg_dump pg_dumpall pg_restore psql sqlx; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: required tool '$cmd' not found in PATH" >&2
    exit 1
  fi
done

PG_VER="$(pg_ctl --version)"
if ! [[ "$PG_VER" =~ ([0-9]+)\.[0-9]+ ]] || [ "${BASH_REMATCH[1]}" != "17" ]; then
  echo "ERROR: PostgreSQL 17 required, found '${PG_VER}'" >&2
  exit 1
fi
echo "Using PostgreSQL binary: ${PG_VER}"

BASE_TMP="${TMPDIR:-/tmp}"
WORK_DIR="$(mktemp -d "${BASE_TMP%/}/pp-backup-drill.XXXXXX")"
chmod 700 "$WORK_DIR"
PG_DATA_SRC="${WORK_DIR}/pgdata-src"
PG_DATA_DST="${WORK_DIR}/pgdata-dst"
DUMP_DIR="${WORK_DIR}/dumps"
mkdir -p "$DUMP_DIR"
chmod 700 "$DUMP_DIR"

cleanup() {
  if [ -n "${PG_DATA_SRC:-}" ] && [ -d "$PG_DATA_SRC" ]; then
    pg_ctl -D "$PG_DATA_SRC" -m immediate stop >/dev/null 2>&1 || true
  fi
  if [ -n "${PG_DATA_DST:-}" ] && [ -d "$PG_DATA_DST" ]; then
    pg_ctl -D "$PG_DATA_DST" -m immediate stop >/dev/null 2>&1 || true
  fi
  if [ -n "${WORK_DIR:-}" ] && [[ "$WORK_DIR" == "${BASE_TMP%/}/pp-backup-drill."* ]] && [ -d "$WORK_DIR" ]; then
    rm -rf "$WORK_DIR"
  fi
}
trap cleanup EXIT

verify_cluster_identity() {
  local port="$1"
  local data_dir="$2"
  local info actual_dir resolved_actual resolved_expected
  info="$(psql -X -h 127.0.0.1 -p "$port" -U postgres -d postgres -t -A -v ON_ERROR_STOP=1 \
    -c "SELECT (current_setting('server_version_num')::int / 10000)::text || '|' || coalesce(host(inet_server_addr()), '') || '|' || coalesce(inet_server_port()::text, '');")"
  actual_dir="$(psql -X -h 127.0.0.1 -p "$port" -U postgres -d postgres -t -A -v ON_ERROR_STOP=1 \
    -c "SELECT current_setting('data_directory');")"
  resolved_actual="$(cd "$actual_dir" && pwd -P)"
  resolved_expected="$(cd "$data_dir" && pwd -P)"
  if [ "$info" != "17|127.0.0.1|${port}" ] || [ "$resolved_actual" != "$resolved_expected" ]; then
    echo "ERROR: cluster identity mismatch: info='${info}' dir='${resolved_actual}' expected='17|127.0.0.1|${port}' dir='${resolved_expected}'" >&2
    exit 1
  fi
}

initdb -D "$PG_DATA_SRC" -U postgres --auth=trust >/dev/null
pg_ctl -D "$PG_DATA_SRC" -o "-p ${DRILL_PG_PORT} -k ${WORK_DIR} -h 127.0.0.1" -l "${WORK_DIR}/pg-src.log" start >/dev/null
verify_cluster_identity "$DRILL_PG_PORT" "$PG_DATA_SRC"

initdb -D "$PG_DATA_DST" -U postgres --auth=trust >/dev/null
pg_ctl -D "$PG_DATA_DST" -o "-p ${DRILL_RESTORE_PG_PORT} -k ${WORK_DIR} -h 127.0.0.1" -l "${WORK_DIR}/pg-dst.log" start >/dev/null
verify_cluster_identity "$DRILL_RESTORE_PG_PORT" "$PG_DATA_DST"

# Least-privilege runtime roles matching gateway_app and fakebank_app contracts on source cluster.
psql -X -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 \
  -c "CREATE ROLE gateway_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;" \
  -c "CREATE ROLE fakebank_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;" \
  -c "CREATE DATABASE gateway_src;" \
  -c "CREATE DATABASE fakebank_src;" >/dev/null

echo "=== 1. Gateway: apply canonical migrations & seed synthetic scoped data ==="
sqlx migrate run \
  --source "${ROOT_DIR}/migrations/gateway" \
  --database-url "postgresql://postgres@127.0.0.1:${DRILL_PG_PORT}/gateway_src" >/dev/null

psql -X -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d gateway_src -v ON_ERROR_STOP=1 <<'SQL'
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

echo "=== 2. Fake-bank: apply migrations & seed synthetic virtual transfer ==="
sqlx migrate run \
  --source "${ROOT_DIR}/migrations/fake-bank" \
  --database-url "postgresql://postgres@127.0.0.1:${DRILL_PG_PORT}/fakebank_src" >/dev/null

psql -X -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d fakebank_src -v ON_ERROR_STOP=1 <<'SQL'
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

echo "=== 3. Dump globals + databases from source cluster & restore to fresh target cluster ==="
# Exclude bootstrap superuser 'postgres' statements so ON_ERROR_STOP succeeds cleanly on the fresh target cluster.
pg_dumpall -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres --globals-only --no-role-passwords \
  | grep -Ev '^(CREATE|ALTER) ROLE postgres(;| )' > "${DUMP_DIR}/globals.sql"

pg_dump -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -Fc -f "${DUMP_DIR}/gateway.dump" gateway_src
pg_dump -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -Fc -f "${DUMP_DIR}/fakebank.dump" fakebank_src

psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 \
  -f "${DUMP_DIR}/globals.sql" >/dev/null

psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 \
  -c "CREATE DATABASE gateway_restored;" \
  -c "CREATE DATABASE fakebank_restored;" >/dev/null

pg_restore -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres --exit-on-error -d gateway_restored "${DUMP_DIR}/gateway.dump"
pg_restore -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres --exit-on-error -d fakebank_restored "${DUMP_DIR}/fakebank.dump"

echo "=== 4. Verify fresh target cluster: gateway parity, global roles & RLS ==="
GW_SRC_MIG="$(psql -X -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d gateway_src -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), string_agg(version::text || ':' || encode(checksum, 'hex'), ',' ORDER BY version) FROM _sqlx_migrations WHERE success;")"
GW_RST_MIG="$(psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d gateway_restored -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), string_agg(version::text || ':' || encode(checksum, 'hex'), ',' ORDER BY version) FROM _sqlx_migrations WHERE success;")"
if [ "$GW_SRC_MIG" != "$GW_RST_MIG" ] || [ -z "$GW_RST_MIG" ]; then
  echo "ERROR: gateway _sqlx_migrations mismatch: src='$GW_SRC_MIG' rst='$GW_RST_MIG'" >&2
  exit 1
fi
GW_MIG_COUNT="${GW_RST_MIG%%|*}"
echo "Gateway _sqlx_migrations parity OK (count=${GW_MIG_COUNT})"

GW_SRC_TABLES="$(psql -X -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d gateway_src -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'app';")"
GW_RST_TABLES="$(psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d gateway_restored -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'app';")"
if [ "$GW_SRC_TABLES" != "$GW_RST_TABLES" ] || [ -z "$GW_RST_TABLES" ]; then
  echo "ERROR: gateway app.* table identity mismatch: src='$GW_SRC_TABLES' rst='$GW_RST_TABLES'" >&2
  exit 1
fi
GW_TABLE_COUNT="${GW_RST_TABLES%%|*}"
echo "Gateway app.* exact table parity OK (tables=${GW_TABLE_COUNT})"

ROLE_FLAGS="$(psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d gateway_restored -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), bool_or(rolsuper), bool_or(rolbypassrls) FROM pg_roles WHERE rolname IN ('gateway_app', 'app_runtime', 'app_owner', 'app_worker', 'app_readonly');")"
if [ "$ROLE_FLAGS" != "5|f|f" ]; then
  echo "ERROR: unexpected global role state on fresh target cluster: $ROLE_FLAGS" >&2
  exit 1
fi
echo "Fresh-cluster global roles restored OK (roles=5, rolsuper=f, rolbypassrls=f)"

if psql -X "postgresql://gateway_app@127.0.0.1:${DRILL_RESTORE_PG_PORT}/gateway_restored" -v ON_ERROR_STOP=1 -c "SET ROLE app_runtime; CREATE TABLE app.should_fail (id int);" 2>/dev/null; then
  echo "ERROR: gateway_app was able to CREATE TABLE on fresh target cluster" >&2
  exit 1
fi

GW_VERIFY="$(psql -X "postgresql://gateway_app@127.0.0.1:${DRILL_RESTORE_PG_PORT}/gateway_restored" -t -A -v ON_ERROR_STOP=1 <<'SQL'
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

echo "=== 5. Verify fresh target cluster: fake-bank parity & isolation ==="
FB_SRC_MIG="$(psql -X -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d fakebank_src -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), string_agg(version::text || ':' || encode(checksum, 'hex'), ',' ORDER BY version) FROM _sqlx_migrations WHERE success;")"
FB_RST_MIG="$(psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d fakebank_restored -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), string_agg(version::text || ':' || encode(checksum, 'hex'), ',' ORDER BY version) FROM _sqlx_migrations WHERE success;")"
if [ "$FB_SRC_MIG" != "$FB_RST_MIG" ] || [ -z "$FB_RST_MIG" ]; then
  echo "ERROR: fake-bank _sqlx_migrations mismatch: src='$FB_SRC_MIG' rst='$FB_RST_MIG'" >&2
  exit 1
fi
FB_MIG_COUNT="${FB_RST_MIG%%|*}"
echo "Fake-bank _sqlx_migrations parity OK (count=${FB_MIG_COUNT})"

FB_SRC_TABLES="$(psql -X -h 127.0.0.1 -p "$DRILL_PG_PORT" -U postgres -d fakebank_src -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'public';")"
FB_RST_TABLES="$(psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d fakebank_restored -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), string_agg(table_name, ',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = 'public';")"
if [ "$FB_SRC_TABLES" != "$FB_RST_TABLES" ] || [ -z "$FB_RST_TABLES" ]; then
  echo "ERROR: fake-bank public.* table identity mismatch: src='$FB_SRC_TABLES' rst='$FB_RST_TABLES'" >&2
  exit 1
fi
FB_TABLE_COUNT="${FB_RST_TABLES%%|*}"
echo "Fake-bank public.* exact table parity OK (tables=${FB_TABLE_COUNT})"

if psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d fakebank_restored -v ON_ERROR_STOP=1 -c "SELECT 1 FROM app.tenants;" 2>/dev/null; then
  echo "ERROR: fakebank_restored unexpectedly contains app.tenants" >&2
  exit 1
fi

FB_ROLE_FLAGS="$(psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d fakebank_restored -t -A -v ON_ERROR_STOP=1 -c "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = 'fakebank_app';")"
if [ "$FB_ROLE_FLAGS" != "f|f" ]; then
  echo "ERROR: unexpected privileged flags on fakebank_app: $FB_ROLE_FLAGS" >&2
  exit 1
fi

FB_ACCTS="$(psql -X -h 127.0.0.1 -p "$DRILL_RESTORE_PG_PORT" -U postgres -d fakebank_restored -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), coalesce(sum(balance_minor), 0) FROM public.bank_virtual_accounts;")"
FB_XFER="$(psql -X "postgresql://fakebank_app@127.0.0.1:${DRILL_RESTORE_PG_PORT}/fakebank_restored" -t -A -v ON_ERROR_STOP=1 -c "SELECT count(*), coalesce(sum(amount_minor), 0) FROM public.bank_transfers;")"
echo "Fake-bank restored accounts=${FB_ACCTS}, transfers=${FB_XFER}"
if [ "$FB_ACCTS" != "2|150000" ] || [ "$FB_XFER" != "1|15000" ]; then
  echo "ERROR: fake-bank restored totals mismatch: accounts=$FB_ACCTS transfers=$FB_XFER" >&2
  exit 1
fi

echo "FRESH-CLUSTER ISOLATED BACKUP/RESTORE DRILL PASSED (gateway + fake-bank + globals)"
