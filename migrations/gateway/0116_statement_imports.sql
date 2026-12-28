-- IMP-01..06 (Durable Sandbox Batch & Row Deduplication):
-- Stores immutable Test-mode statement-import batches and accepted rows with
-- composite (tenant_id, mode) scope, scoped idempotency_key, unique row_sha256
-- deduplication, append-only immutability triggers, least-privilege grants, and
-- ENABLE/FORCE RLS.

set role app_owner;

-- ---------------------------------------------------------------- statement_import_batches
create table app.statement_import_batches (
  id                uuid primary key default gen_random_uuid(),
  tenant_id         uuid not null,
  mode              app.environment_mode not null check (mode = 'test'),
  idempotency_key   text not null check (btrim(idempotency_key) <> ''),
  request_hash      text not null check (btrim(request_hash) <> ''),
  format            text not null check (format in ('CSV', 'JSONL')),
  total_rows        integer not null check (total_rows >= 0),
  accepted_count    integer not null check (accepted_count >= 0),
  duplicate_count   integer not null check (duplicate_count >= 0),
  quarantined_count integer not null check (quarantined_count >= 0),
  created_at        timestamptz not null default now(),
  constraint statement_import_batches_counts_check
    check (accepted_count + duplicate_count + quarantined_count = total_rows),
  constraint statement_import_batches_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint statement_import_batches_id_scope_unique
    unique (id, tenant_id, mode),
  constraint statement_import_batches_idem_unique
    unique (tenant_id, mode, idempotency_key)
);

create index statement_import_batches_tenant_created_idx
  on app.statement_import_batches (tenant_id, mode, created_at desc, id);

-- ---------------------------------------------------------------- statement_import_rows
create table app.statement_import_rows (
  id                  uuid primary key default gen_random_uuid(),
  tenant_id           uuid not null,
  mode                app.environment_mode not null check (mode = 'test'),
  batch_id            uuid not null,
  row_number          integer not null check (row_number >= 1),
  external_ref        text not null check (btrim(external_ref) <> ''),
  kind                text not null check (kind in ('credit', 'debit', 'settlement')),
  amount_minor        app.money_minor not null check (amount_minor > 0),
  currency            app.currency_code not null check (currency = 'INR'),
  occurred_at_rfc3339 text not null check (btrim(occurred_at_rfc3339) <> ''),
  row_sha256          bytea not null check (octet_length(row_sha256) = 32),
  created_at          timestamptz not null default now(),
  constraint statement_import_rows_batch_fk
    foreign key (batch_id, tenant_id, mode)
    references app.statement_import_batches (id, tenant_id, mode) on delete restrict,
  constraint statement_import_rows_unique_hash
    unique (tenant_id, mode, row_sha256),
  constraint statement_import_rows_unique_row_num
    unique (tenant_id, mode, batch_id, row_number)
);

create index statement_import_rows_batch_idx
  on app.statement_import_rows (tenant_id, mode, batch_id, row_number);

-- ---------------------------------------------------------------- immutability triggers
create or replace function app.reject_statement_import_mutation() returns trigger
language plpgsql as $$
begin
  raise exception 'statement import batches and rows are immutable'
    using errcode = '42501';
end;
$$;

create trigger statement_import_batches_immutable
  before update or delete on app.statement_import_batches
  for each row execute function app.reject_statement_import_mutation();

create trigger statement_import_rows_immutable
  before update or delete on app.statement_import_rows
  for each row execute function app.reject_statement_import_mutation();

-- ---------------------------------------------------------------- grants (append-only)
revoke all on app.statement_import_batches, app.statement_import_rows from public;

grant select, insert on app.statement_import_batches, app.statement_import_rows to app_runtime, app_worker;
grant select on app.statement_import_batches, app.statement_import_rows to app_readonly;

-- ---------------------------------------------------------------- RLS (ENABLE + FORCE)
alter table app.statement_import_batches enable row level security;
alter table app.statement_import_batches force row level security;

create policy statement_import_batches_select_scope on app.statement_import_batches
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy statement_import_batches_insert_scope on app.statement_import_batches
  for insert to app_runtime, app_worker
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

alter table app.statement_import_rows enable row level security;
alter table app.statement_import_rows force row level security;

create policy statement_import_rows_select_scope on app.statement_import_rows
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy statement_import_rows_insert_scope on app.statement_import_rows
  for insert to app_runtime, app_worker
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

do $$
declare
  r text;
begin
  foreach r in array array['anon', 'authenticated', 'service_role'] loop
    if exists (select 1 from pg_roles where rolname = r) then
      execute format('revoke all on app.statement_import_batches, app.statement_import_rows from %I', r);
    end if;
  end loop;
end
$$;

reset role;
