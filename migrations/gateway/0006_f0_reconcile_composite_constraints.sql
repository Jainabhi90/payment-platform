-- F0-DB-RECONCILE: Reconcile Supabase F0 schema with PRD DB-01 composite scope
-- and local Docker login-role bridges.
-- Safe and idempotent; does not modify 0001-0005.

set role app_owner;

-- 1. Enforce composite (tenant_id, mode) integrity per PRD DB-01
do $$
begin
  if not exists (
    select 1 from pg_constraint
    where conname = 'tenants_id_mode_unique' and conrelid = 'app.tenants'::regclass
  ) then
    alter table app.tenants add constraint tenants_id_mode_unique unique (id, mode);
  end if;

  if not exists (
    select 1 from pg_constraint
    where conname = 'api_credentials_tenant_mode_fk' and conrelid = 'app.api_credentials'::regclass
  ) then
    alter table app.api_credentials
      add constraint api_credentials_tenant_mode_fk
      foreign key (tenant_id, mode) references app.tenants (id, mode) on delete cascade;
  end if;
end
$$;

-- 2. Environment mode helper for transaction-scoped context
create or replace function app.current_mode() returns app.environment_mode
language sql stable as $$
  select nullif(current_setting('app.mode', true), '')::app.environment_mode
$$;

revoke all on function app.current_mode() from public;
grant execute on function app.current_mode() to app_runtime, app_worker, app_readonly;

reset role;

-- 3. Portable login-role bridge for local Docker (and any pre-created login roles)
do $$
begin
  if exists (select 1 from pg_roles where rolname = 'gateway_migrator') then
    grant app_migrator to gateway_migrator;
  end if;
  if exists (select 1 from pg_roles where rolname = 'gateway_app') then
    grant app_runtime to gateway_app;
  end if;
end
$$;
