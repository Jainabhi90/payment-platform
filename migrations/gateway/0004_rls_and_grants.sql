-- F0-DB-05 / F0-DB-09: tenant isolation, least-privilege grants and RLS.
-- Isolation model:
--   * the backend derives tenant context from a verified credential, never from the client;
--   * it calls select set_config('app.tenant_id', $1, true) in the same transaction;
--   * every tenant-owned table has RLS on, keyed to app.current_tenant_id();
--   * runtime roles hold no DELETE on business tables and no access to secret_hash.

set role app_owner;

create or replace function app.is_platform_admin() returns boolean
language sql stable security definer set search_path = app, pg_temp as $$
  select exists (
    select 1
    from app.platform_admins pa
    where pa.user_id = app.current_user_id()
      and pa.revoked_at is null
  )
$$;

-- Helper functions: execute for the three runtime roles only, not for PUBLIC.
revoke all on function app.is_platform_admin() from public;
revoke all on function app.current_tenant_id() from public;
revoke all on function app.current_user_id() from public;
grant execute on function app.is_platform_admin(), app.current_tenant_id(), app.current_user_id()
  to app_runtime, app_worker, app_readonly;

-- ---------------------------------------------------------------- grants
revoke all on app.tenants, app.users, app.roles, app.memberships,
              app.api_credentials, app.platform_admins, app.audit_events
  from public;

-- runtime: the Rust API process
grant select, insert, update on app.tenants to app_runtime;
grant select, insert, update on app.users to app_runtime;
grant select, insert, update on app.memberships to app_runtime;
grant select on app.roles to app_runtime;
grant select on app.platform_admins to app_runtime;
grant select, insert on app.audit_events to app_runtime;

-- api_credentials: column-level grants. secret_hash is never selectable by the runtime.
grant insert, update on app.api_credentials to app_runtime;
grant select (id, tenant_id, name, mode, key_prefix, scopes, status, created_by,
              created_at, updated_at, last_used_at, expires_at, revoked_at, rotated_from)
  on app.api_credentials to app_runtime;

-- worker: background jobs (outbox consumers, reconciliation runners)
grant select on app.tenants, app.users, app.memberships to app_worker;
grant select on app.roles to app_worker;
grant select, insert on app.audit_events to app_worker;

-- readonly: reporting and support read models. No credential material at all.
grant select on app.tenants, app.users, app.memberships, app.roles, app.audit_events to app_readonly;

-- ---------------------------------------------------------------- RLS
alter table app.tenants         enable row level security;
alter table app.users           enable row level security;
alter table app.roles           enable row level security;
alter table app.memberships     enable row level security;
alter table app.api_credentials enable row level security;
alter table app.platform_admins enable row level security;
alter table app.audit_events    enable row level security;

-- tenants: the caller sees exactly the tenant it is scoped to.
create policy tenants_select_scope on app.tenants
  for select to app_runtime, app_worker, app_readonly
  using (id = app.current_tenant_id() or app.is_platform_admin());

create policy tenants_insert_self_serve on app.tenants
  for insert to app_runtime
  with check (true);

create policy tenants_update_scope on app.tenants
  for update to app_runtime
  using (id = app.current_tenant_id() or app.is_platform_admin())
  with check (id = app.current_tenant_id() or app.is_platform_admin());

-- users: yourself, people in the current tenant, or a platform admin.
create policy users_select_scope on app.users
  for select to app_runtime, app_worker, app_readonly
  using (
    id = app.current_user_id()
    or app.is_platform_admin()
    or exists (
      select 1 from app.memberships m
      where m.user_id = app.users.id
        and m.tenant_id = app.current_tenant_id()
    )
  );

create policy users_insert_self on app.users
  for insert to app_runtime
  with check (id = app.current_user_id());

create policy users_update_self on app.users
  for update to app_runtime
  using (id = app.current_user_id())
  with check (id = app.current_user_id());

-- roles: a platform-wide catalogue, readable by every role.
create policy roles_select_all on app.roles
  for select to app_runtime, app_worker, app_readonly
  using (true);

-- memberships: rows of the current tenant, plus your own rows anywhere.
create policy memberships_select_scope on app.memberships
  for select to app_runtime, app_worker, app_readonly
  using (
    tenant_id = app.current_tenant_id()
    or user_id = app.current_user_id()
    or app.is_platform_admin()
  );

create policy memberships_insert_scope on app.memberships
  for insert to app_runtime
  with check (tenant_id = app.current_tenant_id());

create policy memberships_update_scope on app.memberships
  for update to app_runtime
  using (tenant_id = app.current_tenant_id())
  with check (tenant_id = app.current_tenant_id());

-- api_credentials: tenant-scoped. Row visibility and column grants both apply.
create policy api_credentials_select_scope on app.api_credentials
  for select to app_runtime
  using (tenant_id = app.current_tenant_id());

create policy api_credentials_insert_scope on app.api_credentials
  for insert to app_runtime
  with check (tenant_id = app.current_tenant_id());

create policy api_credentials_update_scope on app.api_credentials
  for update to app_runtime
  using (tenant_id = app.current_tenant_id())
  with check (tenant_id = app.current_tenant_id());

-- platform_admins: you can only see your own grant.
create policy platform_admins_select_self on app.platform_admins
  for select to app_runtime
  using (user_id = app.current_user_id());

-- audit_events: read your tenant's trail; append only, and only within your tenant.
create policy audit_events_select_scope on app.audit_events
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() or app.is_platform_admin());

create policy audit_events_insert_scope on app.audit_events
  for insert to app_runtime, app_worker
  with check (tenant_id = app.current_tenant_id());

-- No UPDATE or DELETE policy exists on audit_events, and no such grant is held.

-- ---------------------------------------------------------------- Supabase-only roles
do $$
declare
  r text;
  t text;
begin
  foreach r in array array['anon', 'authenticated', 'service_role'] loop
    if exists (select 1 from pg_roles where rolname = r) then
      foreach t in array array['tenants', 'users', 'roles', 'memberships',
                               'api_credentials', 'platform_admins', 'audit_events'] loop
        execute format('revoke all on app.%I from %I', t, r);
      end loop;
    end if;
  end loop;
end
$$;

reset role;
