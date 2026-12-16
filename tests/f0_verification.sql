-- F0-DB-09: tenant-isolation and privilege verification.
-- Runs in ONE transaction and rolls back: no synthetic data is left behind and the
-- append-only audit table is never touched destructively.
-- Run it as the bootstrap/owner role (postgres on Supabase, the compose superuser locally).
-- Every isolation check runs as app_runtime / app_readonly, never as the owner.

begin;

-- The verifying role must be able to assume the runtime roles to test them.
-- Supabase's postgres role creates these roles but is not automatically a member.
do $$
begin
  execute format('grant app_runtime, app_worker, app_readonly to %I', current_user);
end
$$;

create temp table f0_checks (
  n          int primary key,
  check_name text,
  passed     boolean,
  detail     text
) on commit drop;

grant all on f0_checks to app_runtime;

-- ---------------------------------------------------------------- fixtures
insert into app.tenants (id, slug, name, status, mode) values
  ('11111111-1111-4111-8111-111111111111', 'f0-tenant-a', 'F0 Tenant A', 'active', 'test'),
  ('22222222-2222-4222-8222-222222222222', 'f0-tenant-b', 'F0 Tenant B', 'active', 'test');

insert into app.users (id, email, display_name) values
  ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', 'f0-user-a@example.test', 'F0 User A'),
  ('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', 'f0-user-b@example.test', 'F0 User B');

insert into app.memberships (tenant_id, user_id, role_id, status)
select '11111111-1111-4111-8111-111111111111', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', id, 'active'
from app.roles where key = 'owner';

insert into app.memberships (tenant_id, user_id, role_id, status)
select '22222222-2222-4222-8222-222222222222', 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', id, 'active'
from app.roles where key = 'owner';

insert into app.api_credentials (tenant_id, name, mode, key_prefix, secret_hash, created_by) values
  ('11111111-1111-4111-8111-111111111111', 'A test key', 'test', 'pk_test_aaaabbbb',
   '$argon2id$v=19$m=65536,t=3,p=4$c2FsdHNhbHRzYWx0$Zml4dHVyZWhhc2hmaXh0dXJlaGFzaA',
   'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'),
  ('22222222-2222-4222-8222-222222222222', 'B test key', 'test', 'pk_test_ccccdddd',
   '$argon2id$v=19$m=65536,t=3,p=4$c2FsdHNhbHRzYWx0$Zml4dHVyZWhhc2hmaXh0dXJlaGFzaA',
   'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb');

insert into app.audit_events (tenant_id, actor_type, actor_user_id, action, resource_type, resource_id) values
  ('11111111-1111-4111-8111-111111111111', 'user', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', 'tenant.updated', 'tenant', '11111111-1111-4111-8111-111111111111'),
  ('22222222-2222-4222-8222-222222222222', 'user', 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', 'tenant.updated', 'tenant', '22222222-2222-4222-8222-222222222222');

-- ---------------------------------------------------------------- as app_runtime, tenant A
set local role app_runtime;
select set_config('app.tenant_id', '11111111-1111-4111-8111-111111111111', true);
select set_config('app.user_id',   'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', true);

insert into f0_checks values
  (1, 'tenants: tenant A sees exactly its own tenant',
   (select count(*) from app.tenants) = 1
   and (select bool_and(id = '11111111-1111-4111-8111-111111111111') from app.tenants),
   'rows=' || (select count(*) from app.tenants)),

  (2, 'memberships: tenant A sees only its own membership',
   (select count(*) from app.memberships) = 1
   and (select bool_and(tenant_id = '11111111-1111-4111-8111-111111111111') from app.memberships),
   'rows=' || (select count(*) from app.memberships)),

  (3, 'users: tenant A sees only its own member',
   (select count(*) from app.users) = 1
   and (select bool_and(id = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa') from app.users),
   'rows=' || (select count(*) from app.users)),

  (4, 'api_credentials: tenant A sees only its own key',
   (select count(*) from app.api_credentials) = 1
   and (select bool_and(tenant_id = '11111111-1111-4111-8111-111111111111') from app.api_credentials),
   'rows=' || (select count(*) from app.api_credentials)),

  (5, 'audit_events: tenant A sees only its own trail',
   (select count(*) from app.audit_events) = 1
   and (select bool_and(tenant_id = '11111111-1111-4111-8111-111111111111') from app.audit_events),
   'rows=' || (select count(*) from app.audit_events));

-- cross-tenant write must affect zero rows (RLS hides the row)
with u as (
  update app.tenants set name = 'hijacked'
  where id = '22222222-2222-4222-8222-222222222222'
  returning 1
)
insert into f0_checks (n, check_name, passed, detail)
select 6, 'tenants: updating tenant B from tenant A context affects 0 rows', count(*) = 0,
       'rows_updated=' || count(*)
from u;

-- own-tenant write must be allowed
with u as (
  update app.tenants set name = 'F0 Tenant A'
  where id = '11111111-1111-4111-8111-111111111111'
  returning 1
)
insert into f0_checks (n, check_name, passed, detail)
select 7, 'tenants: own tenant update is allowed', count(*) = 1,
       'own_rows_updated=' || count(*)
from u;

-- cross-tenant insert must raise a row-level security violation
do $$
begin
  insert into app.memberships (tenant_id, user_id, role_id, status)
  values ('22222222-2222-4222-8222-222222222222',
          'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',
          (select id from app.roles where key = 'viewer'),
          'active');
  insert into f0_checks values (8, 'memberships: cross-tenant insert rejected', false, 'insert succeeded');
exception when insufficient_privilege then
  insert into f0_checks values (8, 'memberships: cross-tenant insert rejected', true, 'sqlstate ' || sqlstate);
end
$$;

-- append-only audit table
do $$
begin
  update app.audit_events set outcome = 'failure';
  insert into f0_checks values (9, 'audit_events: UPDATE denied', false, 'update succeeded');
exception when insufficient_privilege then
  insert into f0_checks values (9, 'audit_events: UPDATE denied', true, 'sqlstate ' || sqlstate);
end
$$;

do $$
begin
  delete from app.audit_events;
  insert into f0_checks values (10, 'audit_events: DELETE denied', false, 'delete succeeded');
exception when insufficient_privilege then
  insert into f0_checks values (10, 'audit_events: DELETE denied', true, 'sqlstate ' || sqlstate);
end
$$;

do $$
begin
  truncate app.audit_events;
  insert into f0_checks values (11, 'audit_events: TRUNCATE denied', false, 'truncate succeeded');
exception when insufficient_privilege then
  insert into f0_checks values (11, 'audit_events: TRUNCATE denied', true, 'sqlstate ' || sqlstate);
end
$$;

do $$
begin
  perform secret_hash from app.api_credentials;
  insert into f0_checks values (12, 'api_credentials: secret_hash not selectable by runtime', false, 'column was readable');
exception when insufficient_privilege then
  insert into f0_checks values (12, 'api_credentials: secret_hash not selectable by runtime', true, 'sqlstate ' || sqlstate);
end
$$;

insert into f0_checks values
  (13, 'platform admin flag is false for a plain merchant user',
   app.is_platform_admin() = false, 'is_platform_admin=' || app.is_platform_admin());

-- ---------------------------------------------------------------- tenant B context
select set_config('app.tenant_id', '22222222-2222-4222-8222-222222222222', true);
select set_config('app.user_id',   'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', true);

insert into f0_checks values
  (14, 'tenant switch inside one transaction: tenant B sees only tenant B',
   (select count(*) from app.memberships) = 1
   and (select bool_and(tenant_id = '22222222-2222-4222-8222-222222222222') from app.memberships)
   and (select count(*) from app.api_credentials) = 1
   and (select bool_and(tenant_id = '22222222-2222-4222-8222-222222222222') from app.api_credentials),
   'memberships=' || (select count(*) from app.memberships)
     || ' credentials=' || (select count(*) from app.api_credentials));

-- ---------------------------------------------------------------- no context: fail closed
select set_config('app.tenant_id', '', true);
select set_config('app.user_id', '', true);

insert into f0_checks values
  (15, 'no tenant context: every tenant table returns 0 rows',
   (select count(*) from app.tenants) = 0
   and (select count(*) from app.memberships) = 0
   and (select count(*) from app.users) = 0
   and (select count(*) from app.api_credentials) = 0
   and (select count(*) from app.audit_events) = 0,
   'tenants=' || (select count(*) from app.tenants)
     || ' memberships=' || (select count(*) from app.memberships)
     || ' users=' || (select count(*) from app.users));

reset role;

-- ---------------------------------------------------------------- platform admin
insert into app.platform_admins (user_id, note)
values ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', 'F0 verification fixture');

set local role app_runtime;
select set_config('app.tenant_id', '11111111-1111-4111-8111-111111111111', true);
select set_config('app.user_id',   'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', true);

insert into f0_checks values
  (16, 'platform admin sees both tenants through the documented path',
   app.is_platform_admin() = true and (
     select count(*) from app.tenants
     where id in ('11111111-1111-4111-8111-111111111111', '22222222-2222-4222-8222-222222222222')
   ) = 2,
   'tenants=' || (
     select count(*) from app.tenants
     where id in ('11111111-1111-4111-8111-111111111111', '22222222-2222-4222-8222-222222222222')
   ));

reset role;

-- ---------------------------------------------------------------- catalogue checks
insert into f0_checks values
  (17, 'RLS is enabled on all seven app tables',
   (select count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace
    where n.nspname = 'app' and c.relrowsecurity
      and c.relname in ('tenants','users','roles','memberships','api_credentials','platform_admins','audit_events')) = 7,
   'rls_tables=' || (select count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace
    where n.nspname = 'app' and c.relrowsecurity)),

  (18, 'runtime holds no DELETE on tenants, users, memberships',
   not has_table_privilege('app_runtime','app.tenants','DELETE')
   and not has_table_privilege('app_runtime','app.users','DELETE')
   and not has_table_privilege('app_runtime','app.memberships','DELETE'),
   'delete_grants=' || (select count(*) from (values
      (has_table_privilege('app_runtime','app.tenants','DELETE')),
      (has_table_privilege('app_runtime','app.users','DELETE')),
      (has_table_privilege('app_runtime','app.memberships','DELETE'))) v(x) where x)),

  (19, 'runtime cannot select secret_hash; readonly cannot read api_credentials at all',
   not has_column_privilege('app_runtime','app.api_credentials','secret_hash','SELECT')
   and not has_table_privilege('app_readonly','app.api_credentials','SELECT'),
   'runtime_secret_read=' || has_column_privilege('app_runtime','app.api_credentials','secret_hash','SELECT')),

  (20, 'anon and authenticated cannot use schema app',
   not exists (select 1 from pg_roles where rolname = 'anon')
   or (not has_schema_privilege('anon','app','USAGE')
       and not has_table_privilege('anon','app.tenants','SELECT')
       and not has_table_privilege('authenticated','app.tenants','SELECT')),
   'anon_usage=' || coalesce((select has_schema_privilege('anon','app','USAGE')::text from pg_roles where rolname='anon'), 'n/a')),

  (21, 'audit_events immutability triggers are installed',
   (select count(*) from pg_trigger t join pg_class c on c.oid = t.tgrelid
    join pg_namespace n on n.oid = c.relnamespace
    where n.nspname = 'app' and c.relname = 'audit_events' and not t.tgisinternal) = 3,
   'triggers=' || (select count(*) from pg_trigger t join pg_class c on c.oid = t.tgrelid
    join pg_namespace n on n.oid = c.relnamespace
    where n.nspname = 'app' and c.relname = 'audit_events' and not t.tgisinternal)),

  (22, 'every tenant-owned table has at least one policy',
   (select count(distinct tablename) from pg_policies where schemaname = 'app' and tablename in ('tenants','users','roles','memberships','api_credentials','platform_admins','audit_events')) = 7,
   'tables_with_policies=' || (select count(distinct tablename) from pg_policies where schemaname = 'app' and tablename in ('tenants','users','roles','memberships','api_credentials','platform_admins','audit_events')));

select n, case when passed then 'PASS' else 'FAIL' end as result, check_name, detail
from f0_checks
order by n;

-- One-row summary so the whole result survives a truncated grid.
select
  count(*)                                                   as checks,
  count(*) filter (where passed)                             as passed,
  count(*) filter (where not passed)                         as failed,
  string_agg(n || '=' || case when passed then 'PASS' else 'FAIL' end, ', ' order by n) as all_checks
from f0_checks;

rollback;
