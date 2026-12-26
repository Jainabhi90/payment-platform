-- C-002D2 (reserved 0200-0299 band): Canonical transactional outbox persistence and lease state.
-- Policy-neutral schema: no webhook signing/SSRF delivery or chart-of-accounts policy.
-- Enforces composite (tenant_id, mode) scope, idempotent (tenant_id, mode, event_type, aggregate_id,
-- aggregate_version) uniqueness, SKIP LOCKED claim index, least-privilege grants, and ENABLE/FORCE RLS.

set role app_owner;

create table app.outbox_events (
  id                uuid primary key default gen_random_uuid(),
  tenant_id         uuid not null,
  mode              app.environment_mode not null,
  event_type        text not null check (btrim(event_type) <> ''),
  aggregate_id      text not null check (btrim(aggregate_id) <> ''),
  aggregate_version bigint not null check (aggregate_version >= 1),
  payload_json      text not null check (btrim(payload_json) <> ''),
  status            text not null default 'PENDING'
                    check (status in ('PENDING', 'LEASED', 'DISPATCHED', 'DEAD_LETTER')),
  lease_token       bigint not null default 0 check (lease_token >= 0),
  leased_by         text,
  lease_expires_at  timestamptz,
  attempt_count     integer not null default 0 check (attempt_count >= 0),
  next_attempt_at   timestamptz not null default now(),
  dispatched_at     timestamptz,
  last_error        text,
  created_at        timestamptz not null default now(),
  constraint outbox_events_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint outbox_events_idempotent_unique
    unique (tenant_id, mode, event_type, aggregate_id, aggregate_version)
);

create index outbox_events_claim_idx
  on app.outbox_events (next_attempt_at, created_at, id)
  where status in ('PENDING', 'LEASED');

create index outbox_events_tenant_mode_created_idx
  on app.outbox_events (tenant_id, mode, created_at desc, id);

-- ---------------------------------------------------------------- grants
revoke all on app.outbox_events from public;

grant select, insert, update on app.outbox_events to app_runtime, app_worker;
grant select on app.outbox_events to app_readonly;

-- ---------------------------------------------------------------- RLS (ENABLE + FORCE)
alter table app.outbox_events enable row level security;
alter table app.outbox_events force row level security;

create policy outbox_events_select_scope on app.outbox_events
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy outbox_events_insert_scope on app.outbox_events
  for insert to app_runtime, app_worker
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy outbox_events_update_scope on app.outbox_events
  for update to app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

do $$
declare
  r text;
begin
  foreach r in array array['anon', 'authenticated', 'service_role'] loop
    if exists (select 1 from pg_roles where rolname = r) then
      execute format('revoke all on app.outbox_events from %I', r);
    end if;
  end loop;
end
$$;

reset role;
