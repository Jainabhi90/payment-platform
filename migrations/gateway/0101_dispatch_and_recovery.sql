-- A-M2A (Abhi range 0100-0199): Immutable intent money, immutable route snapshots,
-- durable dispatch/inquiry job queue with lease expiry & bounded retries, and
-- unique evidence-claim storage for atomic payment/ledger/outbox commits.

set role app_owner;

-- 1. Enforce immutable amount_minor and currency on app.payment_intents
create trigger payment_intents_immutable_money before update on app.payment_intents
  for each row execute function app.reject_order_amount_mutation();

-- 2. Allow unique composite FK target on payment_attempts, then create immutable route snapshots
alter table app.payment_attempts
  add constraint payment_attempts_id_tenant_mode_unique unique (id, tenant_id, mode);

create table app.attempt_route_snapshots (
  attempt_id          uuid primary key,
  tenant_id           uuid not null,
  mode                app.environment_mode not null,
  policy_version      text not null,
  selected_provider   text not null,
  candidate_providers text not null,
  selection_reason    text not null,
  frozen_at           timestamptz not null default now(),
  constraint attempt_route_snapshots_attempt_fk
    foreign key (attempt_id, tenant_id, mode)
    references app.payment_attempts (id, tenant_id, mode) on delete restrict,
  constraint attempt_route_snapshots_policy_not_blank check (btrim(policy_version) <> ''),
  constraint attempt_route_snapshots_provider_not_blank check (btrim(selected_provider) <> '')
);

create trigger attempt_route_snapshots_no_update before update on app.attempt_route_snapshots
  for each row execute function app.reject_audit_mutation();
create trigger attempt_route_snapshots_no_delete before delete on app.attempt_route_snapshots
  for each row execute function app.reject_audit_mutation();

-- 3. Durable PostgreSQL-backed dispatch & inquiry job queue
create table app.payment_jobs (
  id               uuid primary key default gen_random_uuid(),
  tenant_id        uuid not null,
  mode             app.environment_mode not null,
  attempt_id       uuid not null,
  operation_id     uuid not null,
  job_kind         text not null check (job_kind in ('DISPATCH', 'INQUIRE')),
  status           text not null default 'QUEUED'
                     check (status in ('QUEUED', 'LEASED', 'COMPLETED', 'DEAD_LETTER')),
  attempt_count    integer not null default 0 check (attempt_count >= 0),
  max_attempts     integer not null default 5 check (max_attempts >= 1),
  next_run_at      timestamptz not null default now(),
  lease_owner      text,
  lease_expires_at timestamptz,
  last_error       text,
  created_at       timestamptz not null default now(),
  updated_at       timestamptz not null default now(),
  constraint payment_jobs_attempt_fk
    foreign key (attempt_id, tenant_id, mode)
    references app.payment_attempts (id, tenant_id, mode) on delete restrict
);

create index payment_jobs_claim_idx
  on app.payment_jobs (status, next_run_at, lease_expires_at);
create index payment_jobs_tenant_attempt_idx
  on app.payment_jobs (tenant_id, mode, attempt_id);

create trigger payment_jobs_set_updated_at before update on app.payment_jobs
  for each row execute function app.set_updated_at();

-- 4. Unique provider credit/evidence claims (VER-02)
create table app.evidence_claims (
  id                uuid primary key default gen_random_uuid(),
  tenant_id         uuid not null,
  mode              app.environment_mode not null,
  provider_key      text not null,
  provider_tx_id    text not null,
  attempt_id        uuid not null,
  intent_id         uuid not null,
  amount_minor      app.money_minor not null check (amount_minor > 0),
  currency          app.currency_code not null,
  raw_sha256        text not null check (char_length(raw_sha256) = 64),
  claimed_at        timestamptz not null default now(),
  constraint evidence_claims_attempt_fk
    foreign key (attempt_id, tenant_id, mode)
    references app.payment_attempts (id, tenant_id, mode) on delete restrict,
  constraint evidence_claims_intent_fk
    foreign key (intent_id, tenant_id, mode)
    references app.payment_intents (id, tenant_id, mode) on delete restrict,
  constraint evidence_claims_provider_tx_unique
    unique (provider_key, mode, provider_tx_id)
);

create trigger evidence_claims_no_update before update on app.evidence_claims
  for each row execute function app.reject_audit_mutation();
create trigger evidence_claims_no_delete before delete on app.evidence_claims
  for each row execute function app.reject_audit_mutation();

-- ---------------------------------------------------------------- grants & RLS
revoke all on app.attempt_route_snapshots, app.payment_jobs, app.evidence_claims from public;

grant select, insert on app.attempt_route_snapshots, app.evidence_claims to app_runtime;
grant select, insert, update on app.payment_jobs to app_runtime, app_worker;
grant select on app.attempt_route_snapshots, app.evidence_claims to app_worker, app_readonly;

alter table app.attempt_route_snapshots enable row level security;
alter table app.payment_jobs            enable row level security;
alter table app.evidence_claims         enable row level security;

create policy attempt_route_snapshots_scope on app.attempt_route_snapshots
  for all to app_runtime
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy attempt_route_snapshots_read on app.attempt_route_snapshots
  for select to app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_jobs_scope on app.payment_jobs
  for all to app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy evidence_claims_scope on app.evidence_claims
  for all to app_runtime
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy evidence_claims_read on app.evidence_claims
  for select to app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

do $$
declare
  r text;
  t text;
begin
  foreach r in array array['anon', 'authenticated', 'service_role'] loop
    if exists (select 1 from pg_roles where rolname = r) then
      foreach t in array array['attempt_route_snapshots', 'payment_jobs', 'evidence_claims'] loop
        execute format('revoke all on app.%I from %I', t, r);
      end loop;
    end if;
  end loop;
end
$$;

reset role;
