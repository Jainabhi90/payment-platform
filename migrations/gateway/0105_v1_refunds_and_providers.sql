-- A-V1-M1A (Abhi range 0100-0199): V1 refunds, atomic refundable balance reservations,
-- multi-sandbox-provider configuration, refund job queue, and refund evidence claims.

set role app_owner;

-- 1. Multi-sandbox-provider configuration per (tenant_id, mode)
create table app.sandbox_providers (
  id                   uuid primary key default gen_random_uuid(),
  tenant_id            uuid not null,
  mode                 app.environment_mode not null,
  provider_key         text not null check (btrim(provider_key) <> ''),
  account_ref          text not null check (btrim(account_ref) <> ''),
  enabled              boolean not null default true,
  priority             integer not null default 100 check (priority >= 0),
  supported_rails      text[] not null default array['upi_intent', 'upi_qr'],
  health               text not null default 'HEALTHY'
                         check (health in ('HEALTHY', 'DEGRADED', 'UNAVAILABLE')),
  health_observed_at   timestamptz not null default now(),
  fee_minor            app.money_minor not null default 0 check (fee_minor >= 0),
  fee_schedule_version text not null default 'v1',
  supports_refunds     boolean not null default true,
  created_at           timestamptz not null default now(),
  updated_at           timestamptz not null default now(),
  constraint sandbox_providers_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint sandbox_providers_unique
    unique (tenant_id, mode, provider_key, account_ref)
);

create trigger sandbox_providers_set_updated_at before update on app.sandbox_providers
  for each row execute function app.set_updated_at();

alter table app.attempt_route_snapshots
  add column selected_account_ref text not null default 'acct_01',
  add column fee_minor app.money_minor not null default 0 check (fee_minor >= 0);

-- 2. Atomic refundable balance reservation & settled refund tracking on payment_intents
alter table app.payment_intents
  add column refunded_minor app.money_minor not null default 0 check (refunded_minor >= 0),
  add column reserved_refund_minor app.money_minor not null default 0 check (reserved_refund_minor >= 0),
  add constraint payment_intents_refund_within_amount
    check (refunded_minor + reserved_refund_minor <= amount_minor),
  add constraint payment_intents_refund_requires_paid
    check (status = 'PAID' or (refunded_minor = 0 and reserved_refund_minor = 0));

-- 3. Refunds table with composite tenancy & immutable operation identity
create table app.refunds (
  id                   uuid primary key default gen_random_uuid(),
  tenant_id            uuid not null,
  mode                 app.environment_mode not null,
  intent_id            uuid not null,
  attempt_id           uuid not null,
  operation_id         uuid not null,
  provider_key         text not null check (btrim(provider_key) <> ''),
  provider_account_ref text not null default 'acct_01',
  provider_payment_ref text not null default '',
  provider_refund_ref  text,
  amount_minor         app.money_minor not null check (amount_minor > 0),
  currency             app.currency_code not null,
  reason               text not null default '',
  status               text not null default 'REQUESTED'
                         check (status in ('REQUESTED', 'SUBMITTING', 'PENDING', 'UNKNOWN', 'SUCCEEDED', 'FAILED', 'REJECTED')),
  version              bigint not null default 1 check (version >= 1),
  created_at           timestamptz not null default now(),
  updated_at           timestamptz not null default now(),
  constraint refunds_intent_fk
    foreign key (intent_id, tenant_id, mode)
    references app.payment_intents (id, tenant_id, mode) on delete restrict,
  constraint refunds_attempt_fk
    foreign key (attempt_id, tenant_id, mode)
    references app.payment_attempts (id, tenant_id, mode) on delete restrict,
  constraint refunds_id_tenant_mode_unique unique (id, tenant_id, mode),
  constraint refunds_operation_unique unique (tenant_id, mode, operation_id),
  constraint refunds_id_tenant_mode_op_unique unique (id, tenant_id, mode, operation_id)
);

create index refunds_tenant_mode_intent_idx
  on app.refunds (tenant_id, mode, intent_id, created_at desc);

create or replace function app.reject_refund_identity_mutation() returns trigger
language plpgsql as $$
begin
  if new.amount_minor <> old.amount_minor
     or new.currency <> old.currency
     or new.intent_id <> old.intent_id
     or new.attempt_id <> old.attempt_id
     or new.operation_id <> old.operation_id
     or new.provider_key <> old.provider_key
     or new.provider_account_ref <> old.provider_account_ref then
    raise exception 'refund identity and money fields are immutable'
      using errcode = '42501';
  end if;
  return new;
end;
$$;

create trigger refunds_immutable_identity before update on app.refunds
  for each row execute function app.reject_refund_identity_mutation();
create trigger refunds_set_updated_at before update on app.refunds
  for each row execute function app.set_updated_at();

-- 4. Durable refund dispatch & inquiry queue
create table app.refund_jobs (
  id               uuid primary key default gen_random_uuid(),
  tenant_id        uuid not null,
  mode             app.environment_mode not null,
  refund_id        uuid not null,
  operation_id     uuid not null,
  job_kind         text not null check (job_kind in ('SUBMIT', 'INQUIRE')),
  status           text not null default 'QUEUED'
                     check (status in ('QUEUED', 'LEASED', 'COMPLETED', 'DEAD_LETTER')),
  attempt_count    integer not null default 0 check (attempt_count >= 0),
  max_attempts     integer not null default 5 check (max_attempts >= 1),
  next_run_at      timestamptz not null default now(),
  lease_owner      text,
  lease_expires_at timestamptz,
  lease_token      bigint not null default 0 check (lease_token >= 0),
  send_started     boolean not null default false,
  last_error       text,
  created_at       timestamptz not null default now(),
  updated_at       timestamptz not null default now(),
  constraint refund_jobs_refund_op_fk
    foreign key (refund_id, tenant_id, mode, operation_id)
    references app.refunds (id, tenant_id, mode, operation_id) on delete restrict
);

create unique index refund_jobs_unique_active_idx
  on app.refund_jobs (refund_id, job_kind)
  where status in ('QUEUED', 'LEASED');

create index refund_jobs_claim_idx
  on app.refund_jobs (status, next_run_at, lease_expires_at);

create trigger refund_jobs_set_updated_at before update on app.refund_jobs
  for each row execute function app.set_updated_at();

-- 5. Immutable refund evidence claims
create table app.refund_evidence_claims (
  id                   uuid primary key default gen_random_uuid(),
  tenant_id            uuid not null,
  mode                 app.environment_mode not null,
  provider_key         text not null,
  provider_account_ref text not null default 'acct_01',
  provider_refund_id   text not null,
  refund_id            uuid not null,
  intent_id            uuid not null,
  operation_id         uuid not null,
  amount_minor         app.money_minor not null check (amount_minor > 0),
  currency             app.currency_code not null,
  raw_sha256           text not null check (char_length(raw_sha256) = 64),
  economic_event_id    uuid not null,
  template_version     integer not null default 1 check (template_version >= 1),
  claimed_at           timestamptz not null default now(),
  constraint refund_evidence_claims_refund_op_fk
    foreign key (refund_id, tenant_id, mode, operation_id)
    references app.refunds (id, tenant_id, mode, operation_id) on delete restrict,
  constraint refund_evidence_claims_intent_fk
    foreign key (intent_id, tenant_id, mode)
    references app.payment_intents (id, tenant_id, mode) on delete restrict,
  constraint refund_evidence_claims_unique
    unique (provider_key, provider_account_ref, mode, provider_refund_id),
  constraint refund_evidence_claims_event_unique
    unique (tenant_id, mode, economic_event_id, template_version)
);

create trigger refund_evidence_claims_no_update before update on app.refund_evidence_claims
  for each row execute function app.reject_audit_mutation();
create trigger refund_evidence_claims_no_delete before delete on app.refund_evidence_claims
  for each row execute function app.reject_audit_mutation();

-- ---------------------------------------------------------------- grants & RLS
revoke all on app.sandbox_providers, app.refunds, app.refund_jobs, app.refund_evidence_claims from public;

grant select, insert, update on app.sandbox_providers, app.refunds, app.refund_jobs to app_runtime, app_worker;
grant select, insert on app.refund_evidence_claims to app_runtime, app_worker;
grant select on app.sandbox_providers, app.refunds, app.refund_jobs, app.refund_evidence_claims to app_readonly;

alter table app.sandbox_providers      enable row level security;
alter table app.refunds                enable row level security;
alter table app.refund_jobs            enable row level security;
alter table app.refund_evidence_claims enable row level security;

create policy sandbox_providers_scope on app.sandbox_providers
  for all to app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy sandbox_providers_read on app.sandbox_providers
  for select to app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy refunds_scope on app.refunds
  for all to app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy refunds_read on app.refunds
  for select to app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy refund_jobs_scope on app.refund_jobs
  for all to app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy refund_jobs_read on app.refund_jobs
  for select to app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy refund_evidence_claims_scope on app.refund_evidence_claims
  for all to app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy refund_evidence_claims_read on app.refund_evidence_claims
  for select to app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

reset role;
