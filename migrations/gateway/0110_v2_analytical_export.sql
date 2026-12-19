-- A-V2-M1A (Abhi range 0100-0199): Committed PostgreSQL analytical export foundation.
-- Uses least-privilege app_readonly role (zero writes to OLTP payment/ledger/evidence/outbox tables),
-- completeness watermarks (updated_at, id), and durable event claims (never naive max(id)).

set role app_owner;

-- 1. Completeness watermark checkpoints
create table app.export_checkpoints (
  tenant_id        uuid not null,
  mode             app.environment_mode not null,
  dataset          text not null check (dataset in (
                     'fact_payment_intent',
                     'fact_payment_attempt',
                     'fact_money_event',
                     'fact_refund'
                   )),
  watermark_at     timestamptz not null default '1970-01-01T00:00:00Z',
  watermark_id     uuid not null default '00000000-0000-0000-0000-000000000000',
  last_manifest_id uuid,
  updated_at       timestamptz not null default now(),
  primary key (tenant_id, mode, dataset),
  constraint export_checkpoints_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict
);

create trigger export_checkpoints_set_updated_at before update on app.export_checkpoints
  for each row execute function app.set_updated_at();

-- 2. Staged / validated / published export batches
create table app.export_batches (
  id                 uuid primary key default gen_random_uuid(),
  tenant_id          uuid not null,
  mode               app.environment_mode not null,
  dataset            text not null check (dataset in (
                       'fact_payment_intent',
                       'fact_payment_attempt',
                       'fact_money_event',
                       'fact_refund'
                     )),
  window_start_at    timestamptz not null,
  window_start_id    uuid not null,
  window_end_at      timestamptz not null,
  window_end_id      uuid not null,
  status             text not null default 'STAGED'
                       check (status in ('STAGED', 'VALIDATED', 'PUBLISHED', 'FAILED')),
  row_count          bigint not null default 0 check (row_count >= 0),
  currency_sums_json text not null default '{}',
  checksum_sha256    text not null default '',
  manifest_id        uuid,
  created_at         timestamptz not null default now(),
  updated_at         timestamptz not null default now(),
  constraint export_batches_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint export_batches_id_tenant_mode_unique unique (id, tenant_id, mode)
);

create trigger export_batches_set_updated_at before update on app.export_batches
  for each row execute function app.set_updated_at();

-- 3. Durable event claims for export deduplication
create table app.export_event_claims (
  id           uuid primary key default gen_random_uuid(),
  tenant_id    uuid not null,
  mode         app.environment_mode not null,
  dataset      text not null,
  fact_id      uuid not null,
  fact_version bigint not null default 1 check (fact_version >= 1),
  batch_id     uuid not null,
  claimed_at   timestamptz not null default now(),
  constraint export_event_claims_batch_fk
    foreign key (batch_id, tenant_id, mode)
    references app.export_batches (id, tenant_id, mode) on delete restrict,
  constraint export_event_claims_unique
    unique (tenant_id, mode, dataset, fact_id, fact_version)
);

-- 4. Immutable published export manifests
create table app.export_manifests (
  id                 uuid primary key default gen_random_uuid(),
  tenant_id          uuid not null,
  mode               app.environment_mode not null,
  dataset            text not null,
  batch_id           uuid not null,
  schema_version     text not null default '1',
  as_of              timestamptz not null,
  completeness       text not null default 'COMPLETE'
                       check (completeness in ('COMPLETE', 'PARTIAL', 'GATED')),
  row_count          bigint not null check (row_count >= 0),
  currency_sums_json text not null,
  sha256             text not null check (char_length(sha256) = 64),
  published_at       timestamptz not null default now(),
  constraint export_manifests_batch_fk
    foreign key (batch_id, tenant_id, mode)
    references app.export_batches (id, tenant_id, mode) on delete restrict,
  constraint export_manifests_batch_unique unique (tenant_id, mode, batch_id)
);

create trigger export_manifests_no_update before update on app.export_manifests
  for each row execute function app.reject_audit_mutation();
create trigger export_manifests_no_delete before delete on app.export_manifests
  for each row execute function app.reject_audit_mutation();

-- ---------------------------------------------------------------- grants & RLS
revoke all on
  app.export_checkpoints,
  app.export_batches,
  app.export_event_claims,
  app.export_manifests
from public;

grant select, insert, update on
  app.export_checkpoints,
  app.export_batches
to app_readonly, app_runtime, app_worker;

grant select, insert on
  app.export_event_claims,
  app.export_manifests
to app_readonly, app_runtime, app_worker;

alter table app.export_checkpoints  enable row level security;
alter table app.export_batches      enable row level security;
alter table app.export_event_claims enable row level security;
alter table app.export_manifests    enable row level security;

create policy export_checkpoints_scope on app.export_checkpoints
  for all to app_readonly, app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy export_batches_scope on app.export_batches
  for all to app_readonly, app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy export_event_claims_scope on app.export_event_claims
  for all to app_readonly, app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy export_manifests_scope on app.export_manifests
  for all to app_readonly, app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

reset role;
