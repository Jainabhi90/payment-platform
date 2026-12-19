-- A-V2-M2A (Abhi range 0100-0199): Export completeness, durable validated file receipts,
-- checkpoint monotonicity, active claim protection, and dedicated export role support.

set role app_owner;

-- 1. Harden export_batches with lease ownership, lease expiry, batch sequence, and CLAIMED state.
alter table app.export_batches
  add column if not exists lease_owner text,
  add column if not exists lease_expires_at timestamptz,
  add column if not exists batch_seq bigint not null default 0 check (batch_seq >= 0);

alter table app.export_batches
  drop constraint if exists export_batches_status_check;

alter table app.export_batches
  add constraint export_batches_status_check
  check (status in ('CLAIMED', 'STAGED', 'VALIDATED', 'PUBLISHED', 'FAILED'));

-- 2. Harden export_checkpoints with monotonic sequence tracking.
alter table app.export_checkpoints
  add column if not exists last_published_seq bigint not null default 0 check (last_published_seq >= 0),
  add column if not exists published_batch_count bigint not null default 0 check (published_batch_count >= 0);

create or replace function app.enforce_export_checkpoint_monotonic()
returns trigger
language plpgsql
as $$
begin
  if new.last_published_seq < old.last_published_seq then
    raise exception 'export checkpoint sequence cannot move backwards (% < %)',
      new.last_published_seq, old.last_published_seq
      using errcode = '22000';
  end if;
  if (new.watermark_at, new.watermark_id) < (old.watermark_at, old.watermark_id) then
    raise exception 'export checkpoint watermark cannot move backwards'
      using errcode = '22000';
  end if;
  return new;
end;
$$;

create trigger export_checkpoints_monotonic_update
  before update on app.export_checkpoints
  for each row execute function app.enforce_export_checkpoint_monotonic();

-- 3. Durable validated file receipts required before manifest publication.
create table app.export_file_receipts (
  id                    uuid primary key default gen_random_uuid(),
  tenant_id             uuid not null,
  mode                  app.environment_mode not null,
  batch_id              uuid not null,
  dataset               text not null check (dataset in (
                          'fact_payment_intent',
                          'fact_payment_attempt',
                          'fact_money_event',
                          'fact_refund'
                        )),
  file_uri              text not null check (char_length(file_uri) > 0),
  file_sha256           text not null check (char_length(file_sha256) = 64),
  file_size_bytes       bigint not null check (file_size_bytes >= 0),
  row_count             bigint not null check (row_count >= 0),
  currency_sums_json    text not null,
  canonical_rows_sha256 text not null check (char_length(canonical_rows_sha256) = 64),
  validated_at          timestamptz not null default now(),
  constraint export_file_receipts_batch_fk
    foreign key (batch_id, tenant_id, mode)
    references app.export_batches (id, tenant_id, mode) on delete restrict,
  constraint export_file_receipts_batch_unique unique (tenant_id, mode, batch_id)
);

create trigger export_file_receipts_no_update before update on app.export_file_receipts
  for each row execute function app.reject_audit_mutation();
create trigger export_file_receipts_no_delete before delete on app.export_file_receipts
  for each row execute function app.reject_audit_mutation();

revoke all on app.export_file_receipts from public;
grant select, insert on app.export_file_receipts to app_readonly, app_runtime, app_worker;

alter table app.export_file_receipts enable row level security;

create policy export_file_receipts_scope on app.export_file_receipts
  for all to app_readonly, app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

-- 4. Protect validated/published event claims from deletion while allowing crash recovery of CLAIMED/STAGED/FAILED batches.
create or replace function app.reject_active_claim_delete()
returns trigger
language plpgsql
as $$
begin
  if exists (
    select 1 from app.export_batches b
    where b.id = old.batch_id
      and b.tenant_id = old.tenant_id
      and b.mode = old.mode
      and b.status in ('VALIDATED', 'PUBLISHED')
  ) then
    raise exception 'cannot delete export event claim for validated or published batch %', old.batch_id
      using errcode = '42501';
  end if;
  return old;
end;
$$;

create trigger export_event_claims_protect_active
  before delete on app.export_event_claims
  for each row execute function app.reject_active_claim_delete();

grant delete on app.export_event_claims to app_readonly, app_runtime, app_worker;

-- Index for fast unexported-event discovery by (tenant_id, mode, dataset, fact_id, fact_version).
create index if not exists export_event_claims_lookup_idx
  on app.export_event_claims (tenant_id, mode, dataset, fact_id, fact_version);

reset role;

-- 5. Grant app_readonly to dedicated gateway_exporter login role if present.
do $$
begin
  if exists (select 1 from pg_roles where rolname = 'gateway_exporter') then
    grant app_readonly to gateway_exporter;
  end if;
end
$$;
