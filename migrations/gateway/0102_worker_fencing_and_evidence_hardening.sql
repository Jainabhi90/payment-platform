-- A-M3A (Abhi range 0100-0199): Worker lease fencing tokens, unique active jobs,
-- immutable operation_id / completed idempotency records, and evidence claim hardening.

set role app_owner;

-- 1. Lease fencing tokens & unique active job per (attempt_id, job_kind)
alter table app.payment_jobs
  add column lease_token bigint not null default 0 check (lease_token >= 0);

create unique index payment_jobs_unique_active_idx
  on app.payment_jobs (attempt_id, job_kind)
  where status in ('QUEUED', 'LEASED');

-- 2. Immutable operation_id, intent_id, rail, and provider_key on app.payment_attempts
create or replace function app.reject_attempt_identity_mutation() returns trigger
language plpgsql as $$
begin
  if new.operation_id <> old.operation_id
     or new.intent_id <> old.intent_id
     or new.rail <> old.rail
     or new.provider_key <> old.provider_key then
    raise exception 'payment_attempts identity and route fields are immutable'
      using errcode = '42501';
  end if;
  return new;
end;
$$;

create trigger payment_attempts_immutable_identity before update on app.payment_attempts
  for each row execute function app.reject_attempt_identity_mutation();

-- 3. Restrict updates on completed idempotency_keys (append/complete-once semantics)
create or replace function app.reject_completed_idempotency_mutation() returns trigger
language plpgsql as $$
begin
  if old.status = 'COMPLETED' then
    raise exception 'completed idempotency_keys rows are immutable'
      using errcode = '42501';
  end if;
  return new;
end;
$$;

create trigger idempotency_keys_immutable_completed before update on app.idempotency_keys
  for each row execute function app.reject_completed_idempotency_mutation();

-- 4. Strengthen evidence_claims with provider_key/account_ref/operation_id checks
alter table app.evidence_claims
  add column operation_id uuid,
  add column provider_account_ref text not null default '';

alter table app.evidence_claims
  add constraint evidence_claims_attempt_operation_fk
    foreign key (tenant_id, mode, operation_id)
    references app.payment_attempts (tenant_id, mode, operation_id) on delete restrict;

create index evidence_claims_intent_idx
  on app.evidence_claims (tenant_id, mode, intent_id);

reset role;
