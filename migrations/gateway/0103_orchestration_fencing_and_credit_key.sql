-- A-M4A (Abhi range 0100-0199): Codex orchestration alignment, durable send markers,
-- provider-account credit uniqueness, operation relationships, and review/expiry fields.

set role app_owner;

-- 1. Order expiry window & intent late-fulfilment / review tracking
alter table app.orders
  add column expires_at timestamptz not null default (now() + interval '15 minutes');

alter table app.payment_intents
  add column fulfill_late boolean not null default false,
  add column review_reason text;

-- 2. Composite (id, tenant_id, mode, operation_id) target on payment_attempts
alter table app.payment_attempts
  add constraint payment_attempts_id_tenant_mode_op_unique
    unique (id, tenant_id, mode, operation_id);

-- 3. Durable send markers, inquiry progress, orchestration job kinds, and operation FK on payment_jobs
alter table app.payment_jobs
  drop constraint if exists payment_jobs_job_kind_check;

alter table app.payment_jobs
  add constraint payment_jobs_job_kind_check
    check (job_kind in ('INITIATE', 'RETRY_INITIATION', 'INQUIRY', 'REVIEW_INQUIRY', 'DISPATCH', 'INQUIRE')),
  add column send_started boolean not null default false,
  add column inquiry_completed integer not null default 0 check (inquiry_completed >= 0),
  add column last_inquiry_at timestamptz,
  add column last_inquiry_issue text,
  add constraint payment_jobs_attempt_operation_fk
    foreign key (attempt_id, tenant_id, mode, operation_id)
    references app.payment_attempts (id, tenant_id, mode, operation_id) on delete restrict;

-- 4. Provider-account-mode-credit uniqueness & stable economic event binding on evidence_claims
alter table app.evidence_claims
  drop constraint if exists evidence_claims_provider_tx_unique;

alter table app.evidence_claims
  add column economic_event_id uuid,
  add column template_version integer check (template_version >= 1),
  add column disposition text,
  add constraint evidence_claims_credit_key_unique
    unique (provider_key, provider_account_ref, mode, provider_tx_id),
  add constraint evidence_claims_economic_event_unique
    unique (tenant_id, mode, economic_event_id, template_version);

reset role;
