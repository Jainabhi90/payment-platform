-- A-V1-M2A continuation (Abhi range 0100-0199): Align refunds, payment_intents,
-- and refund_jobs with Codex's domain::payment::refund orchestration commands.

set role app_owner;

-- 1. Refund hold flag on payment_intents (persists CaptureRefunds.held)
alter table app.payment_intents
  add column refunds_held boolean not null default false;

-- 2. Per-refund reservation & review tracking on app.refunds
alter table app.refunds
  add column reserved_minor app.money_minor not null default 0 check (reserved_minor >= 0),
  add column review_reason text;

update app.refunds
  set reserved_minor = amount_minor
  where status in ('REQUESTED', 'SUBMITTING', 'PENDING', 'UNKNOWN');

-- 3. Refund job kinds & inquiry progress tracking on app.refund_jobs
alter table app.refund_jobs
  drop constraint if exists refund_jobs_job_kind_check;

alter table app.refund_jobs
  add constraint refund_jobs_job_kind_check
    check (job_kind in ('SUBMIT', 'INQUIRE', 'INQUIRY', 'REVIEW_INQUIRY')),
  add column inquiry_completed integer not null default 0 check (inquiry_completed >= 0),
  add column last_inquiry_at timestamptz,
  add column last_inquiry_issue text;

reset role;
