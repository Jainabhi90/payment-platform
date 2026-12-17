-- A-V1-M4 (Abhi range 0100-0199): UUID send_marker on refund_jobs,
-- finality_held and immutable economic_event_id/template_version on app.refunds.

set role app_owner;

alter table app.refund_jobs
  add column send_marker uuid;

alter table app.refunds
  add column finality_held boolean not null default false,
  add column economic_event_id uuid,
  add column template_version integer not null default 1 check (template_version >= 1);

update app.refunds
  set economic_event_id = id
  where economic_event_id is null;

reset role;
