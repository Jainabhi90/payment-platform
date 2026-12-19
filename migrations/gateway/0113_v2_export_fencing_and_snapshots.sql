-- A-V2-M3A: Concurrent batch sequence allocation and lease-generation fencing.

set role app_owner;

create sequence if not exists app.export_batch_seq as bigint start with 1 increment by 1 no cycle;
grant usage, select on sequence app.export_batch_seq to app_readonly, app_runtime, app_worker;

alter table app.export_batches
  add column if not exists lease_generation bigint not null default 1 check (lease_generation >= 1);

create unique index if not exists export_batches_dataset_seq_uidx
  on app.export_batches (tenant_id, mode, dataset, batch_seq)
  where batch_seq > 0;

reset role;
