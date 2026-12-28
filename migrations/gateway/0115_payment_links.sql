-- LNK-01 / LNK-02: Fixed-amount payment links & transactional last-slot reservations.
-- Enforces UUID tenancy, composite (tenant_id, mode) scope, immutable server-owned
-- amount/currency, max verified-payment budget (with UNKNOWN_HELD holding its slot),
-- idempotent reservation keys, least-privilege grants, and ENABLE/FORCE RLS.

set role app_owner;

-- ---------------------------------------------------------------- payment_links
create table app.payment_links (
  id                    uuid primary key default gen_random_uuid(),
  tenant_id             uuid not null,
  mode                  app.environment_mode not null,
  reference_code        text not null check (btrim(reference_code) <> ''),
  amount_minor          app.money_minor not null check (amount_minor > 0),
  currency              app.currency_code not null,
  max_verified_payments integer not null check (max_verified_payments >= 1),
  verified_paid_count   integer not null default 0 check (verified_paid_count >= 0),
  active_reserved_count integer not null default 0 check (active_reserved_count >= 0),
  status                text not null default 'ACTIVE' check (status in ('ACTIVE', 'REVOKED')),
  expires_at            timestamptz not null,
  revoked_at            timestamptz,
  created_at            timestamptz not null default now(),
  updated_at            timestamptz not null default now(),
  constraint payment_links_slot_budget_check
    check (verified_paid_count + active_reserved_count <= max_verified_payments),
  constraint payment_links_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint payment_links_id_tenant_mode_unique unique (id, tenant_id, mode),
  constraint payment_links_tenant_mode_ref_unique unique (tenant_id, mode, reference_code)
);

create index payment_links_tenant_mode_created_idx
  on app.payment_links (tenant_id, mode, created_at desc, id);

create or replace function app.reject_payment_link_immutable_fields() returns trigger
language plpgsql as $$
begin
  if new.amount_minor <> old.amount_minor
     or new.currency <> old.currency
     or new.max_verified_payments <> old.max_verified_payments
     or new.reference_code <> old.reference_code then
    raise exception 'payment_link amount_minor, currency, max_verified_payments, and reference_code are immutable'
      using errcode = '42501';
  end if;
  return new;
end;
$$;

create trigger payment_links_immutable_fields before update on app.payment_links
  for each row execute function app.reject_payment_link_immutable_fields();
create trigger payment_links_set_updated_at before update on app.payment_links
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- payment_link_reservations
create table app.payment_link_reservations (
  id              uuid primary key default gen_random_uuid(),
  tenant_id       uuid not null,
  mode            app.environment_mode not null,
  link_id         uuid not null,
  idempotency_key text not null check (btrim(idempotency_key) <> ''),
  request_hash    text not null check (btrim(request_hash) <> ''),
  amount_minor    app.money_minor not null check (amount_minor > 0),
  currency        app.currency_code not null,
  status          text not null default 'RESERVED'
                  check (status in ('RESERVED', 'UNKNOWN_HELD', 'VERIFIED_PAID', 'RELEASED_FAILED')),
  created_at      timestamptz not null default now(),
  updated_at      timestamptz not null default now(),
  constraint payment_link_res_link_fk
    foreign key (link_id, tenant_id, mode) references app.payment_links (id, tenant_id, mode) on delete restrict,
  constraint payment_link_res_idem_unique unique (tenant_id, mode, link_id, idempotency_key)
);

create index payment_link_res_link_status_idx
  on app.payment_link_reservations (tenant_id, mode, link_id, status);

create trigger payment_link_res_set_updated_at before update on app.payment_link_reservations
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- grants
revoke all on app.payment_links, app.payment_link_reservations from public;

grant select, insert, update on app.payment_links, app.payment_link_reservations to app_runtime, app_worker;
grant select on app.payment_links, app.payment_link_reservations to app_readonly;

-- ---------------------------------------------------------------- RLS (ENABLE + FORCE)
alter table app.payment_links enable row level security;
alter table app.payment_links force row level security;

create policy payment_links_select_scope on app.payment_links
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_links_insert_scope on app.payment_links
  for insert to app_runtime, app_worker
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_links_update_scope on app.payment_links
  for update to app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

alter table app.payment_link_reservations enable row level security;
alter table app.payment_link_reservations force row level security;

create policy payment_link_res_select_scope on app.payment_link_reservations
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_link_res_insert_scope on app.payment_link_reservations
  for insert to app_runtime, app_worker
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_link_res_update_scope on app.payment_link_reservations
  for update to app_runtime, app_worker
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

do $$
declare
  r text;
begin
  foreach r in array array['anon', 'authenticated', 'service_role'] loop
    if exists (select 1 from pg_roles where rolname = r) then
      execute format('revoke all on app.payment_links, app.payment_link_reservations from %I', r);
    end if;
  end loop;
end
$$;

reset role;
