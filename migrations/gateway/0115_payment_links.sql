-- LNK-01 / LNK-02 (Partial Sandbox Slice): Fixed-amount payment links & transactional
-- last-slot reservations.
-- Strictly sandbox-only (mode = 'test'), immutable server-owned amount/currency/cap,
-- monotonic revocation, DB-enforced slot budget & reservation immutability under parent
-- row lock, clock_timestamp() expiry enforcement, and ENABLE/FORCE RLS.
-- Terminal reservation resolution (VERIFIED_PAID / RELEASED_FAILED) is deferred until
-- integration with authoritative payment/evidence verification.

set role app_owner;

-- ---------------------------------------------------------------- payment_links
create table app.payment_links (
  id                    uuid primary key default gen_random_uuid(),
  tenant_id             uuid not null,
  mode                  app.environment_mode not null check (mode = 'test'),
  reference_code        text not null check (btrim(reference_code) <> ''),
  amount_minor          app.money_minor not null check (amount_minor > 0),
  currency              app.currency_code not null,
  max_verified_payments integer not null check (max_verified_payments >= 1),
  status                text not null default 'ACTIVE' check (status in ('ACTIVE', 'REVOKED')),
  expires_at            timestamptz not null,
  revoked_at            timestamptz,
  created_at            timestamptz not null default now(),
  updated_at            timestamptz not null default now(),
  constraint payment_links_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint payment_links_id_tenant_mode_unique unique (id, tenant_id, mode),
  constraint payment_links_tenant_mode_ref_unique unique (tenant_id, mode, reference_code)
);

create index payment_links_tenant_mode_created_idx
  on app.payment_links (tenant_id, mode, created_at desc, id);

create or replace function app.guard_payment_link_update() returns trigger
language plpgsql as $$
begin
  if new.id <> old.id
     or new.tenant_id <> old.tenant_id
     or new.mode <> old.mode
     or new.amount_minor <> old.amount_minor
     or new.currency <> old.currency
     or new.max_verified_payments <> old.max_verified_payments
     or new.reference_code <> old.reference_code
     or new.expires_at <> old.expires_at then
    raise exception 'payment_link identity, amount_minor, currency, max_verified_payments, reference_code, and expires_at are immutable'
      using errcode = '42501';
  end if;
  if old.status = 'REVOKED' and new.status <> 'REVOKED' then
    raise exception 'payment_link revocation is monotonic and cannot be reversed'
      using errcode = '42501';
  end if;
  if old.revoked_at is not null and new.revoked_at is distinct from old.revoked_at then
    raise exception 'payment_link revoked_at is immutable once set'
      using errcode = '42501';
  end if;
  return new;
end;
$$;

create trigger payment_links_guard_update before update on app.payment_links
  for each row execute function app.guard_payment_link_update();
create trigger payment_links_set_updated_at before update on app.payment_links
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- payment_link_reservations
create table app.payment_link_reservations (
  id              uuid primary key default gen_random_uuid(),
  tenant_id       uuid not null,
  mode            app.environment_mode not null check (mode = 'test'),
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

create or replace function app.guard_payment_link_reservation_insert() returns trigger
language plpgsql as $$
declare
  v_link app.payment_links%rowtype;
  v_used integer;
begin
  -- Derived slot counts + parent FOR UPDATE require READ COMMITTED so each transaction
  -- sees the latest committed child reservations after acquiring the parent row lock.
  if current_setting('transaction_isolation') <> 'read committed' then
    raise exception 'payment_link_reservation inserts require READ COMMITTED isolation (got %)',
      current_setting('transaction_isolation')
      using errcode = '42501';
  end if;

  if new.status <> 'RESERVED' then
    raise exception 'new payment_link_reservation must start in RESERVED status'
      using errcode = '42501';
  end if;

  select * into v_link
  from app.payment_links
  where id = new.link_id
    and tenant_id = new.tenant_id
    and mode = new.mode
  for update;

  if not found then
    raise exception 'payment_link not found in tenant/mode scope'
      using errcode = '23503';
  end if;

  if v_link.status = 'REVOKED' then
    raise exception 'payment_link is revoked'
      using errcode = '23514';
  end if;

  if clock_timestamp() >= v_link.expires_at then
    raise exception 'payment_link is expired'
      using errcode = '23514';
  end if;

  if new.amount_minor <> v_link.amount_minor or new.currency <> v_link.currency then
    raise exception 'payment_link_reservation amount_minor and currency must match server-owned link'
      using errcode = '23514';
  end if;

  select count(*)::integer into v_used
  from app.payment_link_reservations
  where link_id = new.link_id
    and tenant_id = new.tenant_id
    and mode = new.mode
    and status in ('RESERVED', 'UNKNOWN_HELD', 'VERIFIED_PAID');

  if v_used >= v_link.max_verified_payments then
    raise exception 'payment_link slot budget exhausted'
      using errcode = '23514';
  end if;

  return new;
end;
$$;

create or replace function app.guard_payment_link_reservation_update() returns trigger
language plpgsql as $$
begin
  if new.id <> old.id
     or new.tenant_id <> old.tenant_id
     or new.mode <> old.mode
     or new.link_id <> old.link_id
     or new.idempotency_key <> old.idempotency_key
     or new.request_hash <> old.request_hash
     or new.amount_minor <> old.amount_minor
     or new.currency <> old.currency then
    raise exception 'payment_link_reservation identity and money fields are immutable'
      using errcode = '42501';
  end if;

  if new.status = old.status then
    return new;
  end if;

  -- Partial LNK-01/02 slice allows RESERVED -> UNKNOWN_HELD only; VERIFIED_PAID and
  -- RELEASED_FAILED remain gated on authoritative payment/evidence integration.
  if old.status = 'RESERVED' and new.status = 'UNKNOWN_HELD' then
    return new;
  end if;

  raise exception 'payment_link_reservation transition % -> % is not permitted without authoritative evidence integration',
    old.status, new.status
    using errcode = '42501';
end;
$$;

create trigger payment_link_res_guard_insert before insert on app.payment_link_reservations
  for each row execute function app.guard_payment_link_reservation_insert();
create trigger payment_link_res_guard_update before update on app.payment_link_reservations
  for each row execute function app.guard_payment_link_reservation_update();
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
