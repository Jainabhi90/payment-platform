-- A-M1A (Abhi range 0100-0199): Payment persistence, idempotency, and transition history.
-- Enforces UUID tenancy, composite (tenant_id, mode) scope, RLS, immutable amounts,
-- unique merchant references, and concurrency guards.

set role app_owner;

-- ---------------------------------------------------------------- orders
create table app.orders (
  id                 uuid primary key default gen_random_uuid(),
  tenant_id          uuid not null,
  mode               app.environment_mode not null,
  merchant_reference text not null,
  amount_minor       app.money_minor not null check (amount_minor > 0),
  currency           app.currency_code not null,
  status             text not null default 'OPEN',
  version            bigint not null default 1 check (version >= 1),
  created_at         timestamptz not null default now(),
  updated_at         timestamptz not null default now(),
  constraint orders_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint orders_id_tenant_mode_unique unique (id, tenant_id, mode),
  constraint orders_tenant_mode_ref_unique unique (tenant_id, mode, merchant_reference),
  constraint orders_merchant_reference_not_blank check (btrim(merchant_reference) <> ''),
  constraint orders_status_check check (status in ('OPEN', 'EXPIRED', 'CLOSED'))
);

create index orders_tenant_mode_created_idx on app.orders (tenant_id, mode, created_at desc, id);

create or replace function app.reject_order_amount_mutation() returns trigger
language plpgsql as $$
begin
  if new.amount_minor <> old.amount_minor or new.currency <> old.currency then
    raise exception 'order amount_minor and currency are immutable'
      using errcode = '42501';
  end if;
  return new;
end;
$$;

create trigger orders_immutable_money before update on app.orders
  for each row execute function app.reject_order_amount_mutation();
create trigger orders_set_updated_at before update on app.orders
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- payment_intents
create table app.payment_intents (
  id           uuid primary key default gen_random_uuid(),
  tenant_id    uuid not null,
  mode         app.environment_mode not null,
  order_id     uuid not null,
  amount_minor app.money_minor not null check (amount_minor > 0),
  currency     app.currency_code not null,
  status       text not null default 'UNPAID',
  version      bigint not null default 1 check (version >= 1),
  created_at   timestamptz not null default now(),
  updated_at   timestamptz not null default now(),
  constraint payment_intents_order_fk
    foreign key (order_id, tenant_id, mode) references app.orders (id, tenant_id, mode) on delete restrict,
  constraint payment_intents_id_tenant_mode_unique unique (id, tenant_id, mode),
  constraint payment_intents_one_per_order unique (tenant_id, mode, order_id),
  constraint payment_intents_status_check
    check (status in ('UNPAID', 'PROCESSING', 'ACTION_REQUIRED', 'FAILED', 'PAID'))
);

create index payment_intents_tenant_mode_created_idx
  on app.payment_intents (tenant_id, mode, created_at desc, id);

create trigger payment_intents_set_updated_at before update on app.payment_intents
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- payment_attempts
create table app.payment_attempts (
  id           uuid primary key default gen_random_uuid(),
  tenant_id    uuid not null,
  mode         app.environment_mode not null,
  intent_id    uuid not null,
  operation_id uuid not null,
  rail         text not null,
  provider_key text not null,
  status       text not null default 'CREATED',
  version      bigint not null default 1 check (version >= 1),
  created_at   timestamptz not null default now(),
  updated_at   timestamptz not null default now(),
  constraint payment_attempts_intent_fk
    foreign key (intent_id, tenant_id, mode) references app.payment_intents (id, tenant_id, mode) on delete restrict,
  constraint payment_attempts_operation_unique unique (tenant_id, mode, operation_id),
  constraint payment_attempts_rail_check check (rail in ('upi_intent', 'upi_qr')),
  constraint payment_attempts_provider_not_blank check (btrim(provider_key) <> ''),
  constraint payment_attempts_status_check
    check (status in ('CREATED', 'DISPATCHED', 'PENDING', 'UNKNOWN', 'FAILED', 'SUCCEEDED'))
);

-- At most one active, unresolved, or succeeded attempt per intent at any time.
create unique index payment_attempts_one_active_per_intent_idx
  on app.payment_attempts (intent_id)
  where status in ('CREATED', 'DISPATCHED', 'PENDING', 'UNKNOWN', 'SUCCEEDED');

create index payment_attempts_tenant_mode_created_idx
  on app.payment_attempts (tenant_id, mode, created_at desc, id);

create trigger payment_attempts_set_updated_at before update on app.payment_attempts
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- idempotency_keys
create table app.idempotency_keys (
  id              uuid primary key default gen_random_uuid(),
  tenant_id       uuid not null,
  mode            app.environment_mode not null,
  operation_route text not null,
  idempotency_key text not null,
  request_hash    text not null,
  resource_id     uuid,
  operation_id    uuid,
  response_status integer,
  response_body   text,
  status          text not null default 'IN_PROGRESS',
  created_at      timestamptz not null default now(),
  updated_at      timestamptz not null default now(),
  constraint idempotency_keys_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint idempotency_keys_scope_unique
    unique (tenant_id, mode, operation_route, idempotency_key),
  constraint idempotency_keys_status_check check (status in ('IN_PROGRESS', 'COMPLETED'))
);

create trigger idempotency_keys_set_updated_at before update on app.idempotency_keys
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- payment_transitions
create table app.payment_transitions (
  id               uuid primary key default gen_random_uuid(),
  tenant_id        uuid not null,
  mode             app.environment_mode not null,
  entity_type      text not null,
  entity_id        uuid not null,
  from_state       text,
  to_state         text not null,
  expected_version bigint not null,
  actor_type       text not null,
  actor_id         uuid,
  reason           text not null,
  occurred_at      timestamptz not null default now(),
  constraint payment_transitions_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint payment_transitions_entity_check check (entity_type in ('order', 'intent', 'attempt'))
);

create index payment_transitions_entity_idx
  on app.payment_transitions (tenant_id, mode, entity_type, entity_id, occurred_at asc);

create trigger payment_transitions_no_update before update on app.payment_transitions
  for each row execute function app.reject_audit_mutation();
create trigger payment_transitions_no_delete before delete on app.payment_transitions
  for each row execute function app.reject_audit_mutation();
create trigger payment_transitions_no_truncate before truncate on app.payment_transitions
  for each statement execute function app.reject_audit_mutation();

-- ---------------------------------------------------------------- grants & RLS
revoke all on app.orders, app.payment_intents, app.payment_attempts,
              app.idempotency_keys, app.payment_transitions
  from public;

grant select, insert, update on app.orders, app.payment_intents, app.payment_attempts, app.idempotency_keys
  to app_runtime;
grant select, insert on app.payment_transitions to app_runtime;
grant select on app.orders, app.payment_intents, app.payment_attempts, app.payment_transitions
  to app_worker, app_readonly;

alter table app.orders              enable row level security;
alter table app.payment_intents     enable row level security;
alter table app.payment_attempts    enable row level security;
alter table app.idempotency_keys    enable row level security;
alter table app.payment_transitions enable row level security;

create policy orders_scope on app.orders
  for all to app_runtime
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_intents_scope on app.payment_intents
  for all to app_runtime
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_attempts_scope on app.payment_attempts
  for all to app_runtime
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy idempotency_keys_scope on app.idempotency_keys
  for all to app_runtime
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode())
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_transitions_select_scope on app.payment_transitions
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_transitions_insert_scope on app.payment_transitions
  for insert to app_runtime
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

do $$
declare
  r text;
  t text;
begin
  foreach r in array array['anon', 'authenticated', 'service_role'] loop
    if exists (select 1 from pg_roles where rolname = r) then
      foreach t in array array['orders', 'payment_intents', 'payment_attempts',
                               'idempotency_keys', 'payment_transitions'] loop
        execute format('revoke all on app.%I from %I', t, r);
      end loop;
    end if;
  end loop;
end
$$;

reset role;
