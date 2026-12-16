-- F0-DB-08: shared column types and trigger helpers.
-- Money is always an integer count of minor units; currency is always explicit.
-- No money column may be stored as float, numeric or text.
-- Run as the schema owner so objects are owned by app_owner.

set role app_owner;

-- Minor units (paise for INR). Range guard is a first-line overflow defence;
-- the domain still requires checked arithmetic in the application layer.
create domain app.money_minor as bigint
  constraint money_minor_range check (value > -1000000000000000 and value < 1000000000000000);

-- ISO-4217, upper case, three characters. INR only in V1, but the column is general.
create domain app.currency_code as char(3)
  constraint currency_code_format check (value ~ '^[A-Z]{3}$');

-- Environment mode. Mandatory on keys and on every financial record (PRD DB-01).
create domain app.environment_mode as text
  constraint environment_mode_values check (value in ('test', 'live'));

create or replace function app.set_updated_at() returns trigger
language plpgsql as $$
begin
  new.updated_at := now();
  return new;
end;
$$;

-- Transaction-scoped tenant context. The application sets these with
-- select set_config('app.tenant_id', $1, true) inside the same transaction that
-- runs the query, which is what keeps pooled connections from leaking context.
create or replace function app.current_tenant_id() returns uuid
language sql stable as $$
  select nullif(current_setting('app.tenant_id', true), '')::uuid
$$;

create or replace function app.current_user_id() returns uuid
language sql stable as $$
  select nullif(current_setting('app.user_id', true), '')::uuid
$$;

reset role;
