-- C-002D1 (reserved 0200-0299 ledger band): Canonical generic double-entry ledger core.
-- Policy-neutral schema: no posting templates, account seeding, or outbox/worker tables.
-- Enforces composite (tenant_id, mode, book_id, currency) integrity, positive minor units,
-- deferred double-entry balance, immutable committed journals (including post-commit line
-- insertion prevention), least-privilege grants, and ENABLE/FORCE ROW LEVEL SECURITY.

set role app_owner;

-- ---------------------------------------------------------------- ledger_books
create table app.ledger_books (
  id         uuid primary key default gen_random_uuid(),
  tenant_id  uuid not null,
  mode       app.environment_mode not null,
  currency   app.currency_code not null,
  code       text not null check (btrim(code) <> ''),
  created_at timestamptz not null default now(),
  constraint ledger_books_tenant_mode_fk
    foreign key (tenant_id, mode) references app.tenants (id, mode) on delete restrict,
  constraint ledger_books_id_scope_unique unique (id, tenant_id, mode, currency),
  constraint ledger_books_tenant_code_unique unique (tenant_id, mode, currency, code)
);

create index ledger_books_tenant_mode_idx
  on app.ledger_books (tenant_id, mode, currency, id);

-- ---------------------------------------------------------------- ledger_accounts
create table app.ledger_accounts (
  id           uuid primary key default gen_random_uuid(),
  tenant_id    uuid not null,
  mode         app.environment_mode not null,
  book_id      uuid not null,
  currency     app.currency_code not null,
  code         text not null check (btrim(code) <> ''),
  account_kind text not null check (btrim(account_kind) <> ''),
  created_at   timestamptz not null default now(),
  constraint ledger_accounts_book_fk
    foreign key (book_id, tenant_id, mode, currency)
    references app.ledger_books (id, tenant_id, mode, currency) on delete restrict,
  constraint ledger_accounts_id_scope_unique
    unique (id, book_id, tenant_id, mode, currency),
  constraint ledger_accounts_book_code_unique
    unique (tenant_id, mode, book_id, code)
);

create index ledger_accounts_book_idx
  on app.ledger_accounts (tenant_id, mode, book_id, id);

-- ---------------------------------------------------------------- ledger_journals
create table app.ledger_journals (
  id                    uuid primary key default gen_random_uuid(),
  tenant_id             uuid not null,
  mode                  app.environment_mode not null,
  book_id               uuid not null,
  currency              app.currency_code not null,
  event_id              uuid not null,
  event_kind            text not null,
  template_version      integer not null check (template_version >= 1),
  canonical_fingerprint text not null check (btrim(canonical_fingerprint) <> ''),
  created_txid          xid8 not null default pg_current_xact_id(),
  created_at            timestamptz not null default now(),
  constraint ledger_journals_book_fk
    foreign key (book_id, tenant_id, mode, currency)
    references app.ledger_books (id, tenant_id, mode, currency) on delete restrict,
  constraint ledger_journals_id_scope_unique
    unique (id, book_id, tenant_id, mode, currency),
  constraint ledger_journals_event_idempotent_unique
    unique (tenant_id, mode, event_id, event_kind, template_version),
  constraint ledger_journals_event_kind_check
    check (event_kind in (
      'payment_captured',
      'payment_excess_credit',
      'refund_succeeded',
      'settlement_paid_out',
      'adjustment_posted'
    ))
);

create index ledger_journals_tenant_mode_created_idx
  on app.ledger_journals (tenant_id, mode, created_at desc, id);

-- ---------------------------------------------------------------- ledger_lines
create table app.ledger_lines (
  id           uuid primary key default gen_random_uuid(),
  journal_id   uuid not null,
  tenant_id    uuid not null,
  mode         app.environment_mode not null,
  book_id      uuid not null,
  currency     app.currency_code not null,
  account_id   uuid not null,
  direction    text not null check (direction in ('DEBIT', 'CREDIT')),
  amount_minor app.money_minor not null check (amount_minor > 0),
  created_at   timestamptz not null default now(),
  constraint ledger_lines_journal_fk
    foreign key (journal_id, book_id, tenant_id, mode, currency)
    references app.ledger_journals (id, book_id, tenant_id, mode, currency) on delete restrict,
  constraint ledger_lines_account_fk
    foreign key (account_id, book_id, tenant_id, mode, currency)
    references app.ledger_accounts (id, book_id, tenant_id, mode, currency) on delete restrict
);

create index ledger_lines_journal_idx on app.ledger_lines (journal_id);
create index ledger_lines_account_idx on app.ledger_lines (tenant_id, mode, account_id, id);

-- ---------------------------------------------------------------- immutability & balance triggers
create or replace function app.reject_ledger_mutation() returns trigger
language plpgsql as $$
begin
  raise exception 'committed ledger journals and lines are immutable'
    using errcode = '42501';
end;
$$;

create or replace function app.reject_post_commit_ledger_line() returns trigger
language plpgsql as $$
declare
  v_created_txid xid8;
begin
  select j.created_txid
    into v_created_txid
    from app.ledger_journals j
   where j.id = new.journal_id;

  if v_created_txid is null or v_created_txid <> pg_current_xact_id() then
    raise exception 'cannot insert ledger lines into a committed journal %', new.journal_id
      using errcode = '42501';
  end if;
  return new;
end;
$$;

create or replace function app.check_ledger_journal_balance() returns trigger
language plpgsql as $$
declare
  v_jid uuid;
  v_cnt bigint;
  v_debits numeric;
  v_credits numeric;
begin
  v_jid := coalesce(new.journal_id, old.journal_id);
  select count(*),
         coalesce(sum(case when direction = 'DEBIT' then amount_minor else 0 end), 0),
         coalesce(sum(case when direction = 'CREDIT' then amount_minor else 0 end), 0)
    into v_cnt, v_debits, v_credits
    from app.ledger_lines
   where journal_id = v_jid;

  if v_cnt < 2 or v_debits <> v_credits then
    raise exception 'unbalanced ledger journal % (count=%, debits=%, credits=%)',
      v_jid, v_cnt, v_debits, v_credits
      using errcode = '23514';
  end if;
  return null;
end;
$$;

create trigger ledger_journals_no_update before update on app.ledger_journals
  for each row execute function app.reject_ledger_mutation();
create trigger ledger_journals_no_delete before delete on app.ledger_journals
  for each row execute function app.reject_ledger_mutation();

create trigger ledger_lines_no_update before update on app.ledger_lines
  for each row execute function app.reject_ledger_mutation();
create trigger ledger_lines_no_delete before delete on app.ledger_lines
  for each row execute function app.reject_ledger_mutation();
create trigger ledger_lines_no_post_commit_insert before insert on app.ledger_lines
  for each row execute function app.reject_post_commit_ledger_line();

create constraint trigger ledger_lines_must_balance
  after insert or update or delete on app.ledger_lines
  deferrable initially deferred
  for each row execute function app.check_ledger_journal_balance();

-- ---------------------------------------------------------------- grants
revoke all on app.ledger_books, app.ledger_accounts, app.ledger_journals, app.ledger_lines
  from public;

grant select, insert on app.ledger_books, app.ledger_accounts, app.ledger_journals, app.ledger_lines
  to app_runtime;

grant select on app.ledger_books, app.ledger_accounts, app.ledger_journals, app.ledger_lines
  to app_worker, app_readonly;

-- ---------------------------------------------------------------- RLS (ENABLE + FORCE)
alter table app.ledger_books    enable row level security;
alter table app.ledger_books    force row level security;
alter table app.ledger_accounts enable row level security;
alter table app.ledger_accounts force row level security;
alter table app.ledger_journals enable row level security;
alter table app.ledger_journals force row level security;
alter table app.ledger_lines    enable row level security;
alter table app.ledger_lines    force row level security;

create policy ledger_books_select_scope on app.ledger_books
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy ledger_books_insert_scope on app.ledger_books
  for insert to app_runtime
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy ledger_accounts_select_scope on app.ledger_accounts
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy ledger_accounts_insert_scope on app.ledger_accounts
  for insert to app_runtime
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy ledger_journals_select_scope on app.ledger_journals
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy ledger_journals_insert_scope on app.ledger_journals
  for insert to app_runtime
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy ledger_lines_select_scope on app.ledger_lines
  for select to app_runtime, app_worker, app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy ledger_lines_insert_scope on app.ledger_lines
  for insert to app_runtime
  with check (tenant_id = app.current_tenant_id() and mode = app.current_mode());

do $$
declare
  r text;
  t text;
begin
  foreach r in array array['anon', 'authenticated', 'service_role'] loop
    if exists (select 1 from pg_roles where rolname = r) then
      foreach t in array array['ledger_books', 'ledger_accounts', 'ledger_journals', 'ledger_lines'] loop
        execute format('revoke all on app.%I from %I', t, r);
      end loop;
    end if;
  end loop;
end
$$;

reset role;
