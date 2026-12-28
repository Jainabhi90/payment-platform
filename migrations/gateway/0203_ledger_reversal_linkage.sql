-- D04 LED-05 (reserved 0200-0299 ledger band): Additive Test-mode-only reversal linkage
-- and one-full-reversal-per-original-journal invariant on app.ledger_journals.
-- No privilege changes, no caller-supplied original lines, no same-tx uncommitted original,
-- no caller-spoofed created_txid in Test mode, no reversal-of-reversal, and deferred exact
-- multiset inverse verification on both journal and line inserts.

set role app_owner;

alter table app.ledger_journals
  add column reversal_of_journal_id uuid null,
  add column reversal_maker_id uuid null,
  add column reversal_checker_id uuid null,
  add column reversal_evidence_ref text null;

alter table app.ledger_journals
  add constraint ledger_journals_reversal_test_only_check
    check (reversal_of_journal_id is null or mode = 'test'),
  add constraint ledger_journals_reversal_no_self_check
    check (reversal_of_journal_id is null or reversal_of_journal_id <> id),
  add constraint ledger_journals_reversal_provenance_check
    check (
      (
        reversal_of_journal_id is null
        and reversal_maker_id is null
        and reversal_checker_id is null
        and reversal_evidence_ref is null
      )
      or (
        reversal_of_journal_id is not null
        and event_kind = 'adjustment_posted'
        and reversal_maker_id is not null
        and reversal_checker_id is not null
        and reversal_maker_id <> '00000000-0000-0000-0000-000000000000'::uuid
        and reversal_checker_id <> '00000000-0000-0000-0000-000000000000'::uuid
        and reversal_maker_id <> reversal_checker_id
        and reversal_evidence_ref is not null
        and octet_length(reversal_evidence_ref) <= 256
        and btrim(reversal_evidence_ref) <> ''
      )
    ),
  add constraint ledger_journals_reversal_original_fk
    foreign key (reversal_of_journal_id, book_id, tenant_id, mode, currency)
    references app.ledger_journals (id, book_id, tenant_id, mode, currency)
    on delete restrict;

create unique index ledger_journals_one_reversal_per_original_idx
  on app.ledger_journals (tenant_id, mode, reversal_of_journal_id)
  where reversal_of_journal_id is not null;

create or replace function app.enforce_test_journal_current_txid() returns trigger
language plpgsql as $$
begin
  if new.created_txid <> pg_current_xact_id() then
    raise exception 'caller-supplied created_txid % does not match current transaction %',
      new.created_txid, pg_current_xact_id()
      using errcode = '23514';
  end if;
  return new;
end;
$$;

create trigger ledger_journals_enforce_test_current_txid
  before insert on app.ledger_journals
  for each row
  when (new.mode = 'test')
  execute function app.enforce_test_journal_current_txid();

create or replace function app.reject_reversal_of_reversal() returns trigger
language plpgsql as $$
declare
  v_orig_rev uuid;
  v_orig_txid xid8;
begin
  select j.reversal_of_journal_id, j.created_txid
    into v_orig_rev, v_orig_txid
    from app.ledger_journals j
   where j.id = new.reversal_of_journal_id
     and j.tenant_id = new.tenant_id
     and j.mode = new.mode;

  if not found then
    raise exception 'original journal % not found in tenant/mode scope', new.reversal_of_journal_id
      using errcode = '23503';
  end if;

  if v_orig_txid = pg_current_xact_id() then
    raise exception 'cannot reverse uncommitted original journal % in its creation transaction',
      new.reversal_of_journal_id
      using errcode = '23514';
  end if;

  if v_orig_rev is not null then
    raise exception 'cannot reverse a reversal journal %', new.reversal_of_journal_id
      using errcode = '23514';
  end if;

  return new;
end;
$$;

create trigger ledger_journals_no_reversal_of_reversal
  before insert on app.ledger_journals
  for each row
  when (new.reversal_of_journal_id is not null)
  execute function app.reject_reversal_of_reversal();

create or replace function app.assert_journal_exact_reversal_inverse(
  p_journal_id uuid,
  p_orig_id uuid,
  p_tenant_id uuid,
  p_mode app.environment_mode,
  p_book_id uuid,
  p_currency app.currency_code
) returns void
language plpgsql as $$
declare
  v_mismatch boolean;
begin
  select exists (
    (
      select l.account_id,
             case l.direction when 'DEBIT' then 'CREDIT' else 'DEBIT' end as direction,
             l.amount_minor
        from app.ledger_lines l
       where l.journal_id = p_orig_id
         and l.tenant_id = p_tenant_id
         and l.mode = p_mode
         and l.book_id = p_book_id
         and l.currency = p_currency
      except all
      select r.account_id, r.direction, r.amount_minor
        from app.ledger_lines r
       where r.journal_id = p_journal_id
         and r.tenant_id = p_tenant_id
         and r.mode = p_mode
         and r.book_id = p_book_id
         and r.currency = p_currency
    )
    union all
    (
      select r.account_id, r.direction, r.amount_minor
        from app.ledger_lines r
       where r.journal_id = p_journal_id
         and r.tenant_id = p_tenant_id
         and r.mode = p_mode
         and r.book_id = p_book_id
         and r.currency = p_currency
      except all
      select l.account_id,
             case l.direction when 'DEBIT' then 'CREDIT' else 'DEBIT' end as direction,
             l.amount_minor
        from app.ledger_lines l
       where l.journal_id = p_orig_id
         and l.tenant_id = p_tenant_id
         and l.mode = p_mode
         and l.book_id = p_book_id
         and l.currency = p_currency
    )
  ) into v_mismatch;

  if v_mismatch then
    raise exception 'reversal journal % lines do not match exact inverse of original %',
      p_journal_id, p_orig_id
      using errcode = '23514';
  end if;
end;
$$;

create or replace function app.check_reversal_exact_inverse() returns trigger
language plpgsql as $$
begin
  perform app.assert_journal_exact_reversal_inverse(
    new.id,
    new.reversal_of_journal_id,
    new.tenant_id,
    new.mode,
    new.book_id,
    new.currency
  );
  return null;
end;
$$;

create constraint trigger ledger_journals_reversal_exact_inverse
  after insert on app.ledger_journals
  deferrable initially deferred
  for each row
  when (new.reversal_of_journal_id is not null)
  execute function app.check_reversal_exact_inverse();

create or replace function app.check_reversal_line_exact_inverse() returns trigger
language plpgsql as $$
declare
  v_orig_id uuid;
begin
  select j.reversal_of_journal_id
    into v_orig_id
    from app.ledger_journals j
   where j.id = new.journal_id
     and j.tenant_id = new.tenant_id
     and j.mode = new.mode
     and j.book_id = new.book_id
     and j.currency = new.currency;

  if v_orig_id is null then
    return null;
  end if;

  perform app.assert_journal_exact_reversal_inverse(
    new.journal_id,
    v_orig_id,
    new.tenant_id,
    new.mode,
    new.book_id,
    new.currency
  );
  return null;
end;
$$;

create constraint trigger ledger_lines_reversal_exact_inverse
  after insert on app.ledger_lines
  deferrable initially deferred
  for each row
  execute function app.check_reversal_line_exact_inverse();

reset role;
