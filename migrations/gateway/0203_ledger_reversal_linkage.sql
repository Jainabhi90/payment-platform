-- D04 LED-05 (reserved 0200-0299 ledger band): Additive Test-mode-only reversal linkage
-- and one-full-reversal-per-original-journal invariant on app.ledger_journals.
-- No privilege changes, no caller-supplied original lines, no same-tx uncommitted original,
-- no reversal-of-reversal, and deferred exact multiset inverse verification.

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
        and octet_length(btrim(reversal_evidence_ref)) between 1 and 256
      )
    ),
  add constraint ledger_journals_reversal_original_fk
    foreign key (reversal_of_journal_id, book_id, tenant_id, mode, currency)
    references app.ledger_journals (id, book_id, tenant_id, mode, currency)
    on delete restrict;

create unique index ledger_journals_one_reversal_per_original_idx
  on app.ledger_journals (tenant_id, mode, reversal_of_journal_id)
  where reversal_of_journal_id is not null;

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

create or replace function app.check_reversal_exact_inverse() returns trigger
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
       where l.journal_id = new.reversal_of_journal_id
         and l.tenant_id = new.tenant_id
         and l.mode = new.mode
         and l.book_id = new.book_id
         and l.currency = new.currency
      except all
      select r.account_id, r.direction, r.amount_minor
        from app.ledger_lines r
       where r.journal_id = new.id
         and r.tenant_id = new.tenant_id
         and r.mode = new.mode
         and r.book_id = new.book_id
         and r.currency = new.currency
    )
    union all
    (
      select r.account_id, r.direction, r.amount_minor
        from app.ledger_lines r
       where r.journal_id = new.id
         and r.tenant_id = new.tenant_id
         and r.mode = new.mode
         and r.book_id = new.book_id
         and r.currency = new.currency
      except all
      select l.account_id,
             case l.direction when 'DEBIT' then 'CREDIT' else 'DEBIT' end as direction,
             l.amount_minor
        from app.ledger_lines l
       where l.journal_id = new.reversal_of_journal_id
         and l.tenant_id = new.tenant_id
         and l.mode = new.mode
         and l.book_id = new.book_id
         and l.currency = new.currency
    )
  ) into v_mismatch;

  if v_mismatch then
    raise exception 'reversal journal % lines do not match exact inverse of original %',
      new.id, new.reversal_of_journal_id
      using errcode = '23514';
  end if;

  return null;
end;
$$;

create constraint trigger ledger_journals_reversal_exact_inverse
  after insert on app.ledger_journals
  deferrable initially deferred
  for each row
  when (new.reversal_of_journal_id is not null)
  execute function app.check_reversal_exact_inverse();

reset role;
