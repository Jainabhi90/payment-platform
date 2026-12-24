-- C-002D3 (reserved 0200-0299 ledger band): Enforce non-empty/balanced journal invariant
-- on app.ledger_journals INSERT so a 0-line journal can never be committed.

set role app_owner;

create or replace function app.check_ledger_journal_has_lines() returns trigger
language plpgsql as $$
declare
  v_cnt bigint;
  v_debits numeric;
  v_credits numeric;
begin
  select count(*),
         coalesce(sum(case when direction = 'DEBIT' then amount_minor else 0 end), 0),
         coalesce(sum(case when direction = 'CREDIT' then amount_minor else 0 end), 0)
    into v_cnt, v_debits, v_credits
    from app.ledger_lines
   where journal_id = new.id;

  if v_cnt < 2 or v_debits <> v_credits then
    raise exception 'ledger journal % must have >= 2 balanced lines on commit (count=%, debits=%, credits=%)',
      new.id, v_cnt, v_debits, v_credits
      using errcode = '23514';
  end if;
  return null;
end;
$$;

create constraint trigger ledger_journals_must_have_balanced_lines
  after insert on app.ledger_journals
  deferrable initially deferred
  for each row execute function app.check_ledger_journal_has_lines();

reset role;
