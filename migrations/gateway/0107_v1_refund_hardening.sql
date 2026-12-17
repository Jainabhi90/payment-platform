-- A-V1-M2A (Abhi range 0100-0199): Composite attempt-intent FK on refunds,
-- immutable provider refs, sandbox-only provider config constraint, and distinct economic_event_id.

set role app_owner;

-- 1. Composite (id, tenant_id, mode, intent_id) target on payment_attempts
alter table app.payment_attempts
  add constraint payment_attempts_id_tenant_mode_intent_unique
    unique (id, tenant_id, mode, intent_id);

-- 2. Enforce that refunds can only reference an attempt belonging to the same (intent_id, tenant_id, mode)
alter table app.refunds
  add constraint refunds_attempt_intent_fk
    foreign key (attempt_id, tenant_id, mode, intent_id)
    references app.payment_attempts (id, tenant_id, mode, intent_id) on delete restrict;

-- 3. Strengthen refund immutability trigger: provider_payment_ref and once-set provider_refund_ref are immutable
create or replace function app.reject_refund_identity_mutation() returns trigger
language plpgsql as $$
begin
  if new.amount_minor <> old.amount_minor
     or new.currency <> old.currency
     or new.intent_id <> old.intent_id
     or new.attempt_id <> old.attempt_id
     or new.operation_id <> old.operation_id
     or new.provider_key <> old.provider_key
     or new.provider_account_ref <> old.provider_account_ref
     or new.provider_payment_ref <> old.provider_payment_ref
     or (old.provider_refund_ref is not null and new.provider_refund_ref is distinct from old.provider_refund_ref) then
    raise exception 'refund identity, money, and provider reference fields are immutable'
      using errcode = '42501';
  end if;
  return new;
end;
$$;

-- 4. Restrict sandbox_providers to test mode and non-empty supported_rails
alter table app.sandbox_providers
  add constraint sandbox_providers_test_mode_only check (mode = 'test'),
  add constraint sandbox_providers_rails_non_empty check (coalesce(array_length(supported_rails, 1), 0) >= 1);

-- 5. Enforce economic_event_id <> operation_id on refund_evidence_claims
alter table app.refund_evidence_claims
  add constraint refund_evidence_claims_distinct_event_id
    check (economic_event_id <> operation_id);

reset role;
