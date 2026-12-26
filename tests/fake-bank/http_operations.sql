-- Run as authorized disposable fixture/migration owner (fakebank_admin in CI, or postgres
-- locally) on a fresh disposable local database after applying migrations/fake-bank/*.sql.
-- Rolls back all changes at the end of the script without expanding runtime grants.
BEGIN;
INSERT INTO public.bank_virtual_accounts VALUES
    ('00000000-0000-0000-0000-000000000001', 100),
    ('00000000-0000-0000-0000-000000000002', 0);

SET LOCAL ROLE fakebank_app;
DO $$
DECLARE
    debit uuid := '00000000-0000-0000-0000-000000000001';
    credit uuid := '00000000-0000-0000-0000-000000000002';
    operation uuid := '10000000-0000-0000-0000-000000000001';
    tenant uuid := '20000000-0000-0000-0000-000000000001';
    other_tenant uuid := '20000000-0000-0000-0000-000000000002';
    attempt uuid := '30000000-0000-0000-0000-000000000001';
    ord uuid := '40000000-0000-0000-0000-000000000001';
    original uuid;
BEGIN
    -- The client never sees the first result.
    PERFORM public.bank_initiate_http_transfer(tenant, 'fake-one', credit, operation, debit, attempt, ord, 'order', 40);
    SELECT op.transfer_id INTO STRICT original
    FROM public.bank_http_operations op JOIN public.bank_transfers movement ON op.transfer_id = movement.operation_id
    WHERE op.tenant_id = tenant AND op.provider = 'fake-one'
      AND op.account_id = credit AND op.debit_account_id = debit
      AND op.operation_id = operation AND movement.amount_minor = 40;
    PERFORM public.bank_initiate_http_transfer(tenant, 'fake-one', credit, operation, debit, attempt, ord, 'order', 40);
    IF (SELECT transfer_id FROM public.bank_http_operations WHERE tenant_id = tenant) IS DISTINCT FROM original
       OR (SELECT count(*) FROM public.bank_transfers) <> 1 THEN
        RAISE EXCEPTION 'Retry changed the bank credit or posted a second movement';
    END IF;
    BEGIN
        PERFORM public.bank_initiate_http_transfer(tenant, 'fake-one', credit, operation, debit, attempt, ord, 'changed', 40);
        RAISE EXCEPTION 'Conflicting order reference was accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;

    PERFORM public.bank_initiate_http_transfer(other_tenant, 'fake-one', credit, operation, debit, attempt, ord, 'same operation in another scope', 5);
    IF (SELECT transfer_id FROM public.bank_http_operations WHERE tenant_id = other_tenant) IS NOT DISTINCT FROM original THEN
        RAISE EXCEPTION 'Another scope reused the bank credit';
    END IF;
    BEGIN
        PERFORM public.bank_initiate_http_transfer(tenant, 'fake-one', credit, gen_random_uuid(), debit, attempt, ord, 'reject', 56);
        RAISE EXCEPTION 'Underfunded movement committed';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    IF (SELECT count(*) FROM public.bank_http_operations) <> 2 OR
       (SELECT count(*) FROM public.bank_transfers) <> 2 THEN
        RAISE EXCEPTION 'Rejected transfer left partial data';
    END IF;
END;
$$;
RESET ROLE;
SET CONSTRAINTS ALL IMMEDIATE;
DO $$
BEGIN
    IF (SELECT array_agg(balance_minor ORDER BY account_id) FROM public.bank_virtual_accounts)
        IS DISTINCT FROM ARRAY[55, 45]::bigint[] THEN
        RAISE EXCEPTION 'Unexpected final balances';
    END IF;
END;
$$;
ROLLBACK;
