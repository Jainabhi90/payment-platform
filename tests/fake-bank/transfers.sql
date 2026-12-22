-- Run as the migration owner in a disposable fake-bank database.
BEGIN;
INSERT INTO public.bank_virtual_accounts VALUES
    ('00000000-0000-0000-0000-000000000001', 100),
    ('00000000-0000-0000-0000-000000000002', 0);

SET LOCAL ROLE fakebank_app;
DO $$
DECLARE
    a uuid := '00000000-0000-0000-0000-000000000001';
    b uuid := '00000000-0000-0000-0000-000000000002';
    op uuid := '10000000-0000-0000-0000-000000000001';
    rejected uuid := '10000000-0000-0000-0000-000000000002';
BEGIN
    -- Ignore the first result, as a caller would after losing the response.
    PERFORM public.bank_transfer(op, a, b, 40);
    IF NOT EXISTS (SELECT 1 FROM public.bank_transfers WHERE operation_id = op AND amount_minor = 40) THEN
        RAISE EXCEPTION 'Missing transfer in result lookup';
    END IF;
    IF public.bank_transfer(op, a, b, 40) IS DISTINCT FROM op THEN
        RAISE EXCEPTION 'Retry did not return the original operation ID';
    END IF;
    BEGIN
        PERFORM public.bank_transfer(op, a, b, 41);
        RAISE EXCEPTION 'Conflicting retry was accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        PERFORM public.bank_transfer(rejected, a, b, 61);
        RAISE EXCEPTION 'Transfer exceeding balance was accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    IF EXISTS (SELECT 1 FROM public.bank_transfers WHERE operation_id = rejected) THEN
        RAISE EXCEPTION 'Failed transfer left an operation record';
    END IF;
    BEGIN
        UPDATE public.bank_virtual_accounts SET balance_minor = 999;
        RAISE EXCEPTION 'Runtime role can directly change balances';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
END;
$$;
RESET ROLE;
DO $$
BEGIN
    IF (SELECT array_agg(balance_minor ORDER BY account_id) FROM public.bank_virtual_accounts)
        IS DISTINCT FROM ARRAY[60, 40]::bigint[] THEN
        RAISE EXCEPTION 'Unexpected final balances';
    END IF;
END;
$$;
ROLLBACK;
