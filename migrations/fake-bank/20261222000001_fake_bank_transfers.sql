-- Sandbox only. The bank owns these virtual balances independently of the gateway.
CREATE TABLE public.bank_virtual_accounts (
    account_id uuid PRIMARY KEY,
    balance_minor bigint NOT NULL CHECK (balance_minor >= 0)
);

CREATE TABLE public.bank_transfers (
    operation_id uuid PRIMARY KEY,
    debit_account_id uuid NOT NULL REFERENCES public.bank_virtual_accounts,
    credit_account_id uuid NOT NULL REFERENCES public.bank_virtual_accounts,
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    CHECK (debit_account_id <> credit_account_id)
);

REVOKE ALL ON public.bank_virtual_accounts, public.bank_transfers FROM PUBLIC;

-- Returning an existing ID means the identical transfer already committed.
CREATE FUNCTION public.bank_transfer(p_id uuid, p_debit uuid, p_credit uuid, p_amount bigint)
RETURNS uuid
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    v_inserted uuid;
BEGIN
    INSERT INTO public.bank_transfers (operation_id, debit_account_id, credit_account_id, amount_minor)
    VALUES (p_id, p_debit, p_credit, p_amount)
    ON CONFLICT (operation_id) DO NOTHING
    RETURNING operation_id INTO v_inserted;

    IF v_inserted IS NULL THEN
        IF NOT EXISTS (
            SELECT 1 FROM public.bank_transfers
            WHERE operation_id = p_id
                AND (debit_account_id, credit_account_id, amount_minor)
                    IS NOT DISTINCT FROM (p_debit, p_credit, p_amount)
        ) THEN
            RAISE EXCEPTION 'Transfer ID already used with different details' USING ERRCODE = '23505';
        END IF;
        RETURN p_id;
    END IF;

    -- Lock both balances in a stable order without conflicting with FK key-share locks.
    PERFORM account_id FROM public.bank_virtual_accounts
    WHERE account_id IN (p_debit, p_credit)
    ORDER BY account_id FOR NO KEY UPDATE;

    UPDATE public.bank_virtual_accounts
    SET balance_minor = balance_minor - p_amount
    WHERE account_id = p_debit AND balance_minor >= p_amount;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Insufficient virtual balance' USING ERRCODE = '23514';
    END IF;

    UPDATE public.bank_virtual_accounts
    SET balance_minor = balance_minor + p_amount
    WHERE account_id = p_credit;
    RETURN p_id;
END;
$$;

REVOKE ALL ON FUNCTION public.bank_transfer(uuid, uuid, uuid, bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.bank_transfer(uuid, uuid, uuid, bigint) TO fakebank_app;
GRANT SELECT ON public.bank_transfers TO fakebank_app;
