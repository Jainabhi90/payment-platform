-- HTTP identity is separate from the existing transfer's internal UUID.
CREATE TABLE public.bank_http_operations (
    tenant_id uuid NOT NULL,
    provider text NOT NULL,
    account_id uuid NOT NULL REFERENCES public.bank_virtual_accounts,
    operation_id uuid NOT NULL,
    debit_account_id uuid NOT NULL REFERENCES public.bank_virtual_accounts,
    attempt_id uuid NOT NULL,
    order_id uuid NOT NULL,
    order_reference text NOT NULL,
    amount_minor bigint NOT NULL CHECK (amount_minor > 0),
    transfer_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid()
        REFERENCES public.bank_transfers DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (tenant_id, provider, account_id, operation_id)
);

REVOKE ALL ON public.bank_http_operations FROM PUBLIC;
GRANT SELECT ON public.bank_http_operations TO fakebank_app;

CREATE FUNCTION public.bank_initiate_http_transfer(
    p_tenant uuid, p_provider text, p_account uuid, p_operation uuid,
    p_debit uuid, p_attempt uuid, p_order uuid, p_reference text, p_amount bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog
AS $$
DECLARE
    v_transfer uuid;
BEGIN
    INSERT INTO public.bank_http_operations (
        tenant_id, provider, account_id, operation_id, debit_account_id,
        attempt_id, order_id, order_reference, amount_minor
    ) VALUES (
        p_tenant, p_provider, p_account, p_operation, p_debit,
        p_attempt, p_order, p_reference, p_amount
    )
    ON CONFLICT (tenant_id, provider, account_id, operation_id) DO NOTHING
    RETURNING transfer_id INTO v_transfer;

    IF v_transfer IS NOT NULL THEN
        PERFORM public.bank_transfer(v_transfer, p_debit, p_account, p_amount);
    ELSIF NOT EXISTS (
        SELECT 1 FROM public.bank_http_operations
        WHERE (tenant_id, provider, account_id, operation_id) =
              (p_tenant, p_provider, p_account, p_operation)
          AND (debit_account_id, attempt_id, order_id, order_reference, amount_minor) =
              (p_debit, p_attempt, p_order, p_reference, p_amount)
    ) THEN
        RAISE EXCEPTION 'Operation reused with different details' USING ERRCODE = '23505';
    END IF;
END;
$$;

REVOKE ALL ON FUNCTION public.bank_initiate_http_transfer(uuid, text, uuid, uuid, uuid, uuid, uuid, text, bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.bank_initiate_http_transfer(uuid, text, uuid, uuid, uuid, uuid, uuid, text, bigint) TO fakebank_app;
