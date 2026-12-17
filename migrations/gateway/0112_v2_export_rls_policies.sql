-- A-V2-M2A: Grant scoped SELECT RLS policies to app_readonly on payment_intents and payment_attempts
-- so dedicated gateway_exporter credentials can read committed facts within tenant/mode scope.

set role app_owner;

create policy payment_intents_readonly_scope on app.payment_intents
  for select to app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

create policy payment_attempts_readonly_scope on app.payment_attempts
  for select to app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

reset role;
