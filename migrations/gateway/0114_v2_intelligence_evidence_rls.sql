-- A-V2-M4A: Allow app_readonly to read scoped order lifecycle windows (created_at, expires_at)
-- for snapshot-bound financial intelligence evidence without fabricating consent.

set role app_owner;

create policy orders_readonly_scope on app.orders
  for select to app_readonly
  using (tenant_id = app.current_tenant_id() and mode = app.current_mode());

reset role;
