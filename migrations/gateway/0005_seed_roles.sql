-- F0-DB-04: role catalogue seed. Idempotent; safe to re-run.
-- Scope strings are the shared vocabulary for memberships.scopes and api_credentials.scopes.

set role app_owner;

insert into app.roles (key, name, description) values
  ('owner',     'Owner',         'Full control of the tenant, including members, credentials and closure.'),
  ('admin',     'Administrator', 'Manage members, API credentials and operational settings.'),
  ('developer', 'Developer',     'Create and rotate API credentials and integration settings.'),
  ('analyst',   'Analyst',       'Read-only access to payments, settlements, reconciliation and reports.'),
  ('viewer',    'Viewer',        'Read-only access to dashboards and status.')
on conflict (key) do nothing;

reset role;
