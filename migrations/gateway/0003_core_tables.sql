-- F0-DB-04: minimum shared schema.
-- Scope rule from the PRD (DB-01): tenant and mode scope must survive every join.
-- Financial tables (orders, intents, attempts, ledger, outbox, recon) are deliberately
-- NOT created here; they belong to the V0 module owners.

set role app_owner;

-- ---------------------------------------------------------------- tenants
create table app.tenants (
  id          uuid primary key default gen_random_uuid(),
  slug        text not null,
  name        text not null,
  status      text not null default 'active',
  mode        app.environment_mode not null default 'test',
  created_at  timestamptz not null default now(),
  updated_at  timestamptz not null default now(),
  constraint tenants_slug_format check (slug ~ '^[a-z0-9]([a-z0-9-]{1,61}[a-z0-9])$'),
  constraint tenants_name_not_blank check (btrim(name) <> ''),
  constraint tenants_status_check check (status in ('active', 'suspended', 'closed'))
);
comment on table app.tenants is 'Merchant tenant. Status and mode are authoritative; a client-supplied tenant id is never trusted.';
create unique index tenants_slug_key on app.tenants (lower(slug));
create index tenants_status_idx on app.tenants (status);
create trigger tenants_set_updated_at before update on app.tenants
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- users
-- Portable identity record. Authentication itself is NOT chosen in F0:
-- auth_provider/auth_subject are the seam for Supabase Auth, local passwords or OIDC later.
-- Profile PII lives here and is never denormalised into financial records.
create table app.users (
  id             uuid primary key default gen_random_uuid(),
  email          text not null,
  display_name   text,
  status         text not null default 'active',
  auth_provider  text,
  auth_subject   text,
  created_at     timestamptz not null default now(),
  updated_at     timestamptz not null default now(),
  constraint users_email_canonical check (email = lower(email) and email ~ '^[^@[:space:]]+@[^@[:space:]]+\.[^@[:space:]]+$'),
  constraint users_display_name_not_blank check (display_name is null or btrim(display_name) <> ''),
  constraint users_status_check check (status in ('invited', 'active', 'suspended', 'deactivated')),
  constraint users_auth_binding_check check ((auth_provider is null) = (auth_subject is null))
);
comment on table app.users is 'Application identity. auth_provider/auth_subject bind to the authentication system chosen later; both null means not yet bound.';
create unique index users_email_key on app.users (email);
create unique index users_auth_identity_key on app.users (auth_provider, auth_subject)
  where auth_subject is not null;
create trigger users_set_updated_at before update on app.users
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- roles
create table app.roles (
  id          uuid primary key default gen_random_uuid(),
  key         text not null,
  name        text not null,
  description text,
  is_system   boolean not null default true,
  created_at  timestamptz not null default now(),
  constraint roles_key_format check (key ~ '^[a-z][a-z0-9_]{1,31}$')
);
comment on table app.roles is 'Platform-wide role catalogue. Tenant-specific role definitions are out of F0 scope.';
create unique index roles_key_key on app.roles (key);

-- ---------------------------------------------------------------- memberships
create table app.memberships (
  id          uuid primary key default gen_random_uuid(),
  tenant_id   uuid not null references app.tenants (id) on delete cascade,
  user_id     uuid not null references app.users (id) on delete cascade,
  role_id     uuid not null references app.roles (id) on delete restrict,
  status      text not null default 'active',
  scopes      text[] not null default '{}',
  invited_by  uuid references app.users (id) on delete set null,
  created_at  timestamptz not null default now(),
  updated_at  timestamptz not null default now(),
  constraint memberships_status_check check (status in ('invited', 'active', 'suspended', 'revoked')),
  constraint memberships_unique_user unique (tenant_id, user_id),
  constraint memberships_scopes_no_blank check (array_position(scopes, '') is null)
);
comment on table app.memberships is 'A user belongs to many tenants; one row per (tenant, user). scopes narrows the role (empty array means the role default).';
create index memberships_user_id_idx on app.memberships (user_id);
create index memberships_tenant_role_idx on app.memberships (tenant_id, role_id);
create index memberships_tenant_status_idx on app.memberships (tenant_id, status);
create index memberships_invited_by_idx on app.memberships (invited_by);
create trigger memberships_set_updated_at before update on app.memberships
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- api_credentials
create table app.api_credentials (
  id             uuid primary key default gen_random_uuid(),
  tenant_id      uuid not null references app.tenants (id) on delete cascade,
  name           text not null,
  mode           app.environment_mode not null,
  key_prefix     text not null,
  secret_hash    text not null,
  scopes         text[] not null default '{}',
  status         text not null default 'active',
  created_by     uuid references app.users (id) on delete set null,
  created_at     timestamptz not null default now(),
  updated_at     timestamptz not null default now(),
  last_used_at   timestamptz,
  expires_at     timestamptz,
  revoked_at     timestamptz,
  rotated_from   uuid references app.api_credentials (id) on delete set null,
  constraint api_credentials_prefix_format check (key_prefix ~ '^(pk|sk)_(test|live)_[A-Za-z0-9]{8,32}$'),
  constraint api_credentials_mode_matches_prefix check (key_prefix like '%\_' || mode || '\_%'),
  constraint api_credentials_secret_is_hash check (char_length(secret_hash) >= 40),
  constraint api_credentials_status_check check (status in ('active', 'revoked', 'expired')),
  constraint api_credentials_revoked_consistency check ((status = 'revoked') = (revoked_at is not null)),
  constraint api_credentials_name_not_blank check (btrim(name) <> ''),
  constraint api_credentials_scopes_no_blank check (array_position(scopes, '') is null)
);
comment on table app.api_credentials is 'API key metadata. secret_hash holds a password hash (Argon2id recommended); the raw secret is never stored. Column-level grants keep secret_hash away from runtime roles.';
create unique index api_credentials_prefix_key on app.api_credentials (key_prefix);
create index api_credentials_tenant_mode_status_idx on app.api_credentials (tenant_id, mode, status);
create index api_credentials_rotated_from_idx on app.api_credentials (rotated_from);
create index api_credentials_created_by_idx on app.api_credentials (created_by);
create trigger api_credentials_set_updated_at before update on app.api_credentials
  for each row execute function app.set_updated_at();

-- ---------------------------------------------------------------- platform_admins
-- Platform administrator authorization is separate from merchant membership (PRD §7).
create table app.platform_admins (
  user_id    uuid primary key references app.users (id) on delete cascade,
  granted_by uuid references app.users (id) on delete set null,
  granted_at timestamptz not null default now(),
  revoked_at timestamptz,
  note       text
);
comment on table app.platform_admins is 'Platform operator grant. Never used to bypass tenant isolation for merchant data.';

-- ---------------------------------------------------------------- audit_events
create table app.audit_events (
  id                      uuid primary key default gen_random_uuid(),
  occurred_at             timestamptz not null default now(),
  tenant_id               uuid references app.tenants (id) on delete restrict,
  actor_type              text not null,
  actor_user_id           uuid references app.users (id) on delete set null,
  actor_api_credential_id uuid references app.api_credentials (id) on delete set null,
  action                  text not null,
  resource_type           text not null,
  resource_id             text,
  outcome                 text not null default 'success',
  request_id              text,
  metadata                jsonb not null default '{}'::jsonb,
  constraint audit_events_actor_type_check check (actor_type in ('user', 'api_credential', 'platform_admin', 'system')),
  constraint audit_events_outcome_check check (outcome in ('success', 'failure')),
  constraint audit_events_action_format check (action ~ '^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$'),
  constraint audit_events_resource_type_not_blank check (btrim(resource_type) <> '')
);
comment on table app.audit_events is 'Append-only audit trail. UPDATE, DELETE and TRUNCATE are blocked by trigger; retention is 7 years.';
create index audit_events_tenant_time_idx on app.audit_events (tenant_id, occurred_at desc);
create index audit_events_actor_time_idx on app.audit_events (actor_user_id, occurred_at desc);
create index audit_events_credential_time_idx on app.audit_events (actor_api_credential_id, occurred_at desc);
create index audit_events_resource_idx on app.audit_events (resource_type, resource_id);

create or replace function app.reject_audit_mutation() returns trigger
language plpgsql as $$
begin
  raise exception 'audit_events is append-only: % is not permitted', tg_op
    using errcode = '42501',
          hint = 'Write a new audit event instead of changing history.';
end;
$$;

create trigger audit_events_no_update before update on app.audit_events
  for each row execute function app.reject_audit_mutation();
create trigger audit_events_no_delete before delete on app.audit_events
  for each row execute function app.reject_audit_mutation();
create trigger audit_events_no_truncate before truncate on app.audit_events
  for each statement execute function app.reject_audit_mutation();

reset role;
