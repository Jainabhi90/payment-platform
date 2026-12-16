-- F0 Foundation Migration (Gateway): Tenancy & RLS Verification Baseline
-- Canonical SQLx migration format. Does NOT implement V0 business modules.

CREATE TABLE IF NOT EXISTS tenants (
    tenant_id TEXT NOT NULL,
    mode TEXT NOT NULL CHECK (mode IN ('test', 'live')),
    display_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'DRAFT' CHECK (status IN ('DRAFT', 'ACTIVE_TEST', 'SUSPENDED', 'CLOSED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, mode)
);

CREATE TABLE IF NOT EXISTS tenant_isolation_probes (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    label TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT fk_probe_tenant_mode
        FOREIGN KEY (tenant_id, mode)
        REFERENCES tenants (tenant_id, mode)
);

CREATE INDEX IF NOT EXISTS idx_tenant_isolation_probes_scope
    ON tenant_isolation_probes (tenant_id, mode, created_at, id);

ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenants FORCE ROW LEVEL SECURITY;

ALTER TABLE tenant_isolation_probes ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenant_isolation_probes FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenants_scope_policy ON tenants;
CREATE POLICY tenants_scope_policy ON tenants
    USING (
        tenant_id = NULLIF(current_setting('app.tenant_id', true), '')
        AND mode = NULLIF(current_setting('app.mode', true), '')
    )
    WITH CHECK (
        tenant_id = NULLIF(current_setting('app.tenant_id', true), '')
        AND mode = NULLIF(current_setting('app.mode', true), '')
    );

DROP POLICY IF EXISTS probes_scope_policy ON tenant_isolation_probes;
CREATE POLICY probes_scope_policy ON tenant_isolation_probes
    USING (
        tenant_id = NULLIF(current_setting('app.tenant_id', true), '')
        AND mode = NULLIF(current_setting('app.mode', true), '')
    )
    WITH CHECK (
        tenant_id = NULLIF(current_setting('app.tenant_id', true), '')
        AND mode = NULLIF(current_setting('app.mode', true), '')
    );

REVOKE ALL ON TABLE tenants FROM PUBLIC;
REVOKE ALL ON TABLE tenant_isolation_probes FROM PUBLIC;
REVOKE ALL ON SEQUENCE tenant_isolation_probes_id_seq FROM PUBLIC;

GRANT SELECT, INSERT, UPDATE ON TABLE tenants TO gateway_app;
GRANT SELECT, INSERT ON TABLE tenant_isolation_probes TO gateway_app;
GRANT USAGE, SELECT ON SEQUENCE tenant_isolation_probes_id_seq TO gateway_app;
