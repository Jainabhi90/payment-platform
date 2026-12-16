-- F0 Foundation Migration (Fake Bank): Independent Simulator Baseline
-- Canonical SQLx migration format. Completely isolated from gateway_sandbox.

CREATE TABLE IF NOT EXISTS bank_health_probes (
    id BIGSERIAL PRIMARY KEY,
    probe_name TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

REVOKE ALL ON TABLE bank_health_probes FROM PUBLIC;
REVOKE ALL ON SEQUENCE bank_health_probes_id_seq FROM PUBLIC;

GRANT SELECT, INSERT ON TABLE bank_health_probes TO fakebank_app;
GRANT USAGE, SELECT ON SEQUENCE bank_health_probes_id_seq TO fakebank_app;
