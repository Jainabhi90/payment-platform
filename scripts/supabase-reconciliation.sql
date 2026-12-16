-- ==============================================================================
-- Remote Supabase Reconciliation SQL (gfwbcugcycnezguxwfts — REVIEW ONLY)
-- ==============================================================================
-- DO NOT execute automatically without founder review.
-- Migrations 0001..0005 were already applied verbatim on Supabase.
-- This script:
--   1. Verifies 0001..0005 objects exist.
--   2. Applies 0006_f0_reconcile_composite_constraints.sql (composite (id, mode) FK + current_mode()).
--   3. Documents the baseline adoption check before running `sqlx migrate run`.

-- Step 1: Pre-flight verification (read-only)
SELECT count(*) AS app_tables_count
FROM information_schema.tables
WHERE table_schema = 'app'
  AND table_name IN (
    'tenants', 'users', 'roles', 'memberships',
    'api_credentials', 'platform_admins', 'audit_events'
  );

-- Step 2: Apply 0006_f0_reconcile_composite_constraints.sql
-- (Paste or execute migrations/gateway/0006_f0_reconcile_composite_constraints.sql)

-- Step 3: SQLx baseline adoption (after verifying checksums against a fresh local DB)
-- Once login roles (app_migrator_login / app_runtime_login) are provisioned via vault:
--   1. Run `sqlx migrate info --source migrations/gateway` on a fresh local DB to confirm
--      versions 1..6 and their SHA-384 checksums.
--   2. Create `_sqlx_migrations` on Supabase via `sqlx migrate run` ONLY on a fresh DB, OR
--      have the migrator record the verified baseline rows for versions 1..6 with matching
--      SHA-384 checksums from `migrations/gateway/0001..0006` before any future 0007+ runs.
