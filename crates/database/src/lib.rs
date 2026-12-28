use core::fmt;
use core::future::Future;
use std::str::FromStr;
use std::time::Duration;

use contracts::{
    AttemptResponse, EventType, OrderResponse, PaymentRail, serialize_attempt_json,
    serialize_order_json,
};
use domain::{
    AttemptStatus, Currency, IntentStatus, JournalEntryInput, JournalId, Money, NormalizedEvidence,
    NormalizedOutcome, PortError, TenantContext,
};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::types::Uuid;
use sqlx::{PgPool, Postgres, Row, Transaction};

pub mod analytics_export;
pub use analytics_export::*;
pub mod d04_sandbox_ledger;
pub use d04_sandbox_ledger::*;
pub mod ledger;
pub use ledger::*;
pub mod orchestration;
pub use orchestration::*;
pub mod outbox;
pub use outbox::*;
pub mod payment_links;
pub use payment_links::*;
pub mod refunds;
pub use refunds::*;
pub mod statement_imports;
pub use statement_imports::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DbError {
    InvalidId(String),
    NotFound,
    IdempotencyConflict,
    OperationInProgress,
    DuplicateMerchantReference,
    DuplicateEvidenceClaim,
    StaleLease,
    InvalidEvidence(String),
    InvalidState(String),
    Integration(String),
    Unexpected(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidId(id) => write!(f, "invalid UUID identifier: {id}"),
            Self::NotFound => f.write_str("resource not found"),
            Self::IdempotencyConflict => {
                f.write_str("idempotency key reused with different request payload")
            }
            Self::OperationInProgress => {
                f.write_str("operation is already in progress or resolved")
            }
            Self::DuplicateMerchantReference => {
                f.write_str("merchant_reference already exists for this tenant and mode")
            }
            Self::DuplicateEvidenceClaim => {
                f.write_str("provider credit evidence has already been claimed")
            }
            Self::StaleLease => f.write_str("worker lease is stale or no longer owned"),
            Self::InvalidEvidence(msg) => write!(f, "invalid payment evidence: {msg}"),
            Self::InvalidState(msg) => write!(f, "invalid state transition: {msg}"),
            Self::Integration(msg) => write!(f, "transactional integration error: {msg}"),
            Self::Unexpected(msg) => write!(f, "database error: {msg}"),
        }
    }
}

impl std::error::Error for DbError {}

impl From<sqlx::Error> for DbError {
    fn from(err: sqlx::Error) -> Self {
        if let Some(db_err) = err.as_database_error()
            && db_err.code().as_deref() == Some("23505")
        {
            let constraint = db_err.constraint().unwrap_or_default();
            if constraint == "orders_tenant_mode_ref_unique" {
                return Self::DuplicateMerchantReference;
            }
            if constraint == "payment_attempts_one_active_per_intent_idx"
                || constraint == "payment_jobs_unique_active_idx"
            {
                return Self::OperationInProgress;
            }
            if constraint == "evidence_claims_provider_tx_unique" {
                return Self::DuplicateEvidenceClaim;
            }
        }
        Self::Unexpected(err.to_string())
    }
}

/// Connect a least-privilege runtime pool (`gateway_app` -> `SET ROLE app_runtime`).
pub async fn connect_runtime_pool(database_url: &str) -> Result<PgPool, DbError> {
    let opts = PgConnectOptions::from_str(database_url)
        .map_err(|e| DbError::Unexpected(e.to_string()))?
        .application_name("payment-gateway-api");

    PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(5))
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET ROLE app_runtime").execute(conn).await?;
                Ok(())
            })
        })
        .connect_with(opts)
        .await
        .map_err(DbError::from)
}

/// Connect a dedicated least-privilege analytics export pool (`gateway_exporter` -> `SET ROLE app_readonly`).
pub async fn connect_analytics_export_pool(database_url: &str) -> Result<PgPool, DbError> {
    let opts = PgConnectOptions::from_str(database_url)
        .map_err(|e| DbError::Unexpected(e.to_string()))?
        .application_name("payment-analytics-exporter");

    PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET ROLE app_readonly").execute(conn).await?;
                Ok(())
            })
        })
        .connect_with(opts)
        .await
        .map_err(DbError::from)
}

/// Begin a transaction with transaction-scoped `app.tenant_id` and `app.mode`.
pub async fn begin_scoped_tx<'a>(
    pool: &'a PgPool,
    ctx: &TenantContext,
) -> Result<Transaction<'a, Postgres>, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
        .bind(ctx.tenant_id().to_string())
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT set_config('app.mode', $1, true)")
        .bind(ctx.mode().as_str())
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdempotentResult {
    pub replayed: bool,
    pub raw_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedPaymentJob {
    pub id: Uuid,
    pub attempt_id: Uuid,
    pub operation_id: Uuid,
    pub job_kind: String,
    pub attempt_count: i32,
    pub max_attempts: i32,
    pub lease_token: i64,
    pub lease_owner: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptExecutionSnapshot {
    pub order_id: Uuid,
    pub intent_id: Uuid,
    pub attempt_id: Uuid,
    pub operation_id: Uuid,
    pub provider_key: String,
    pub amount_minor: i64,
    pub currency: String,
    pub attempt_status: AttemptStatus,
}

/// Caller-owned SQLx ledger port (Chinche's `C-002` implementation shares `&mut tx`).
pub trait SqlxLedgerTxPort: Send + Sync {
    fn post_journal_in_tx<'a>(
        &'a self,
        tx: &'a mut Transaction<'static, Postgres>,
        entry: JournalEntryInput,
    ) -> impl Future<Output = Result<JournalId, PortError>> + Send + 'a;
}

/// Caller-owned outbox integration seam (Krishiv's `K-004` implementation shares `&mut tx`).
pub trait OutboxEnqueuerPort<Tx>: Send + Sync {
    fn enqueue_event<'a>(
        &'a self,
        tx: &'a mut Tx,
        ctx: &'a TenantContext,
        event_type: EventType,
        aggregate_id: &'a str,
        aggregate_version: i64,
        payload_json: &'a str,
    ) -> impl Future<Output = Result<(), PortError>> + Send + 'a;
}

#[derive(Clone)]
pub struct PaymentRepository {
    pool: PgPool,
}

impl PaymentRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Create an order + payment intent + initial transitions atomically with idempotency.
    pub async fn create_order(
        &self,
        ctx: &TenantContext,
        idempotency_key: &str,
        request_hash: &str,
        merchant_reference: &str,
        amount: Money,
    ) -> Result<IdempotentResult, DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        if let Some(existing_json) = reserve_or_get_idempotency(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "POST:/v1/orders",
            idempotency_key,
            request_hash,
        )
        .await?
        {
            tx.commit().await?;
            return Ok(IdempotentResult {
                replayed: true,
                raw_json: existing_json,
            });
        }

        let order_row = sqlx::query(
            "INSERT INTO app.orders (tenant_id, mode, merchant_reference, amount_minor, currency)
             VALUES ($1, $2::app.environment_mode, $3, $4, $5)
             RETURNING id, to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(merchant_reference)
        .bind(amount.amount_minor())
        .bind(amount.currency().code())
        .fetch_one(&mut *tx)
        .await?;

        let order_id: Uuid = order_row.try_get("id")?;
        let created_at: String = order_row.try_get("created_at")?;

        let intent_id: Uuid = sqlx::query_scalar(
            "INSERT INTO app.payment_intents (tenant_id, mode, order_id, amount_minor, currency)
             VALUES ($1, $2::app.environment_mode, $3, $4, $5)
             RETURNING id",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(order_id)
        .bind(amount.amount_minor())
        .bind(amount.currency().code())
        .fetch_one(&mut *tx)
        .await?;

        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "order",
            order_id,
            None,
            "OPEN",
            1,
            "order_created",
        )
        .await?;
        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "intent",
            intent_id,
            None,
            "UNPAID",
            1,
            "intent_created",
        )
        .await?;

        let resp = OrderResponse {
            id: order_id.to_string(),
            intent_id: intent_id.to_string(),
            tenant_id: ctx.tenant_id().to_string(),
            mode: ctx.mode().as_str().to_owned(),
            merchant_reference: merchant_reference.to_owned(),
            amount_minor: amount.to_digit_string(),
            currency: amount.currency().code().to_owned(),
            status: "OPEN".to_owned(),
            intent_status: "UNPAID".to_owned(),
            created_at,
        };
        let raw_json = serialize_order_json(&resp);

        complete_idempotency(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "POST:/v1/orders",
            idempotency_key,
            order_id,
            None,
            201,
            &raw_json,
        )
        .await?;

        tx.commit().await?;
        Ok(IdempotentResult {
            replayed: false,
            raw_json,
        })
    }

    /// Persist attempt, durable `operation_id`, immutable route snapshot, and `DISPATCH` job
    /// BEFORE any external provider I/O.
    pub async fn prepare_attempt(
        &self,
        ctx: &TenantContext,
        intent_id_str: &str,
        idempotency_key: &str,
        request_hash: &str,
        rail: PaymentRail,
        provider_key: &str,
    ) -> Result<IdempotentResult, DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let intent_uuid = parse_uuid(intent_id_str)?;
        let route = format!("POST:/v1/payments/{intent_uuid}/attempts");
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        if let Some(existing_json) = reserve_or_get_idempotency(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            &route,
            idempotency_key,
            request_hash,
        )
        .await?
        {
            tx.commit().await?;
            return Ok(IdempotentResult {
                replayed: true,
                raw_json: existing_json,
            });
        }

        let intent_row = sqlx::query(
            "SELECT i.order_id, i.amount_minor, i.status, i.version,
                    o.status AS order_status,
                    floor(extract(epoch from o.expires_at))::bigint AS order_expires_sec,
                    floor(extract(epoch from now()))::bigint AS now_sec
             FROM app.payment_intents i
             JOIN app.orders o ON o.id = i.order_id
             WHERE i.id = $1
             FOR UPDATE OF i",
        )
        .bind(intent_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let order_uuid: Uuid = intent_row.try_get("order_id")?;
        let amount_minor: i64 = intent_row.try_get("amount_minor")?;
        let current_status_str: String = intent_row.try_get("status")?;
        let current_version: i64 = intent_row.try_get("version")?;
        let order_status_str: String = intent_row.try_get("order_status")?;
        let order_expires_sec: i64 = intent_row.try_get("order_expires_sec")?;
        let now_sec_i64: i64 = intent_row.try_get("now_sec")?;
        let current_status = parse_intent_status(&current_status_str)?;
        if !current_status.can_transition_to(IntentStatus::Processing) {
            return Err(DbError::OperationInProgress);
        }

        // Pre-allocate attempt & operation IDs so Codex's `select_route` validates them.
        let id_row = sqlx::query("SELECT gen_random_uuid() AS att_id, gen_random_uuid() AS op_id")
            .fetch_one(&mut *tx)
            .await?;
        let pre_attempt_id: Uuid = id_row.try_get("att_id")?;
        let pre_operation_id: Uuid = id_row.try_get("op_id")?;

        // Load tenant-scoped sandbox providers; if configured, delegate ranking to Codex's `select_route`.
        let sandbox_rows = sqlx::query(
            "SELECT provider_key, account_ref, enabled, priority, health,
                    floor(extract(epoch from health_observed_at))::bigint AS health_sec,
                    fee_minor, fee_schedule_version, supports_refunds, supported_rails
             FROM app.sandbox_providers",
        )
        .fetch_all(&mut *tx)
        .await?;

        let (
            chosen_provider,
            chosen_account_ref,
            chosen_fee_minor,
            policy_ver,
            candidate_json,
            sel_reason,
        ) = if !sandbox_rows.is_empty() {
            use domain::payment::OrderWindow;
            use domain::payment::routing::{
                Health, PaymentMethod, PriorRoute, ProviderCandidate, RouteHistory, RoutePolicy,
                RouteRequest, TieBreak, select_route,
            };
            use domain::{AttemptId, OperationId, OrderId, OrderStatus, ProviderCapabilities};

            let now_sec = u64::try_from(now_sec_i64.max(0)).unwrap_or(0);
            let order_exp = u64::try_from(order_expires_sec.max(0)).unwrap_or(0);
            let order_status = match order_status_str.as_str() {
                "EXPIRED" => OrderStatus::Expired,
                "CLOSED" => OrderStatus::Closed,
                _ => OrderStatus::Open,
            };
            let method = match rail {
                PaymentRail::UpiIntent => PaymentMethod::UpiIntent,
                PaymentRail::UpiQr => PaymentMethod::UpiQr,
            };
            let money = Money::new(amount_minor, Currency::Inr)
                .map_err(|e| DbError::InvalidState(e.to_string()))?;

            let prior_rows = sqlx::query(
                "SELECT id, operation_id, provider_key, status
                     FROM app.payment_attempts
                     WHERE intent_id = $1",
            )
            .bind(intent_uuid)
            .fetch_all(&mut *tx)
            .await?;
            let mut prior_owned: Vec<(AttemptStatus, AttemptId, OperationId, String)> =
                Vec::with_capacity(prior_rows.len());
            for r in prior_rows {
                prior_owned.push((
                    parse_attempt_status(&r.try_get::<String, _>("status")?)?,
                    AttemptId::from_bytes(*r.try_get::<Uuid, _>("id")?.as_bytes()),
                    OperationId::from_bytes(*r.try_get::<Uuid, _>("operation_id")?.as_bytes()),
                    r.try_get::<String, _>("provider_key")?,
                ));
            }
            let prior_refs: Vec<PriorRoute<'_>> = prior_owned
                .iter()
                .map(|(st, aid, oid, pk)| PriorRoute {
                    status: *st,
                    attempt_id: *aid,
                    operation_id: *oid,
                    provider_key: pk.as_str(),
                })
                .collect();

            let mut candidates = Vec::with_capacity(sandbox_rows.len());
            for r in sandbox_rows {
                let rails_raw: Vec<String> = r.try_get("supported_rails")?;
                let mut pms = Vec::new();
                for pm in rails_raw {
                    if pm == "upi_intent" {
                        pms.push(PaymentMethod::UpiIntent);
                    } else if pm == "upi_qr" {
                        pms.push(PaymentMethod::UpiQr);
                    }
                }
                let health = match r.try_get::<String, _>("health")?.as_str() {
                    "DEGRADED" => Health::Degraded,
                    "UNAVAILABLE" => Health::Unavailable,
                    _ => Health::Healthy,
                };
                let fee_val: i64 = r.try_get("fee_minor")?;
                let prio: i32 = r.try_get("priority")?;
                let health_sec: i64 = r.try_get("health_sec")?;
                candidates.push(ProviderCandidate {
                    tenant: *ctx,
                    enabled: r.try_get("enabled")?,
                    account_ref: r.try_get("account_ref")?,
                    payment_methods: pms,
                    capabilities: ProviderCapabilities {
                        provider_key: r.try_get("provider_key")?,
                        supported_currencies: vec![Currency::Inr],
                        min_amount: Money::new(100, Currency::Inr)
                            .map_err(|e| DbError::InvalidState(e.to_string()))?,
                        max_amount: Money::new(10_000_000, Currency::Inr)
                            .map_err(|e| DbError::InvalidState(e.to_string()))?,
                        supports_authenticated_inquiry: true,
                        supports_idempotent_initiation: true,
                        supports_refunds: r.try_get("supports_refunds")?,
                        supports_payouts: false,
                    },
                    priority: u32::try_from(prio.max(0)).unwrap_or(u32::MAX),
                    health,
                    health_observed_at: u64::try_from(health_sec.max(0)).unwrap_or(0),
                    fee: Money::new(fee_val, Currency::Inr)
                        .map_err(|e| DbError::InvalidState(e.to_string()))?,
                    fee_schedule_version: r.try_get("fee_schedule_version")?,
                });
            }

            let policy = RoutePolicy {
                version: "v1-sandbox-ranked".to_owned(),
                max_health_age: 3600,
                tie_break: TieBreak::HealthThenFee,
            };
            let request = RouteRequest {
                tenant: *ctx,
                order_id: OrderId::from_bytes(*order_uuid.as_bytes()),
                attempt_id: AttemptId::from_bytes(*pre_attempt_id.as_bytes()),
                operation_id: OperationId::from_bytes(*pre_operation_id.as_bytes()),
                method,
                amount: money,
            };
            let history = RouteHistory {
                order: OrderWindow {
                    status: order_status,
                    expires_at: order_exp,
                },
                intent: current_status,
                prior: &prior_refs,
            };

            let decision = select_route(request, &policy, history, &candidates, now_sec)
                .map_err(|e| DbError::InvalidState(format!("route selection failed: {e:?}")))?;

            let mut all_keys = Vec::with_capacity(1 + decision.alternatives().len());
            all_keys.push(format!("\"{}\"", decision.chosen().provider_key));
            for alt in decision.alternatives() {
                all_keys.push(format!("\"{}\"", alt.provider_key));
            }
            (
                decision.chosen().provider_key.clone(),
                decision.chosen().account_ref.clone(),
                decision.chosen().fee.amount_minor(),
                decision.policy().version.clone(),
                format!("[{}]", all_keys.join(",")),
                "v1_domain_select_route".to_owned(),
            )
        } else {
            (
                provider_key.to_owned(),
                "acct_01".to_owned(),
                0_i64,
                "v0-static-1".to_owned(),
                format!("[\"{provider_key}\"]"),
                "v0_single_eligible_provider".to_owned(),
            )
        };

        let attempt_row = sqlx::query(
            "INSERT INTO app.payment_attempts (id, tenant_id, mode, intent_id, operation_id, rail, provider_key, status)
             VALUES ($1, $2, $3::app.environment_mode, $4, $5, $6, $7, 'CREATED')
             RETURNING id, operation_id, to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at",
        )
        .bind(pre_attempt_id)
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(intent_uuid)
        .bind(pre_operation_id)
        .bind(rail.as_str())
        .bind(&chosen_provider)
        .fetch_one(&mut *tx)
        .await?;

        let attempt_id: Uuid = attempt_row.try_get("id")?;
        let operation_id: Uuid = attempt_row.try_get("operation_id")?;
        let created_at: String = attempt_row.try_get("created_at")?;

        sqlx::query(
            "INSERT INTO app.attempt_route_snapshots
             (attempt_id, tenant_id, mode, policy_version, selected_provider, selected_account_ref, fee_minor, candidate_providers, selection_reason)
             VALUES ($1, $2, $3::app.environment_mode, $4, $5, $6, $7, $8, $9)",
        )
        .bind(attempt_id)
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(&policy_ver)
        .bind(&chosen_provider)
        .bind(&chosen_account_ref)
        .bind(chosen_fee_minor)
        .bind(&candidate_json)
        .bind(&sel_reason)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO app.payment_jobs (tenant_id, mode, attempt_id, operation_id, job_kind, status, max_attempts)
             VALUES ($1, $2::app.environment_mode, $3, $4, 'INITIATE', 'QUEUED', 5)",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(attempt_id)
        .bind(operation_id)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE app.payment_intents
             SET status = 'PROCESSING', version = version + 1
             WHERE id = $1 AND version = $2",
        )
        .bind(intent_uuid)
        .bind(current_version)
        .execute(&mut *tx)
        .await?;

        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "intent",
            intent_uuid,
            Some(&current_status_str),
            "PROCESSING",
            current_version,
            "attempt_prepared",
        )
        .await?;
        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "attempt",
            attempt_id,
            None,
            "CREATED",
            1,
            "operation_persisted_before_dispatch",
        )
        .await?;

        let resp = AttemptResponse {
            id: attempt_id.to_string(),
            intent_id: intent_uuid.to_string(),
            operation_id: operation_id.to_string(),
            mode: ctx.mode().as_str().to_owned(),
            status: "CREATED".to_owned(),
            created_at,
        };
        let raw_json = serialize_attempt_json(&resp);

        complete_idempotency(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            &route,
            idempotency_key,
            attempt_id,
            Some(operation_id),
            201,
            &raw_json,
        )
        .await?;

        tx.commit().await?;
        Ok(IdempotentResult {
            replayed: false,
            raw_json,
        })
    }

    pub async fn get_attempt_snapshot(
        &self,
        ctx: &TenantContext,
        attempt_id: Uuid,
    ) -> Result<AttemptExecutionSnapshot, DbError> {
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let row = sqlx::query(
            "SELECT i.order_id, a.intent_id, a.id AS attempt_id, a.operation_id,
                    a.provider_key, i.amount_minor, i.currency::text AS currency, a.status
             FROM app.payment_attempts a
             JOIN app.payment_intents i
               ON i.id = a.intent_id AND i.tenant_id = a.tenant_id AND i.mode = a.mode
             WHERE a.id = $1",
        )
        .bind(attempt_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        tx.commit().await?;
        let status_str: String = row.try_get("status")?;
        Ok(AttemptExecutionSnapshot {
            order_id: row.try_get("order_id")?,
            intent_id: row.try_get("intent_id")?,
            attempt_id: row.try_get("attempt_id")?,
            operation_id: row.try_get("operation_id")?,
            provider_key: row.try_get("provider_key")?,
            amount_minor: row.try_get("amount_minor")?,
            currency: row.try_get::<String, _>("currency")?.trim().to_owned(),
            attempt_status: parse_attempt_status(&status_str)?,
        })
    }

    /// Claim next queued or lease-expired job using `FOR UPDATE SKIP LOCKED` and fencing tokens.
    pub async fn claim_next_job(
        &self,
        ctx: &TenantContext,
        worker_id: &str,
        lease_seconds: i64,
    ) -> Result<Option<LeasedPaymentJob>, DbError> {
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let row = sqlx::query(
            "SELECT id, attempt_id, operation_id, job_kind, attempt_count, max_attempts, lease_token
             FROM app.payment_jobs
             WHERE (status = 'QUEUED' AND next_run_at <= now())
                OR (status = 'LEASED' AND lease_expires_at < now())
             ORDER BY next_run_at ASC, created_at ASC
             LIMIT 1
             FOR UPDATE SKIP LOCKED",
        )
        .fetch_optional(&mut *tx)
        .await?;

        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };

        let job_id: Uuid = row.try_get("id")?;
        let attempt_count: i32 = row.try_get("attempt_count")?;
        let lease_token: i64 = row.try_get("lease_token")?;
        let next_count = attempt_count.saturating_add(1);
        let next_token = lease_token.saturating_add(1);

        sqlx::query(
            "UPDATE app.payment_jobs
             SET status = 'LEASED',
                 attempt_count = $1,
                 lease_owner = $2,
                 lease_token = $3,
                 lease_expires_at = now() + ($4 * interval '1 second')
             WHERE id = $5",
        )
        .bind(next_count)
        .bind(worker_id)
        .bind(next_token)
        .bind(lease_seconds)
        .bind(job_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(Some(LeasedPaymentJob {
            id: job_id,
            attempt_id: row.try_get("attempt_id")?,
            operation_id: row.try_get("operation_id")?,
            job_kind: row.try_get("job_kind")?,
            attempt_count: next_count,
            max_attempts: row.try_get("max_attempts")?,
            lease_token: next_token,
            lease_owner: worker_id.to_owned(),
        }))
    }

    /// Reschedule or dead-letter a job, strictly fenced by `(lease_owner, lease_token)`.
    pub async fn reschedule_or_dead_letter(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_owner: &str,
        lease_token: i64,
        backoff_seconds: i64,
        error_msg: &str,
    ) -> Result<String, DbError> {
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let row = sqlx::query(
            "SELECT attempt_count, max_attempts
             FROM app.payment_jobs
             WHERE id = $1 AND status = 'LEASED' AND lease_owner = $2 AND lease_token = $3
             FOR UPDATE",
        )
        .bind(job_id)
        .bind(lease_owner)
        .bind(lease_token)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::StaleLease)?;

        let attempt_count: i32 = row.try_get("attempt_count")?;
        let max_attempts: i32 = row.try_get("max_attempts")?;
        let next_status = if attempt_count >= max_attempts {
            "DEAD_LETTER"
        } else {
            "QUEUED"
        };

        sqlx::query(
            "UPDATE app.payment_jobs
             SET status = $1,
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 last_error = $2,
                 next_run_at = now() + ($3 * interval '1 second')
             WHERE id = $4 AND lease_token = $5",
        )
        .bind(next_status)
        .bind(error_msg)
        .bind(backoff_seconds)
        .bind(job_id)
        .bind(lease_token)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(next_status.to_owned())
    }

    /// Complete a leased job, rejecting stale workers with `DbError::StaleLease`.
    pub async fn complete_job(
        &self,
        ctx: &TenantContext,
        job_id: Uuid,
        lease_owner: &str,
        lease_token: i64,
    ) -> Result<(), DbError> {
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;
        let res = sqlx::query(
            "UPDATE app.payment_jobs
             SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL
             WHERE id = $1 AND status = 'LEASED' AND lease_owner = $2 AND lease_token = $3",
        )
        .bind(job_id)
        .bind(lease_owner)
        .bind(lease_token)
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() == 0 {
            return Err(DbError::StaleLease);
        }
        tx.commit().await?;
        Ok(())
    }

    /// Safe `UNKNOWN` recovery: transitions attempt -> `UNKNOWN`, completes `DISPATCH` job,
    /// and enqueues an `INQUIRE` job for the SAME `attempt_id` and `operation_id` (never redispatches).
    #[allow(clippy::too_many_arguments)]
    pub async fn transition_to_unknown_and_enqueue_inquiry(
        &self,
        ctx: &TenantContext,
        attempt_id: Uuid,
        dispatch_job_id: Uuid,
        lease_owner: &str,
        lease_token: i64,
        inquiry_delay_secs: i64,
        reason: &str,
    ) -> Result<(), DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let job_done = sqlx::query(
            "UPDATE app.payment_jobs
             SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL
             WHERE id = $1 AND attempt_id = $2 AND status = 'LEASED'
               AND lease_owner = $3 AND lease_token = $4",
        )
        .bind(dispatch_job_id)
        .bind(attempt_id)
        .bind(lease_owner)
        .bind(lease_token)
        .execute(&mut *tx)
        .await?;
        if job_done.rows_affected() == 0 {
            return Err(DbError::StaleLease);
        }

        let att_row = sqlx::query(
            "SELECT status, version, operation_id FROM app.payment_attempts WHERE id = $1 FOR UPDATE",
        )
        .bind(attempt_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let current_str: String = att_row.try_get("status")?;
        let current_version: i64 = att_row.try_get("version")?;
        let operation_id: Uuid = att_row.try_get("operation_id")?;
        let current = parse_attempt_status(&current_str)?;
        if !current.can_transition_to(AttemptStatus::Unknown) {
            return Err(DbError::InvalidState(format!(
                "attempt {attempt_id} cannot transition from {current_str} to UNKNOWN"
            )));
        }

        sqlx::query(
            "UPDATE app.payment_attempts SET status = 'UNKNOWN', version = version + 1 WHERE id = $1",
        )
        .bind(attempt_id)
        .execute(&mut *tx)
        .await?;

        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "attempt",
            attempt_id,
            Some(&current_str),
            "UNKNOWN",
            current_version,
            reason,
        )
        .await?;

        sqlx::query(
            "INSERT INTO app.payment_jobs
             (tenant_id, mode, attempt_id, operation_id, job_kind, status, max_attempts, next_run_at)
             VALUES ($1, $2::app.environment_mode, $3, $4, 'INQUIRE', 'QUEUED', 5, now() + ($5 * interval '1 second'))
             ON CONFLICT (attempt_id, job_kind) WHERE status IN ('QUEUED', 'LEASED') DO NOTHING",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(attempt_id)
        .bind(operation_id)
        .bind(inquiry_delay_secs)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn transition_attempt_status(
        &self,
        ctx: &TenantContext,
        attempt_id_str: &str,
        next: AttemptStatus,
        reason: &str,
    ) -> Result<(), DbError> {
        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let attempt_uuid = parse_uuid(attempt_id_str)?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let row = sqlx::query(
            "SELECT status, version FROM app.payment_attempts WHERE id = $1 FOR UPDATE",
        )
        .bind(attempt_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let current_str: String = row.try_get("status")?;
        let current_version: i64 = row.try_get("version")?;
        let current = parse_attempt_status(&current_str)?;
        if !current.can_transition_to(next) {
            return Err(DbError::InvalidState(format!(
                "attempt {attempt_uuid} cannot transition from {current_str} to {}",
                attempt_status_str(next)
            )));
        }

        let next_str = attempt_status_str(next);
        sqlx::query(
            "UPDATE app.payment_attempts SET status = $1, version = version + 1 WHERE id = $2",
        )
        .bind(next_str)
        .bind(attempt_uuid)
        .execute(&mut *tx)
        .await?;

        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "attempt",
            attempt_uuid,
            Some(&current_str),
            next_str,
            current_version,
            reason,
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    /// Hardened atomic confirmation: validates final Succeeded evidence, exact amount/currency/provider/mode,
    /// claims credit once, transitions attempt/intent, and passes the SAME `Transaction` to ledger & outbox.
    #[allow(clippy::too_many_arguments)]
    pub async fn confirm_verified_payment_tx<L, O>(
        &self,
        ctx: &TenantContext,
        intent_id_str: &str,
        attempt_id_str: &str,
        evidence: &NormalizedEvidence,
        journal: JournalEntryInput,
        outbox_payload_json: &str,
        ledger: &L,
        outbox: &O,
    ) -> Result<(), DbError>
    where
        L: SqlxLedgerTxPort,
        O: OutboxEnqueuerPort<Transaction<'static, Postgres>>,
    {
        if !evidence.is_final || evidence.outcome != NormalizedOutcome::Succeeded {
            return Err(DbError::InvalidEvidence(
                "only final SUCCEEDED evidence can confirm payment".to_owned(),
            ));
        }
        if evidence.namespace.mode != ctx.mode() {
            return Err(DbError::InvalidEvidence(
                "evidence environment mode does not match tenant context".to_owned(),
            ));
        }

        let tenant_uuid = parse_uuid(&ctx.tenant_id().to_string())?;
        let intent_uuid = parse_uuid(intent_id_str)?;
        let attempt_uuid = parse_uuid(attempt_id_str)?;

        let mut tx: Transaction<'static, Postgres> = self.pool.begin().await?;
        sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
            .bind(ctx.tenant_id().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('app.mode', $1, true)")
            .bind(ctx.mode().as_str())
            .execute(&mut *tx)
            .await?;

        let intent_row = sqlx::query(
            "SELECT status, version, amount_minor, currency::text AS currency
             FROM app.payment_intents WHERE id = $1 FOR UPDATE",
        )
        .bind(intent_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let intent_status_str: String = intent_row.try_get("status")?;
        let intent_version: i64 = intent_row.try_get("version")?;
        let intent_amount: i64 = intent_row.try_get("amount_minor")?;
        let intent_currency: String = intent_row.try_get("currency")?;

        if evidence.amount.amount_minor() != intent_amount
            || evidence.amount.currency().code() != intent_currency.trim()
        {
            return Err(DbError::InvalidEvidence(
                "evidence amount or currency does not match payment intent".to_owned(),
            ));
        }

        let intent_status = parse_intent_status(&intent_status_str)?;
        if !intent_status.can_transition_to(IntentStatus::Paid) {
            return Err(DbError::InvalidState(format!(
                "intent {intent_uuid} cannot transition from {intent_status_str} to PAID"
            )));
        }

        let attempt_row = sqlx::query(
            "SELECT status, version, operation_id, provider_key
             FROM app.payment_attempts
             WHERE id = $1 AND intent_id = $2
             FOR UPDATE",
        )
        .bind(attempt_uuid)
        .bind(intent_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let attempt_status_str: String = attempt_row.try_get("status")?;
        let attempt_version: i64 = attempt_row.try_get("version")?;
        let operation_id: Uuid = attempt_row.try_get("operation_id")?;
        let attempt_provider: String = attempt_row.try_get("provider_key")?;

        if attempt_provider != evidence.namespace.provider {
            return Err(DbError::InvalidEvidence(
                "evidence provider does not match attempt provider_key".to_owned(),
            ));
        }

        let attempt_status = parse_attempt_status(&attempt_status_str)?;
        if !attempt_status.can_transition_to(AttemptStatus::Succeeded) {
            return Err(DbError::InvalidState(format!(
                "attempt {attempt_uuid} cannot transition from {attempt_status_str} to SUCCEEDED"
            )));
        }

        let raw_sha_hex = to_hex_32(&evidence.raw_sha256);
        sqlx::query(
            "INSERT INTO app.evidence_claims
             (tenant_id, mode, provider_key, provider_account_ref, provider_tx_id,
              attempt_id, intent_id, operation_id, amount_minor, currency, raw_sha256)
             VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(&evidence.namespace.provider)
        .bind(&evidence.namespace.account_ref)
        .bind(&evidence.provider_credit_id)
        .bind(attempt_uuid)
        .bind(intent_uuid)
        .bind(operation_id)
        .bind(evidence.amount.amount_minor())
        .bind(evidence.amount.currency().code())
        .bind(raw_sha_hex)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE app.payment_attempts SET status = 'SUCCEEDED', version = version + 1 WHERE id = $1",
        )
        .bind(attempt_uuid)
        .execute(&mut *tx)
        .await?;

        let new_intent_version = intent_version + 1;
        sqlx::query("UPDATE app.payment_intents SET status = 'PAID', version = $1 WHERE id = $2")
            .bind(new_intent_version)
            .bind(intent_uuid)
            .execute(&mut *tx)
            .await?;

        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "attempt",
            attempt_uuid,
            Some(&attempt_status_str),
            "SUCCEEDED",
            attempt_version,
            "verified_final_evidence",
        )
        .await?;
        record_transition(
            &mut tx,
            tenant_uuid,
            ctx.mode().as_str(),
            "intent",
            intent_uuid,
            Some(&intent_status_str),
            "PAID",
            intent_version,
            "verified_final_evidence",
        )
        .await?;

        // Pass the EXACT SAME PostgreSQL transaction to Chinche's ledger and Krishiv's outbox.
        ledger
            .post_journal_in_tx(&mut tx, journal)
            .await
            .map_err(|e| DbError::Integration(e.to_string()))?;

        let intent_id_str = intent_uuid.to_string();
        outbox
            .enqueue_event(
                &mut tx,
                ctx,
                EventType::PaymentPaid,
                &intent_id_str,
                new_intent_version,
                outbox_payload_json,
            )
            .await
            .map_err(|e| DbError::Integration(e.to_string()))?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn get_order(
        &self,
        ctx: &TenantContext,
        order_id_str: &str,
    ) -> Result<OrderResponse, DbError> {
        let order_uuid = parse_uuid(order_id_str)?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let row = sqlx::query(
            "SELECT o.id, i.id AS intent_id, o.tenant_id, o.mode::text AS mode,
                    o.merchant_reference, o.amount_minor, o.currency::text AS currency,
                    o.status, i.status AS intent_status,
                    to_char(o.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at
             FROM app.orders o
             JOIN app.payment_intents i ON i.order_id = o.id AND i.tenant_id = o.tenant_id AND i.mode = o.mode
             WHERE o.id = $1",
        )
        .bind(order_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        tx.commit().await?;
        map_order_row(&row)
    }

    pub async fn get_payment(
        &self,
        ctx: &TenantContext,
        intent_id_str: &str,
    ) -> Result<OrderResponse, DbError> {
        let intent_uuid = parse_uuid(intent_id_str)?;
        let mut tx = begin_scoped_tx(&self.pool, ctx).await?;

        let row = sqlx::query(
            "SELECT o.id, i.id AS intent_id, o.tenant_id, o.mode::text AS mode,
                    o.merchant_reference, o.amount_minor, o.currency::text AS currency,
                    o.status, i.status AS intent_status,
                    to_char(o.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at
             FROM app.payment_intents i
             JOIN app.orders o ON o.id = i.order_id AND o.tenant_id = i.tenant_id AND o.mode = i.mode
             WHERE i.id = $1",
        )
        .bind(intent_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        tx.commit().await?;
        map_order_row(&row)
    }
}

async fn reserve_or_get_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode: &str,
    route: &str,
    key: &str,
    request_hash: &str,
) -> Result<Option<String>, DbError> {
    sqlx::query(
        "INSERT INTO app.idempotency_keys (tenant_id, mode, operation_route, idempotency_key, request_hash, status)
         VALUES ($1, $2::app.environment_mode, $3, $4, $5, 'IN_PROGRESS')
         ON CONFLICT (tenant_id, mode, operation_route, idempotency_key) DO NOTHING",
    )
    .bind(tenant_uuid)
    .bind(mode)
    .bind(route)
    .bind(key)
    .bind(request_hash)
    .execute(&mut **tx)
    .await?;

    let row = sqlx::query(
        "SELECT request_hash, status, response_body
         FROM app.idempotency_keys
         WHERE operation_route = $1 AND idempotency_key = $2
         FOR UPDATE",
    )
    .bind(route)
    .bind(key)
    .fetch_one(&mut **tx)
    .await?;

    let stored_hash: String = row.try_get("request_hash")?;
    if stored_hash != request_hash {
        return Err(DbError::IdempotencyConflict);
    }

    let status: String = row.try_get("status")?;
    if status == "COMPLETED" {
        let body: Option<String> = row.try_get("response_body")?;
        return Ok(Some(body.unwrap_or_default()));
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
async fn complete_idempotency(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode: &str,
    route: &str,
    key: &str,
    resource_id: Uuid,
    operation_id: Option<Uuid>,
    status_code: i32,
    response_body: &str,
) -> Result<(), DbError> {
    sqlx::query(
        "UPDATE app.idempotency_keys
         SET status = 'COMPLETED', resource_id = $1, operation_id = $2,
             response_status = $3, response_body = $4
         WHERE tenant_id = $5 AND mode = $6::app.environment_mode
           AND operation_route = $7 AND idempotency_key = $8
           AND status = 'IN_PROGRESS'",
    )
    .bind(resource_id)
    .bind(operation_id)
    .bind(status_code)
    .bind(response_body)
    .bind(tenant_uuid)
    .bind(mode)
    .bind(route)
    .bind(key)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_transition(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode: &str,
    entity_type: &str,
    entity_id: Uuid,
    from_state: Option<&str>,
    to_state: &str,
    expected_version: i64,
    reason: &str,
) -> Result<(), DbError> {
    sqlx::query(
        "INSERT INTO app.payment_transitions
         (tenant_id, mode, entity_type, entity_id, from_state, to_state, expected_version, actor_type, actor_id, reason)
         VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6, $7, 'api', NULL, $8)",
    )
    .bind(tenant_uuid)
    .bind(mode)
    .bind(entity_type)
    .bind(entity_id)
    .bind(from_state)
    .bind(to_state)
    .bind(expected_version)
    .bind(reason)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn map_order_row(row: &sqlx::postgres::PgRow) -> Result<OrderResponse, DbError> {
    let amount_minor: i64 = row.try_get("amount_minor")?;
    let currency_raw: String = row.try_get("currency")?;
    let currency = currency_raw
        .trim()
        .parse::<Currency>()
        .map_err(|e| DbError::Unexpected(e.to_string()))?;
    let money =
        Money::new(amount_minor, currency).map_err(|e| DbError::Unexpected(e.to_string()))?;

    Ok(OrderResponse {
        id: row.try_get::<Uuid, _>("id")?.to_string(),
        intent_id: row.try_get::<Uuid, _>("intent_id")?.to_string(),
        tenant_id: row.try_get::<Uuid, _>("tenant_id")?.to_string(),
        mode: row.try_get("mode")?,
        merchant_reference: row.try_get("merchant_reference")?,
        amount_minor: money.to_digit_string(),
        currency: money.currency().code().to_owned(),
        status: row.try_get("status")?,
        intent_status: row.try_get("intent_status")?,
        created_at: row.try_get("created_at")?,
    })
}

pub(crate) fn parse_uuid(s: &str) -> Result<Uuid, DbError> {
    Uuid::parse_str(s).map_err(|_| DbError::InvalidId(s.to_owned()))
}

pub(crate) fn parse_intent_status(s: &str) -> Result<IntentStatus, DbError> {
    match s {
        "UNPAID" => Ok(IntentStatus::Unpaid),
        "PROCESSING" => Ok(IntentStatus::Processing),
        "ACTION_REQUIRED" => Ok(IntentStatus::ActionRequired),
        "FAILED" => Ok(IntentStatus::Failed),
        "PAID" => Ok(IntentStatus::Paid),
        other => Err(DbError::InvalidState(other.to_owned())),
    }
}

pub(crate) const fn intent_status_str(s: IntentStatus) -> &'static str {
    match s {
        IntentStatus::Unpaid => "UNPAID",
        IntentStatus::Processing => "PROCESSING",
        IntentStatus::ActionRequired => "ACTION_REQUIRED",
        IntentStatus::Failed => "FAILED",
        IntentStatus::Paid => "PAID",
    }
}

pub(crate) fn parse_attempt_status(s: &str) -> Result<AttemptStatus, DbError> {
    match s {
        "CREATED" => Ok(AttemptStatus::Created),
        "DISPATCHED" => Ok(AttemptStatus::Dispatched),
        "PENDING" => Ok(AttemptStatus::Pending),
        "UNKNOWN" => Ok(AttemptStatus::Unknown),
        "FAILED" => Ok(AttemptStatus::Failed),
        "SUCCEEDED" => Ok(AttemptStatus::Succeeded),
        other => Err(DbError::InvalidState(other.to_owned())),
    }
}

pub(crate) const fn attempt_status_str(s: AttemptStatus) -> &'static str {
    match s {
        AttemptStatus::Created => "CREATED",
        AttemptStatus::Dispatched => "DISPATCHED",
        AttemptStatus::Pending => "PENDING",
        AttemptStatus::Unknown => "UNKNOWN",
        AttemptStatus::Failed => "FAILED",
        AttemptStatus::Succeeded => "SUCCEEDED",
    }
}

pub(crate) fn encode_hex_32(bytes: &[u8; 32]) -> String {
    to_hex_32(bytes)
}

fn to_hex_32(bytes: &[u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for b in bytes {
        use core::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}
