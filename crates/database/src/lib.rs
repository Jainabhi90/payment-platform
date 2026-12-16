use core::fmt;
use std::time::Duration;

use contracts::{AttemptResponse, OrderResponse, PaymentRail};
use domain::{Currency, IntentStatus, Money, TenantContext};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::types::Uuid;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::str::FromStr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DbError {
    NotFound,
    IdempotencyConflict,
    OperationInProgress,
    DuplicateMerchantReference,
    InvalidState(String),
    Unexpected(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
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
            Self::InvalidState(msg) => write!(f, "invalid state transition: {msg}"),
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
            if constraint == "payment_attempts_one_active_per_intent_idx" {
                return Self::OperationInProgress;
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

#[derive(Debug, Clone)]
pub struct IdempotentOutcome<T> {
    pub replayed: bool,
    pub body: T,
    pub raw_json: String,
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

    /// Create an order + payment intent + initial transition atomically with idempotency.
    pub async fn create_order<F>(
        &self,
        ctx: &TenantContext,
        idempotency_key: &str,
        request_hash: &str,
        merchant_reference: &str,
        amount: Money,
        serialize_response: F,
    ) -> Result<IdempotentOutcome<OrderResponse>, DbError>
    where
        F: FnOnce(&OrderResponse) -> Result<String, DbError>,
    {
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
            return Ok(IdempotentOutcome {
                replayed: true,
                body: placeholder_order(),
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
            None,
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
            None,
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
        let raw_json = serialize_response(&resp)?;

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
        Ok(IdempotentOutcome {
            replayed: false,
            body: resp,
            raw_json,
        })
    }

    /// Persist a payment attempt and durable `operation_id` BEFORE external dispatch.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_attempt<F>(
        &self,
        ctx: &TenantContext,
        intent_id_str: &str,
        idempotency_key: &str,
        request_hash: &str,
        rail: PaymentRail,
        provider_key: &str,
        serialize_response: F,
    ) -> Result<IdempotentOutcome<AttemptResponse>, DbError>
    where
        F: FnOnce(&AttemptResponse) -> Result<String, DbError>,
    {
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
            return Ok(IdempotentOutcome {
                replayed: true,
                body: placeholder_attempt(),
                raw_json: existing_json,
            });
        }

        // Lock intent row to serialize concurrent attempt preparation.
        let intent_row = sqlx::query(
            "SELECT status, version
             FROM app.payment_intents
             WHERE id = $1
             FOR UPDATE",
        )
        .bind(intent_uuid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(DbError::NotFound)?;

        let current_status_str: String = intent_row.try_get("status")?;
        let current_version: i64 = intent_row.try_get("version")?;
        let current_status = parse_intent_status(&current_status_str)?;
        if !current_status.can_transition_to(IntentStatus::Processing) {
            return Err(DbError::OperationInProgress);
        }

        let attempt_row = sqlx::query(
            "INSERT INTO app.payment_attempts (tenant_id, mode, intent_id, operation_id, rail, provider_key, status)
             VALUES ($1, $2::app.environment_mode, $3, gen_random_uuid(), $4, $5, 'CREATED')
             RETURNING id, operation_id, to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created_at",
        )
        .bind(tenant_uuid)
        .bind(ctx.mode().as_str())
        .bind(intent_uuid)
        .bind(rail.as_str())
        .bind(provider_key)
        .fetch_one(&mut *tx)
        .await?;

        let attempt_id: Uuid = attempt_row.try_get("id")?;
        let operation_id: Uuid = attempt_row.try_get("operation_id")?;
        let created_at: String = attempt_row.try_get("created_at")?;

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
            None,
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
            None,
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
        let raw_json = serialize_response(&resp)?;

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
        Ok(IdempotentOutcome {
            replayed: false,
            body: resp,
            raw_json,
        })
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
           AND operation_route = $7 AND idempotency_key = $8",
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
async fn record_transition(
    tx: &mut Transaction<'_, Postgres>,
    tenant_uuid: Uuid,
    mode: &str,
    entity_type: &str,
    entity_id: Uuid,
    from_state: Option<&str>,
    to_state: &str,
    expected_version: i64,
    actor_id_str: Option<&str>,
    reason: &str,
) -> Result<(), DbError> {
    let actor_uuid = actor_id_str.and_then(|s| Uuid::parse_str(s).ok());
    sqlx::query(
        "INSERT INTO app.payment_transitions
         (tenant_id, mode, entity_type, entity_id, from_state, to_state, expected_version, actor_type, actor_id, reason)
         VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6, $7, 'api', $8, $9)",
    )
    .bind(tenant_uuid)
    .bind(mode)
    .bind(entity_type)
    .bind(entity_id)
    .bind(from_state)
    .bind(to_state)
    .bind(expected_version)
    .bind(actor_uuid)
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

fn parse_uuid(s: &str) -> Result<Uuid, DbError> {
    Uuid::parse_str(s).map_err(|_| DbError::NotFound)
}

fn parse_intent_status(s: &str) -> Result<IntentStatus, DbError> {
    match s {
        "UNPAID" => Ok(IntentStatus::Unpaid),
        "PROCESSING" => Ok(IntentStatus::Processing),
        "ACTION_REQUIRED" => Ok(IntentStatus::ActionRequired),
        "FAILED" => Ok(IntentStatus::Failed),
        "PAID" => Ok(IntentStatus::Paid),
        other => Err(DbError::InvalidState(other.to_owned())),
    }
}

fn placeholder_order() -> OrderResponse {
    OrderResponse {
        id: String::new(),
        intent_id: String::new(),
        tenant_id: String::new(),
        mode: String::new(),
        merchant_reference: String::new(),
        amount_minor: String::new(),
        currency: String::new(),
        status: String::new(),
        intent_status: String::new(),
        created_at: String::new(),
    }
}

fn placeholder_attempt() -> AttemptResponse {
    AttemptResponse {
        id: String::new(),
        intent_id: String::new(),
        operation_id: String::new(),
        mode: String::new(),
        status: String::new(),
        created_at: String::new(),
    }
}
