use contracts::EventType;
use domain::{PortError, TenantContext};
use sqlx::types::Uuid;
use sqlx::{Postgres, Row, Transaction};

use crate::{DbError, OutboxEnqueuerPort};

/// Claimed outbox event leased to a worker with a fencing `lease_token`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedOutboxEvent {
    pub id: Uuid,
    pub event_type: String,
    pub aggregate_id: String,
    pub aggregate_version: i64,
    pub payload_json: String,
    pub lease_token: i64,
    pub attempt_count: i32,
}

/// Policy-neutral PostgreSQL implementation of `OutboxEnqueuerPort` and fenced lease/claim helpers.
#[derive(Debug, Clone, Default)]
pub struct SqlxOutboxRepository;

impl SqlxOutboxRepository {
    pub fn new() -> Self {
        Self
    }

    /// Claims the next due `PENDING` or expired `LEASED` outbox event for `(tenant_id, mode)`
    /// using `FOR UPDATE SKIP LOCKED` and increments `lease_token`.
    pub async fn claim_next_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        worker_id: &str,
        lease_secs: f64,
    ) -> Result<Option<ClaimedOutboxEvent>, DbError> {
        if worker_id.trim().is_empty() {
            return Err(DbError::InvalidState(
                "outbox worker_id must not be blank".to_owned(),
            ));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let mode_str = ctx.mode().as_str();

        let candidate: Option<Uuid> = sqlx::query_scalar(
            "SELECT id
             FROM app.outbox_events
             WHERE tenant_id = $1
               AND mode = $2
               AND (
                 (status = 'PENDING' AND next_attempt_at <= now())
                 OR (status = 'LEASED' AND lease_expires_at <= now())
               )
             ORDER BY created_at, id
             FOR UPDATE SKIP LOCKED
             LIMIT 1",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_optional(&mut **tx)
        .await?;

        let Some(outbox_id) = candidate else {
            return Ok(None);
        };

        let row = sqlx::query(
            "UPDATE app.outbox_events
             SET status = 'LEASED',
                 lease_token = lease_token + 1,
                 leased_by = $3,
                 lease_expires_at = now() + make_interval(secs => $4),
                 attempt_count = attempt_count + 1
             WHERE id = $1
               AND tenant_id = $2
             RETURNING id, event_type, aggregate_id, aggregate_version, payload_json, lease_token, attempt_count",
        )
        .bind(outbox_id)
        .bind(tenant_uuid)
        .bind(worker_id)
        .bind(lease_secs)
        .fetch_one(&mut **tx)
        .await?;

        Ok(Some(ClaimedOutboxEvent {
            id: row.get("id"),
            event_type: row.get("event_type"),
            aggregate_id: row.get("aggregate_id"),
            aggregate_version: row.get("aggregate_version"),
            payload_json: row.get("payload_json"),
            lease_token: row.get("lease_token"),
            attempt_count: row.get("attempt_count"),
        }))
    }

    /// Fenced transition from `LEASED` -> `DISPATCHED`. Returns `false` if the lease token or
    /// worker ownership is stale or the event was already dispatched.
    pub async fn mark_dispatched_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        outbox_id: Uuid,
        expected_lease_token: i64,
        worker_id: &str,
    ) -> Result<bool, DbError> {
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let mode_str = ctx.mode().as_str();

        let updated: Option<Uuid> = sqlx::query_scalar(
            "UPDATE app.outbox_events
             SET status = 'DISPATCHED',
                 dispatched_at = now()
             WHERE id = $1
               AND tenant_id = $2
               AND mode = $3
               AND status = 'LEASED'
               AND lease_token = $4
               AND leased_by = $5
             RETURNING id",
        )
        .bind(outbox_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(expected_lease_token)
        .bind(worker_id)
        .fetch_optional(&mut **tx)
        .await?;

        Ok(updated.is_some())
    }

    /// Fenced retry or `DEAD_LETTER` transition when a worker fails to deliver a leased event.
    #[allow(clippy::too_many_arguments)]
    pub async fn reschedule_retry_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        outbox_id: Uuid,
        expected_lease_token: i64,
        worker_id: &str,
        retry_delay_secs: f64,
        max_attempts: i32,
        error_msg: &str,
    ) -> Result<bool, DbError> {
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let mode_str = ctx.mode().as_str();

        let updated: Option<Uuid> = sqlx::query_scalar(
            "UPDATE app.outbox_events
             SET status = CASE WHEN attempt_count >= $6 THEN 'DEAD_LETTER' ELSE 'PENDING' END,
                 next_attempt_at = now() + make_interval(secs => $7),
                 leased_by = NULL,
                 lease_expires_at = NULL,
                 last_error = $8
             WHERE id = $1
               AND tenant_id = $2
               AND mode = $3
               AND status = 'LEASED'
               AND lease_token = $4
               AND leased_by = $5
             RETURNING id",
        )
        .bind(outbox_id)
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(expected_lease_token)
        .bind(worker_id)
        .bind(max_attempts)
        .bind(retry_delay_secs)
        .bind(error_msg)
        .fetch_optional(&mut **tx)
        .await?;

        Ok(updated.is_some())
    }
}

fn event_type_str(event_type: EventType) -> &'static str {
    match event_type {
        EventType::PaymentProcessing => "payment.processing",
        EventType::PaymentPaid => "payment.paid",
        EventType::PaymentFailed => "payment.failed",
        EventType::PaymentReviewOpened => "payment.review_opened",
        EventType::RefundUpdated => "refund.updated",
        EventType::SettlementUpdated => "settlement.updated",
        EventType::ReconCaseUpdated => "recon.case_updated",
    }
}

impl OutboxEnqueuerPort<Transaction<'static, Postgres>> for SqlxOutboxRepository {
    async fn enqueue_event<'a>(
        &'a self,
        tx: &'a mut Transaction<'static, Postgres>,
        ctx: &'a TenantContext,
        event_type: EventType,
        aggregate_id: &'a str,
        aggregate_version: i64,
        payload_json: &'a str,
    ) -> Result<(), PortError> {
        if aggregate_id.trim().is_empty() {
            return Err(PortError::Validation(
                "outbox aggregate_id must not be blank".to_owned(),
            ));
        }
        if aggregate_version < 1 {
            return Err(PortError::Validation(
                "outbox aggregate_version must be >= 1".to_owned(),
            ));
        }
        if payload_json.trim().is_empty() {
            return Err(PortError::Validation(
                "outbox payload_json must not be blank".to_owned(),
            ));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let mode_str = ctx.mode().as_str();
        let event_type_s = event_type_str(event_type);

        let inserted: Option<Uuid> = sqlx::query_scalar(
            "INSERT INTO app.outbox_events
               (tenant_id, mode, event_type, aggregate_id, aggregate_version, payload_json)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (tenant_id, mode, event_type, aggregate_id, aggregate_version) DO NOTHING
             RETURNING id",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(event_type_s)
        .bind(aggregate_id)
        .bind(aggregate_version)
        .bind(payload_json)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| PortError::Internal(e.to_string()))?;

        if inserted.is_some() {
            return Ok(());
        }

        let existing_payload: String = sqlx::query_scalar(
            "SELECT payload_json
             FROM app.outbox_events
             WHERE tenant_id = $1
               AND mode = $2
               AND event_type = $3
               AND aggregate_id = $4
               AND aggregate_version = $5",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(event_type_s)
        .bind(aggregate_id)
        .bind(aggregate_version)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| PortError::Internal(e.to_string()))?;

        if existing_payload != payload_json {
            return Err(PortError::Conflict(
                "conflicting outbox payload for same aggregate version".to_owned(),
            ));
        }

        Ok(())
    }
}
