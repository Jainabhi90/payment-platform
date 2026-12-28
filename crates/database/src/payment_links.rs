//! SQLx repository for fixed-amount payment links & transactional last-slot reservations
//! (`LNK-01` – `LNK-02`, partial sandbox-only slice).
//!
//! Strictly restricted to `EnvironmentMode::Test`. Exposes link creation, retrieval,
//! monotonic revocation, idempotent slot reservation, and `RESERVED -> UNKNOWN_HELD`
//! retention. Terminal resolution (`VERIFIED_PAID` / `RELEASED_FAILED`) is deferred
//! until integration with authoritative payment/evidence verification.

use std::str::FromStr;

use domain::{
    Currency, EnvironmentMode, Money, PaymentLinkId, PaymentLinkReservationId,
    PaymentLinkReservationStatus, PaymentLinkStatus, TenantContext, ensure_link_reservable,
    transition_reservation_status, validate_link_creation,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Row, Transaction};

use crate::DbError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePaymentLinkCmd {
    pub reference_code: String,
    pub amount: Money,
    pub max_verified_payments: i32,
    pub expires_in_seconds: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaymentLinkRecord {
    pub id: PaymentLinkId,
    pub reference_code: String,
    pub amount: Money,
    pub max_verified_payments: i32,
    pub verified_paid_count: i32,
    pub active_reserved_count: i32,
    pub status: PaymentLinkStatus,
    pub is_expired: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaymentLinkReservationRecord {
    pub id: PaymentLinkReservationId,
    pub link_id: PaymentLinkId,
    pub idempotency_key: String,
    pub request_hash: String,
    pub amount: Money,
    pub status: PaymentLinkReservationStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReserveLinkSlotResult {
    Reserved(PaymentLinkReservationRecord),
    Replayed(PaymentLinkReservationRecord),
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SqlxPaymentLinkRepository;

impl SqlxPaymentLinkRepository {
    pub const fn new() -> Self {
        Self
    }

    pub async fn create_link_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        cmd: CreatePaymentLinkCmd,
    ) -> Result<PaymentLinkRecord, DbError> {
        ensure_test_mode(ctx)?;
        validate_link_creation(&cmd.reference_code, cmd.amount, cmd.max_verified_payments)
            .map_err(|e| DbError::InvalidState(e.to_string()))?;
        if cmd.expires_in_seconds <= 0 {
            return Err(DbError::InvalidState(
                "payment link expires_in_seconds must be > 0".to_owned(),
            ));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());

        let row = sqlx::query(
            "INSERT INTO app.payment_links
                (tenant_id, mode, reference_code, amount_minor, currency, max_verified_payments, expires_at)
             VALUES ($1, 'test'::app.environment_mode, $2, $3, $4::app.currency_code, $5, clock_timestamp() + make_interval(secs => $6::double precision))
             RETURNING id, reference_code, amount_minor, currency::text AS currency,
                       max_verified_payments, 0::integer AS verified_paid_count,
                       0::integer AS active_reserved_count,
                       status, (clock_timestamp() >= expires_at) AS is_expired",
        )
        .bind(tenant_uuid)
        .bind(cmd.reference_code.trim())
        .bind(cmd.amount.amount_minor())
        .bind(cmd.amount.currency().to_string())
        .bind(cmd.max_verified_payments)
        .bind(cmd.expires_in_seconds as f64)
        .fetch_one(&mut **tx)
        .await
        .map_err(map_link_sqlx_err)?;

        decode_link_row(&row)
    }

    pub async fn get_link_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        link_id: PaymentLinkId,
    ) -> Result<PaymentLinkRecord, DbError> {
        ensure_test_mode(ctx)?;
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let link_uuid = Uuid::from_bytes(*link_id.as_uuid().as_bytes());

        let row = sqlx::query(
            "SELECT l.id, l.reference_code, l.amount_minor, l.currency::text AS currency,
                    l.max_verified_payments,
                    COALESCE((SELECT count(*)::integer FROM app.payment_link_reservations r
                              WHERE r.link_id = l.id AND r.tenant_id = l.tenant_id AND r.mode = l.mode
                                AND r.status = 'VERIFIED_PAID'), 0) AS verified_paid_count,
                    COALESCE((SELECT count(*)::integer FROM app.payment_link_reservations r
                              WHERE r.link_id = l.id AND r.tenant_id = l.tenant_id AND r.mode = l.mode
                                AND r.status IN ('RESERVED', 'UNKNOWN_HELD')), 0) AS active_reserved_count,
                    l.status, (clock_timestamp() >= l.expires_at) AS is_expired
             FROM app.payment_links l
             WHERE l.id = $1 AND l.tenant_id = $2 AND l.mode = 'test'::app.environment_mode",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(DbError::NotFound)?;

        decode_link_row(&row)
    }

    pub async fn revoke_link_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        link_id: PaymentLinkId,
    ) -> Result<PaymentLinkRecord, DbError> {
        ensure_test_mode(ctx)?;
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let link_uuid = Uuid::from_bytes(*link_id.as_uuid().as_bytes());

        let updated: Option<Uuid> = sqlx::query_scalar(
            "UPDATE app.payment_links
             SET status = 'REVOKED',
                 revoked_at = COALESCE(revoked_at, clock_timestamp())
             WHERE id = $1 AND tenant_id = $2 AND mode = 'test'::app.environment_mode
             RETURNING id",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .fetch_optional(&mut **tx)
        .await?;

        if updated.is_none() {
            return Err(DbError::NotFound);
        }
        self.get_link_in_tx(tx, ctx, link_id).await
    }

    /// Transactionally reserves one slot on a fixed-amount link under row lock (`FOR UPDATE`),
    /// re-evaluating `clock_timestamp()` expiry after acquiring the lock and enforcing
    /// idempotent replay and server-owned amount/currency.
    ///
    /// Requires `READ COMMITTED` isolation (enforced fail-closed at the DB insertion boundary
    /// so derived slot counts always observe committed reservations after acquiring `FOR UPDATE`).
    pub async fn reserve_slot_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        link_id: PaymentLinkId,
        idempotency_key: &str,
        request_hash: &str,
    ) -> Result<ReserveLinkSlotResult, DbError> {
        ensure_test_mode(ctx)?;
        if idempotency_key.trim().is_empty() || request_hash.trim().is_empty() {
            return Err(DbError::InvalidState(
                "idempotency_key and request_hash must not be blank".to_owned(),
            ));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let link_uuid = Uuid::from_bytes(*link_id.as_uuid().as_bytes());

        // 1. Lock parent link row first so all concurrent reservations & wall-clock checks serialize.
        let link_meta = sqlx::query(
            "SELECT id, reference_code, amount_minor, currency::text AS currency,
                    max_verified_payments, status
             FROM app.payment_links
             WHERE id = $1 AND tenant_id = $2 AND mode = 'test'::app.environment_mode
             FOR UPDATE",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(DbError::NotFound)?;

        // 2. Check scoped idempotency before expiry/slot checks so prior reservations replay safely.
        if let Some(existing_row) = sqlx::query(
            "SELECT id, link_id, idempotency_key, request_hash, amount_minor,
                    currency::text AS currency, status
             FROM app.payment_link_reservations
             WHERE tenant_id = $1 AND mode = 'test'::app.environment_mode
               AND link_id = $2 AND idempotency_key = $3",
        )
        .bind(tenant_uuid)
        .bind(link_uuid)
        .bind(idempotency_key)
        .fetch_optional(&mut **tx)
        .await?
        {
            let existing = decode_reservation_row(&existing_row)?;
            if existing.request_hash != request_hash {
                return Err(DbError::IdempotencyConflict);
            }
            return Ok(ReserveLinkSlotResult::Replayed(existing));
        }

        // 3. Re-evaluate wall-clock expiry (clock_timestamp) and derived slot counts AFTER lock.
        let state_row = sqlx::query(
            "SELECT (clock_timestamp() >= expires_at) AS is_expired,
                    COALESCE((SELECT count(*)::integer FROM app.payment_link_reservations r
                              WHERE r.link_id = $1 AND r.tenant_id = $2 AND r.mode = 'test'::app.environment_mode
                                AND r.status = 'VERIFIED_PAID'), 0) AS verified_paid_count,
                    COALESCE((SELECT count(*)::integer FROM app.payment_link_reservations r
                              WHERE r.link_id = $1 AND r.tenant_id = $2 AND r.mode = 'test'::app.environment_mode
                                AND r.status IN ('RESERVED', 'UNKNOWN_HELD')), 0) AS active_reserved_count
             FROM app.payment_links
             WHERE id = $1 AND tenant_id = $2 AND mode = 'test'::app.environment_mode",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .fetch_one(&mut **tx)
        .await?;

        let amount_minor: i64 = link_meta.get("amount_minor");
        let currency_str: String = link_meta.get("currency");
        let currency = Currency::from_str(&currency_str)
            .map_err(|e| DbError::InvalidState(format!("invalid currency: {e}")))?;
        let amount = Money::new(amount_minor, currency)
            .map_err(|e| DbError::InvalidState(format!("invalid money: {e}")))?;
        let status = match link_meta.get::<String, _>("status").as_str() {
            "ACTIVE" => PaymentLinkStatus::Active,
            "REVOKED" => PaymentLinkStatus::Revoked,
            other => {
                return Err(DbError::InvalidState(format!(
                    "unknown link status: {other}"
                )));
            }
        };
        let max_verified_payments: i32 = link_meta.get("max_verified_payments");
        let is_expired: bool = state_row.get("is_expired");
        let verified_paid_count: i32 = state_row.get("verified_paid_count");
        let active_reserved_count: i32 = state_row.get("active_reserved_count");

        ensure_link_reservable(
            status,
            is_expired,
            max_verified_payments,
            verified_paid_count,
            active_reserved_count,
        )
        .map_err(|e| DbError::InvalidState(e.to_string()))?;

        let inserted = sqlx::query(
            "INSERT INTO app.payment_link_reservations
                (tenant_id, mode, link_id, idempotency_key, request_hash, amount_minor, currency, status)
             VALUES ($1, 'test'::app.environment_mode, $2, $3, $4, $5, $6::app.currency_code, 'RESERVED')
             RETURNING id, link_id, idempotency_key, request_hash, amount_minor,
                       currency::text AS currency, status",
        )
        .bind(tenant_uuid)
        .bind(link_uuid)
        .bind(idempotency_key)
        .bind(request_hash)
        .bind(amount.amount_minor())
        .bind(amount.currency().to_string())
        .fetch_one(&mut **tx)
        .await?;

        Ok(ReserveLinkSlotResult::Reserved(decode_reservation_row(
            &inserted,
        )?))
    }

    /// Transitions a reservation to `UNKNOWN_HELD`, retaining its slot fail-closed.
    pub async fn mark_reservation_unknown_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        reservation_id: PaymentLinkReservationId,
    ) -> Result<PaymentLinkReservationRecord, DbError> {
        ensure_test_mode(ctx)?;
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let res_uuid = Uuid::from_bytes(*reservation_id.as_uuid().as_bytes());

        let link_uuid: Uuid = sqlx::query_scalar(
            "SELECT link_id FROM app.payment_link_reservations
             WHERE id = $1 AND tenant_id = $2 AND mode = 'test'::app.environment_mode",
        )
        .bind(res_uuid)
        .bind(tenant_uuid)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(DbError::NotFound)?;

        sqlx::query(
            "SELECT id FROM app.payment_links
             WHERE id = $1 AND tenant_id = $2 AND mode = 'test'::app.environment_mode
             FOR UPDATE",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .fetch_one(&mut **tx)
        .await?;

        let res_row = sqlx::query(
            "SELECT id, link_id, idempotency_key, request_hash, amount_minor,
                    currency::text AS currency, status
             FROM app.payment_link_reservations
             WHERE id = $1 AND tenant_id = $2 AND mode = 'test'::app.environment_mode
             FOR UPDATE",
        )
        .bind(res_uuid)
        .bind(tenant_uuid)
        .fetch_one(&mut **tx)
        .await?;

        let current = decode_reservation_row(&res_row)?;
        if current.status == PaymentLinkReservationStatus::UnknownHeld {
            return Ok(current);
        }
        let next = transition_reservation_status(
            current.status,
            PaymentLinkReservationStatus::UnknownHeld,
        )
        .map_err(|e| DbError::InvalidState(e.to_string()))?;

        let updated = sqlx::query(
            "UPDATE app.payment_link_reservations
             SET status = $3
             WHERE id = $1 AND tenant_id = $2 AND mode = 'test'::app.environment_mode
             RETURNING id, link_id, idempotency_key, request_hash, amount_minor,
                       currency::text AS currency, status",
        )
        .bind(res_uuid)
        .bind(tenant_uuid)
        .bind(next.as_str())
        .fetch_one(&mut **tx)
        .await?;

        decode_reservation_row(&updated)
    }
}

fn ensure_test_mode(ctx: &TenantContext) -> Result<(), DbError> {
    if ctx.mode() != EnvironmentMode::Test {
        return Err(DbError::InvalidState(
            "payment links are sandbox-only (EnvironmentMode::Test)".to_owned(),
        ));
    }
    Ok(())
}

fn map_link_sqlx_err(err: sqlx::Error) -> DbError {
    if let Some(db_err) = err.as_database_error()
        && db_err.code().as_deref() == Some("23505")
        && db_err.constraint() == Some("payment_links_tenant_mode_ref_unique")
    {
        return DbError::DuplicateMerchantReference;
    }
    DbError::from(err)
}

fn decode_link_row(row: &sqlx::postgres::PgRow) -> Result<PaymentLinkRecord, DbError> {
    let id_uuid: Uuid = row.get("id");
    let amount_minor: i64 = row.get("amount_minor");
    let currency_str: String = row.get("currency");
    let currency = Currency::from_str(&currency_str)
        .map_err(|e| DbError::InvalidState(format!("invalid currency: {e}")))?;
    let amount = Money::new(amount_minor, currency)
        .map_err(|e| DbError::InvalidState(format!("invalid money: {e}")))?;
    let status = match row.get::<String, _>("status").as_str() {
        "ACTIVE" => PaymentLinkStatus::Active,
        "REVOKED" => PaymentLinkStatus::Revoked,
        other => {
            return Err(DbError::InvalidState(format!(
                "unknown link status: {other}"
            )));
        }
    };

    Ok(PaymentLinkRecord {
        id: PaymentLinkId::from_bytes(*id_uuid.as_bytes()),
        reference_code: row.get("reference_code"),
        amount,
        max_verified_payments: row.get("max_verified_payments"),
        verified_paid_count: row.get("verified_paid_count"),
        active_reserved_count: row.get("active_reserved_count"),
        status,
        is_expired: row.get("is_expired"),
    })
}

fn decode_reservation_row(
    row: &sqlx::postgres::PgRow,
) -> Result<PaymentLinkReservationRecord, DbError> {
    let id_uuid: Uuid = row.get("id");
    let link_uuid: Uuid = row.get("link_id");
    let amount_minor: i64 = row.get("amount_minor");
    let currency_str: String = row.get("currency");
    let currency = Currency::from_str(&currency_str)
        .map_err(|e| DbError::InvalidState(format!("invalid currency: {e}")))?;
    let amount = Money::new(amount_minor, currency)
        .map_err(|e| DbError::InvalidState(format!("invalid money: {e}")))?;
    let status = match row.get::<String, _>("status").as_str() {
        "RESERVED" => PaymentLinkReservationStatus::Reserved,
        "UNKNOWN_HELD" => PaymentLinkReservationStatus::UnknownHeld,
        "VERIFIED_PAID" => PaymentLinkReservationStatus::VerifiedPaid,
        "RELEASED_FAILED" => PaymentLinkReservationStatus::ReleasedFailed,
        other => {
            return Err(DbError::InvalidState(format!(
                "unknown reservation status: {other}"
            )));
        }
    };

    Ok(PaymentLinkReservationRecord {
        id: PaymentLinkReservationId::from_bytes(*id_uuid.as_bytes()),
        link_id: PaymentLinkId::from_bytes(*link_uuid.as_bytes()),
        idempotency_key: row.get("idempotency_key"),
        request_hash: row.get("request_hash"),
        amount,
        status,
    })
}
