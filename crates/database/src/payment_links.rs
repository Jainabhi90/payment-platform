//! SQLx repository for fixed-amount payment links & transactional last-slot reservations
//! (`LNK-01` – `LNK-02`). Internal policy-neutral persistence only.

use std::str::FromStr;

use domain::{
    Currency, Money, PaymentLinkId, PaymentLinkReservationId, PaymentLinkReservationStatus,
    PaymentLinkStatus, TenantContext, ensure_link_reservable, transition_reservation_status,
    validate_link_creation,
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
        validate_link_creation(&cmd.reference_code, cmd.amount, cmd.max_verified_payments)
            .map_err(|e| DbError::InvalidState(e.to_string()))?;
        if cmd.expires_in_seconds <= 0 {
            return Err(DbError::InvalidState(
                "payment link expires_in_seconds must be > 0".to_owned(),
            ));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let mode_str = ctx.mode().as_str();

        let row = sqlx::query(
            "INSERT INTO app.payment_links
                (tenant_id, mode, reference_code, amount_minor, currency, max_verified_payments, expires_at)
             VALUES ($1, $2::app.environment_mode, $3, $4, $5::app.currency_code, $6, now() + make_interval(secs => $7::double precision))
             RETURNING id, reference_code, amount_minor, currency::text AS currency,
                       max_verified_payments, verified_paid_count, active_reserved_count,
                       status, (now() >= expires_at) AS is_expired",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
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
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let link_uuid = Uuid::from_bytes(*link_id.as_uuid().as_bytes());
        let mode_str = ctx.mode().as_str();

        let row = sqlx::query(
            "SELECT id, reference_code, amount_minor, currency::text AS currency,
                    max_verified_payments, verified_paid_count, active_reserved_count,
                    status, (now() >= expires_at) AS is_expired
             FROM app.payment_links
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .bind(mode_str)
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
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let link_uuid = Uuid::from_bytes(*link_id.as_uuid().as_bytes());
        let mode_str = ctx.mode().as_str();

        let row = sqlx::query(
            "UPDATE app.payment_links
             SET status = 'REVOKED',
                 revoked_at = COALESCE(revoked_at, now())
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode
             RETURNING id, reference_code, amount_minor, currency::text AS currency,
                       max_verified_payments, verified_paid_count, active_reserved_count,
                       status, (now() >= expires_at) AS is_expired",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(DbError::NotFound)?;

        decode_link_row(&row)
    }

    /// Transactionally reserves one slot on a fixed-amount link under row lock (`FOR UPDATE`),
    /// enforcing idempotent replay and server-owned amount/currency.
    pub async fn reserve_slot_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        link_id: PaymentLinkId,
        idempotency_key: &str,
        request_hash: &str,
    ) -> Result<ReserveLinkSlotResult, DbError> {
        if idempotency_key.trim().is_empty() || request_hash.trim().is_empty() {
            return Err(DbError::InvalidState(
                "idempotency_key and request_hash must not be blank".to_owned(),
            ));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let link_uuid = Uuid::from_bytes(*link_id.as_uuid().as_bytes());
        let mode_str = ctx.mode().as_str();

        // Lock parent link row first to serialize concurrent reservations & slot resolutions.
        let link_row = sqlx::query(
            "SELECT id, reference_code, amount_minor, currency::text AS currency,
                    max_verified_payments, verified_paid_count, active_reserved_count,
                    status, (now() >= expires_at) AS is_expired
             FROM app.payment_links
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode
             FOR UPDATE",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(DbError::NotFound)?;
        let link = decode_link_row(&link_row)?;

        // Check scoped idempotency before consuming a new slot.
        if let Some(existing_row) = sqlx::query(
            "SELECT id, link_id, idempotency_key, request_hash, amount_minor,
                    currency::text AS currency, status
             FROM app.payment_link_reservations
             WHERE tenant_id = $1 AND mode = $2::app.environment_mode
               AND link_id = $3 AND idempotency_key = $4",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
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

        ensure_link_reservable(
            link.status,
            link.is_expired,
            link.max_verified_payments,
            link.verified_paid_count,
            link.active_reserved_count,
        )
        .map_err(|e| DbError::InvalidState(e.to_string()))?;

        sqlx::query(
            "UPDATE app.payment_links
             SET active_reserved_count = active_reserved_count + 1
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .bind(mode_str)
        .execute(&mut **tx)
        .await?;

        let inserted = sqlx::query(
            "INSERT INTO app.payment_link_reservations
                (tenant_id, mode, link_id, idempotency_key, request_hash, amount_minor, currency, status)
             VALUES ($1, $2::app.environment_mode, $3, $4, $5, $6, $7::app.currency_code, 'RESERVED')
             RETURNING id, link_id, idempotency_key, request_hash, amount_minor,
                       currency::text AS currency, status",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(link_uuid)
        .bind(idempotency_key)
        .bind(request_hash)
        .bind(link.amount.amount_minor())
        .bind(link.amount.currency().to_string())
        .fetch_one(&mut **tx)
        .await?;

        Ok(ReserveLinkSlotResult::Reserved(decode_reservation_row(
            &inserted,
        )?))
    }

    /// Transitions a reservation to `UNKNOWN_HELD`, retaining its slot in `active_reserved_count`.
    pub async fn mark_reservation_unknown_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        reservation_id: PaymentLinkReservationId,
    ) -> Result<PaymentLinkReservationRecord, DbError> {
        self.transition_reservation_in_tx(
            tx,
            ctx,
            reservation_id,
            PaymentLinkReservationStatus::UnknownHeld,
        )
        .await
    }

    /// Confirms a reserved/UNKNOWN_HELD slot as `VERIFIED_PAID`, moving 1 slot from
    /// `active_reserved_count` to `verified_paid_count`.
    pub async fn confirm_reservation_paid_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        reservation_id: PaymentLinkReservationId,
    ) -> Result<PaymentLinkReservationRecord, DbError> {
        self.transition_reservation_in_tx(
            tx,
            ctx,
            reservation_id,
            PaymentLinkReservationStatus::VerifiedPaid,
        )
        .await
    }

    /// Releases a reserved/UNKNOWN_HELD slot on definitive no-credit failure (`RELEASED_FAILED`).
    pub async fn release_reservation_failed_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        reservation_id: PaymentLinkReservationId,
    ) -> Result<PaymentLinkReservationRecord, DbError> {
        self.transition_reservation_in_tx(
            tx,
            ctx,
            reservation_id,
            PaymentLinkReservationStatus::ReleasedFailed,
        )
        .await
    }

    async fn transition_reservation_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &TenantContext,
        reservation_id: PaymentLinkReservationId,
        target: PaymentLinkReservationStatus,
    ) -> Result<PaymentLinkReservationRecord, DbError> {
        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let res_uuid = Uuid::from_bytes(*reservation_id.as_uuid().as_bytes());
        let mode_str = ctx.mode().as_str();

        // Lookup link_id first, then lock parent payment_links BEFORE reservation to match lock order.
        let link_uuid: Uuid = sqlx::query_scalar(
            "SELECT link_id FROM app.payment_link_reservations
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
        )
        .bind(res_uuid)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(DbError::NotFound)?;

        sqlx::query(
            "SELECT id FROM app.payment_links
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode
             FOR UPDATE",
        )
        .bind(link_uuid)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_one(&mut **tx)
        .await?;

        let res_row = sqlx::query(
            "SELECT id, link_id, idempotency_key, request_hash, amount_minor,
                    currency::text AS currency, status
             FROM app.payment_link_reservations
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode
             FOR UPDATE",
        )
        .bind(res_uuid)
        .bind(tenant_uuid)
        .bind(mode_str)
        .fetch_one(&mut **tx)
        .await?;

        let current = decode_reservation_row(&res_row)?;
        if current.status == target {
            return Ok(current);
        }
        let next = transition_reservation_status(current.status, target)
            .map_err(|e| DbError::InvalidState(e.to_string()))?;

        match (current.status.holds_slot(), next) {
            (true, PaymentLinkReservationStatus::VerifiedPaid) => {
                sqlx::query(
                    "UPDATE app.payment_links
                     SET active_reserved_count = active_reserved_count - 1,
                         verified_paid_count = verified_paid_count + 1
                     WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
                )
                .bind(link_uuid)
                .bind(tenant_uuid)
                .bind(mode_str)
                .execute(&mut **tx)
                .await?;
            }
            (true, PaymentLinkReservationStatus::ReleasedFailed) => {
                sqlx::query(
                    "UPDATE app.payment_links
                     SET active_reserved_count = active_reserved_count - 1
                     WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode",
                )
                .bind(link_uuid)
                .bind(tenant_uuid)
                .bind(mode_str)
                .execute(&mut **tx)
                .await?;
            }
            (true, PaymentLinkReservationStatus::UnknownHeld) => {
                // Slot stays held in active_reserved_count.
            }
            _ => {}
        }

        let updated = sqlx::query(
            "UPDATE app.payment_link_reservations
             SET status = $4
             WHERE id = $1 AND tenant_id = $2 AND mode = $3::app.environment_mode
             RETURNING id, link_id, idempotency_key, request_hash, amount_minor,
                       currency::text AS currency, status",
        )
        .bind(res_uuid)
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(next.as_str())
        .fetch_one(&mut **tx)
        .await?;

        decode_reservation_row(&updated)
    }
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
