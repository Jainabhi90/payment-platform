use core::fmt;
use core::future::Future;

use contracts::{
    AttemptResponse, CreateAttemptRequest, CreateOrderRequest, ErrorCode, ErrorEnvelope,
    FieldError, OrderResponse,
};
use database::{DbError, IdempotentOutcome, PaymentRepository};
use domain::{Currency, Money, TenantContext};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppError {
    Validation {
        message: String,
        fields: Vec<FieldError>,
    },
    Unauthorized(String),
    NotFound,
    IdempotencyConflict,
    OperationInProgress,
    Internal(String),
}

impl AppError {
    pub fn to_http_parts(&self, request_id: &str) -> (u16, ErrorEnvelope) {
        match self {
            Self::Validation { message, fields } => {
                let mut env = ErrorEnvelope::new(
                    ErrorCode::ValidationError,
                    message.clone(),
                    request_id,
                    None,
                );
                env.error.field_errors = fields.clone();
                (400, env)
            }
            Self::Unauthorized(msg) => (
                401,
                ErrorEnvelope::new(ErrorCode::InvalidCredential, msg.clone(), request_id, None),
            ),
            Self::NotFound => (
                404,
                ErrorEnvelope::new(
                    ErrorCode::ResourceNotFound,
                    "resource not found",
                    request_id,
                    None,
                ),
            ),
            Self::IdempotencyConflict => (
                409,
                ErrorEnvelope::new(
                    ErrorCode::IdempotencyConflict,
                    "idempotency key reused with a different request payload",
                    request_id,
                    None,
                ),
            ),
            Self::OperationInProgress => (
                409,
                ErrorEnvelope::new(
                    ErrorCode::OperationInProgress,
                    "an active or resolved payment operation already exists for this intent",
                    request_id,
                    None,
                ),
            ),
            Self::Internal(_) => (
                500,
                ErrorEnvelope::new(
                    ErrorCode::TemporarilyUnavailable,
                    "internal processing error",
                    request_id,
                    None,
                ),
            ),
        }
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation { message, .. } => write!(f, "validation: {message}"),
            Self::Unauthorized(m) => write!(f, "unauthorized: {m}"),
            Self::NotFound => f.write_str("not found"),
            Self::IdempotencyConflict => f.write_str("idempotency conflict"),
            Self::OperationInProgress => f.write_str("operation in progress"),
            Self::Internal(m) => write!(f, "internal: {m}"),
        }
    }
}

impl std::error::Error for AppError {}

impl From<DbError> for AppError {
    fn from(err: DbError) -> Self {
        match err {
            DbError::NotFound => Self::NotFound,
            DbError::IdempotencyConflict => Self::IdempotencyConflict,
            DbError::OperationInProgress => Self::OperationInProgress,
            DbError::DuplicateMerchantReference => Self::IdempotencyConflict,
            DbError::InvalidState(m) => Self::Validation {
                message: m,
                fields: Vec::new(),
            },
            DbError::Unexpected(m) => Self::Internal(m),
        }
    }
}

/// Authentication seam (`K-001` will provide the production credential verifier).
/// Implementations must derive `TenantContext` from verified credentials only.
pub trait AuthResolver: Send + Sync {
    fn resolve_bearer(
        &self,
        bearer_token: &str,
    ) -> impl Future<Output = Result<TenantContext, AppError>> + Send;
}

#[derive(Clone)]
pub struct PaymentCoreService {
    repo: PaymentRepository,
}

impl PaymentCoreService {
    pub fn new(repo: PaymentRepository) -> Self {
        Self { repo }
    }

    pub async fn create_order<F>(
        &self,
        ctx: &TenantContext,
        idempotency_key: &str,
        req: &CreateOrderRequest,
        serialize_response: F,
    ) -> Result<IdempotentOutcome<OrderResponse>, AppError>
    where
        F: FnOnce(&OrderResponse) -> Result<String, DbError>,
    {
        validate_idempotency_key(idempotency_key)?;
        let merchant_ref = req.merchant_reference.trim();
        if merchant_ref.is_empty() || merchant_ref.len() > 128 {
            return Err(AppError::Validation {
                message: "invalid merchant_reference".to_owned(),
                fields: vec![FieldError {
                    field: "merchant_reference".to_owned(),
                    message: "must be 1..=128 non-blank characters".to_owned(),
                }],
            });
        }

        let currency = req
            .currency
            .parse::<Currency>()
            .map_err(|e| AppError::Validation {
                message: e.to_string(),
                fields: vec![FieldError {
                    field: "currency".to_owned(),
                    message: e.to_string(),
                }],
            })?;

        let amount = Money::from_digit_str(&req.amount_minor, currency).map_err(|e| {
            AppError::Validation {
                message: e.to_string(),
                fields: vec![FieldError {
                    field: "amount_minor".to_owned(),
                    message: e.to_string(),
                }],
            }
        })?;

        if amount.amount_minor() == 0 {
            return Err(AppError::Validation {
                message: "amount_minor must be positive".to_owned(),
                fields: vec![FieldError {
                    field: "amount_minor".to_owned(),
                    message: "must be greater than 0".to_owned(),
                }],
            });
        }

        let hash_input = format!(
            "order|{}|{}|{}",
            merchant_ref,
            amount.to_digit_string(),
            currency.code()
        );
        let req_hash = canonical_hash_hex(&hash_input);

        self.repo
            .create_order(
                ctx,
                idempotency_key,
                &req_hash,
                merchant_ref,
                amount,
                serialize_response,
            )
            .await
            .map_err(AppError::from)
    }

    pub async fn prepare_attempt<F>(
        &self,
        ctx: &TenantContext,
        intent_id: &str,
        idempotency_key: &str,
        req: &CreateAttemptRequest,
        serialize_response: F,
    ) -> Result<IdempotentOutcome<AttemptResponse>, AppError>
    where
        F: FnOnce(&AttemptResponse) -> Result<String, DbError>,
    {
        validate_idempotency_key(idempotency_key)?;
        let hash_input = format!("attempt|{}|{}", intent_id, req.rail.as_str());
        let req_hash = canonical_hash_hex(&hash_input);

        // V0 deterministic single fake provider identity until multi-provider A-101.
        let provider_key = "fake_bank_upi_v1";

        self.repo
            .prepare_attempt(
                ctx,
                intent_id,
                idempotency_key,
                &req_hash,
                req.rail,
                provider_key,
                serialize_response,
            )
            .await
            .map_err(AppError::from)
    }

    pub async fn get_order(
        &self,
        ctx: &TenantContext,
        order_id: &str,
    ) -> Result<OrderResponse, AppError> {
        self.repo
            .get_order(ctx, order_id)
            .await
            .map_err(AppError::from)
    }

    pub async fn get_payment(
        &self,
        ctx: &TenantContext,
        intent_id: &str,
    ) -> Result<OrderResponse, AppError> {
        self.repo
            .get_payment(ctx, intent_id)
            .await
            .map_err(AppError::from)
    }
}

fn validate_idempotency_key(key: &str) -> Result<(), AppError> {
    if key.trim().is_empty() || key.len() > 128 {
        return Err(AppError::Validation {
            message: "Idempotency-Key header is required (1..=128 chars)".to_owned(),
            fields: vec![FieldError {
                field: "Idempotency-Key".to_owned(),
                message: "required non-blank header".to_owned(),
            }],
        });
    }
    Ok(())
}

/// Pure-Rust deterministic 128-bit FNV-1a canonical request digest (32 hex chars).
pub fn canonical_hash_hex(input: &str) -> String {
    let mut hash: u128 = 0x6c62272e07bb0142_62b821756295c58d;
    let prime: u128 = 0x0000000001000000_000000000000013b;
    for &b in input.as_bytes() {
        hash ^= u128::from(b);
        hash = hash.wrapping_mul(prime);
    }
    format!("{hash:032x}")
}
