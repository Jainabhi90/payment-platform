use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use domain::{Currency, Money};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::Sha256;
use uuid::Uuid;

use crate::store::{Store, StoreError, Transfer};

const TIME: &str = "x-fake-bank-timestamp";
const SIGNATURE: &str = "x-fake-bank-signature";
const KEY_ID: &str = "x-fake-bank-key-id";
const SOURCE: &str = "fake-bank-local";
const SKEW_SECONDS: u64 = 300;
type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Scope {
    pub tenant_id: Uuid,
    pub provider: String,
    pub account_id: Uuid,
    pub mode: String,
}

#[derive(Clone)]
pub(crate) struct Config {
    pub scope: Scope,
    pub debit_account: Uuid,
    pub key_id: String,
    pub request_key: [u8; 32],
    pub inquiry_key: [u8; 32],
}

#[derive(Clone)]
struct App<S> {
    config: Config,
    store: S,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Initiate {
    scope: Scope,
    operation_id: Uuid,
    attempt_id: Uuid,
    order_id: Uuid,
    order_reference: String,
    amount_minor: String,
    currency: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Inquiry {
    scope: Scope,
    operation_id: Uuid,
}

#[derive(Serialize)]
struct Acknowledged {
    operation_id: Uuid,
    outcome: &'static str,
}

#[derive(Serialize)]
struct Evidence<'a> {
    scope: &'a Scope,
    source: &'static str,
    key_id: &'a str,
    beneficiary: Uuid,
    operation_id: Uuid,
    attempt_id: Uuid,
    order_id: Uuid,
    order_reference: &'a str,
    amount_minor: String,
    currency: &'static str,
    provider_credit_id: Uuid,
    signed_at: u64,
    outcome: &'static str,
    is_final: bool,
}

#[derive(Debug)]
enum Failure {
    InvalidRequest,
    Authentication,
    Scope,
    Conflict,
    InsufficientFunds(Uuid),
    Unknown,
    Unavailable,
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        if let Self::InsufficientFunds(operation_id) = self {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(serde_json::json!({
                    "code": "insufficient_funds",
                    "operation_id": operation_id,
                    "outcome": "failed",
                    "is_final": true,
                    "definitive_no_credit": true
                })),
            )
                .into_response();
        }
        let (status, code) = match self {
            Self::InvalidRequest => (StatusCode::BAD_REQUEST, "invalid_request"),
            Self::Authentication => (StatusCode::UNAUTHORIZED, "authentication_failed"),
            Self::Scope => (StatusCode::FORBIDDEN, "scope_mismatch"),
            Self::Conflict => (StatusCode::CONFLICT, "idempotency_conflict"),
            Self::InsufficientFunds(_) => unreachable!(),
            Self::Unknown => (StatusCode::NOT_FOUND, "operation_unknown"),
            Self::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "outcome_unavailable"),
        };
        (
            status,
            Json(serde_json::json!({ "code": code, "is_final": false })),
        )
            .into_response()
    }
}

impl From<StoreError> for Failure {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Conflict => Self::Conflict,
            StoreError::InsufficientFunds => Self::Unavailable,
            StoreError::Unavailable => Self::Unavailable,
        }
    }
}

pub(crate) fn router<S: Store>(config: Config, store: S) -> Router {
    Router::new()
        .route("/sandbox/v1/transfers", post(initiate::<S>))
        .route("/sandbox/v1/transfers/inquiry", post(inquire::<S>))
        .layer(DefaultBodyLimit::max(4096))
        .with_state(App { config, store })
}

async fn initiate<S: Store>(
    State(app): State<App<S>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Acknowledged>, Failure> {
    let request: Initiate = authenticate(&app.config, &headers, &body, now()?)?;
    check_scope(&app.config, &request.scope)?;
    if [request.operation_id, request.attempt_id, request.order_id]
        .iter()
        .any(Uuid::is_nil)
        || !valid_text(&request.order_reference)
        || request.currency != "INR"
        || header_text(&headers, "idempotency-key")
            != Some(request.operation_id.to_string().as_str())
    {
        return Err(Failure::InvalidRequest);
    }
    let amount = Money::from_digit_str(&request.amount_minor, Currency::Inr)
        .ok()
        .filter(|money| !money.is_zero())
        .ok_or(Failure::InvalidRequest)?;
    let transfer = Transfer {
        operation_id: request.operation_id,
        attempt_id: request.attempt_id,
        order_id: request.order_id,
        order_reference: request.order_reference,
        amount_minor: amount.amount_minor(),
    };
    app.store
        .initiate(&app.config.scope, app.config.debit_account, &transfer)
        .await
        .map_err(|err| match err {
            StoreError::InsufficientFunds => Failure::InsufficientFunds(transfer.operation_id),
            other => Failure::from(other),
        })?;
    Ok(Json(Acknowledged {
        operation_id: transfer.operation_id,
        outcome: "accepted",
    }))
}

async fn inquire<S: Store>(
    State(app): State<App<S>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, Failure> {
    let request: Inquiry = authenticate(&app.config, &headers, &body, now()?)?;
    check_scope(&app.config, &request.scope)?;
    if request.operation_id.is_nil() {
        return Err(Failure::InvalidRequest);
    }
    let committed = app
        .store
        .inquire(
            &app.config.scope,
            app.config.debit_account,
            request.operation_id,
        )
        .await?
        .ok_or(Failure::Unknown)?;
    let signed_at = now()?;
    let evidence = Evidence {
        scope: &app.config.scope,
        source: SOURCE,
        key_id: &app.config.key_id,
        beneficiary: app.config.scope.account_id,
        operation_id: committed.transfer.operation_id,
        attempt_id: committed.transfer.attempt_id,
        order_id: committed.transfer.order_id,
        order_reference: &committed.transfer.order_reference,
        amount_minor: committed.transfer.amount_minor.to_string(),
        currency: "INR",
        provider_credit_id: committed.credit_id,
        signed_at,
        outcome: "succeeded",
        is_final: true,
    };
    let body = serde_json::to_vec(&evidence).map_err(|_| Failure::Unavailable)?;
    let time = signed_at.to_string();
    let signature = encode_hex(
        &mac(&app.config.inquiry_key, &time, &body)?
            .finalize()
            .into_bytes(),
    );
    let mut response = ([(header::CONTENT_TYPE, "application/json")], body).into_response();
    for (name, value) in [
        (TIME, time.as_str()),
        (SIGNATURE, signature.as_str()),
        (KEY_ID, &app.config.key_id),
    ] {
        response.headers_mut().insert(
            name,
            HeaderValue::from_str(value).map_err(|_| Failure::Unavailable)?,
        );
    }
    Ok(response)
}

fn authenticate<T: DeserializeOwned>(
    config: &Config,
    headers: &HeaderMap,
    body: &[u8],
    clock: u64,
) -> Result<T, Failure> {
    let time = header_text(headers, TIME).ok_or(Failure::Authentication)?;
    let timestamp = time.parse::<u64>().map_err(|_| Failure::Authentication)?;
    let signature = header_text(headers, SIGNATURE)
        .and_then(parse_key)
        .ok_or(Failure::Authentication)?;
    if time != timestamp.to_string()
        || clock.abs_diff(timestamp) > SKEW_SECONDS
        || mac(&config.request_key, time, body)?
            .verify_slice(&signature)
            .is_err()
    {
        return Err(Failure::Authentication);
    }
    serde_json::from_slice(body).map_err(|_| Failure::InvalidRequest)
}

fn check_scope(config: &Config, scope: &Scope) -> Result<(), Failure> {
    if scope != &config.scope || scope.mode != "test" {
        return Err(Failure::Scope);
    }
    Ok(())
}

fn header_text<'a>(headers: &'a HeaderMap, name: &'static str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn mac(key: &[u8; 32], time: &str, body: &[u8]) -> Result<HmacSha256, Failure> {
    let mut mac = HmacSha256::new_from_slice(key).map_err(|_| Failure::Unavailable)?;
    mac.update(time.as_bytes());
    mac.update(b".");
    mac.update(body);
    Ok(mac)
}

fn now() -> Result<u64, Failure> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|time| time.as_secs())
        .map_err(|_| Failure::Unavailable)
}

pub(crate) fn valid_text(value: &str) -> bool {
    !value.is_empty() && value.len() <= 100 && value.bytes().all(|byte| byte.is_ascii_graphic())
}

pub(crate) fn parse_id(value: &str) -> Option<Uuid> {
    value.parse::<Uuid>().ok().filter(|id| !id.is_nil())
}

pub(crate) fn parse_key(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut key = [0; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(key)
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 15)]));
    }
    encoded
}

#[cfg(test)]
mod tests;
