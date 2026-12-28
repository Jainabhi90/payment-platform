use std::sync::Arc;

use application::{AppError, AuthResolver, PaymentCoreService};
use axum::extract::{Path, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use contracts::{CreateAttemptRequest, CreateOrderRequest, CreateRefundRequest, ErrorEnvelope};
use domain::TenantContext;
use serde::Serialize;

pub mod auth;
pub use auth::*;

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct HealthResponse {
    pub status: &'static str,
    pub mode: &'static str,
}

pub struct ApiState<A> {
    pub service: PaymentCoreService,
    pub auth: Arc<A>,
}

impl<A> Clone for ApiState<A> {
    fn clone(&self) -> Self {
        Self {
            service: self.service.clone(),
            auth: Arc::clone(&self.auth),
        }
    }
}

/// Build the minimal health-only router (used when no DB pool is attached).
pub fn app_router() -> Router {
    Router::new().route("/healthz", get(healthz))
}

/// Build the A-M2A payment core router with auth resolver and PostgreSQL service.
pub fn payment_router<A>(state: ApiState<A>) -> Router
where
    A: AuthResolver + Send + Sync + 'static,
{
    Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/orders", post(create_order::<A>))
        .route("/v1/orders/{id}", get(get_order::<A>))
        .route("/v1/payments/{id}/attempts", post(prepare_attempt::<A>))
        .route("/v1/payments/{id}", get(get_payment::<A>))
        .route("/v1/payments/{id}/refunds", post(create_refund::<A>))
        .route("/v1/refunds/{id}", get(get_refund::<A>))
        .with_state(state)
}

async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        mode: "sandbox",
    })
}

async fn create_order<A: AuthResolver>(
    State(state): State<ApiState<A>>,
    headers: HeaderMap,
    Json(req): Json<CreateOrderRequest>,
) -> Response {
    let req_id = extract_request_id(&headers);
    let ctx = match authenticate(&*state.auth, &headers).await {
        Ok(c) => c,
        Err(err) => return app_error_response(err, &req_id),
    };
    let idempotency_key = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    match state
        .service
        .create_order(&ctx, idempotency_key, &req)
        .await
    {
        Ok(outcome) => (
            StatusCode::CREATED,
            [(CONTENT_TYPE, "application/json")],
            outcome.raw_json,
        )
            .into_response(),
        Err(err) => app_error_response(err, &req_id),
    }
}

async fn get_order<A: AuthResolver>(
    State(state): State<ApiState<A>>,
    headers: HeaderMap,
    Path(order_id): Path<String>,
) -> Response {
    let req_id = extract_request_id(&headers);
    let ctx = match authenticate(&*state.auth, &headers).await {
        Ok(c) => c,
        Err(err) => return app_error_response(err, &req_id),
    };
    match state.service.get_order(&ctx, &order_id).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => app_error_response(err, &req_id),
    }
}

async fn prepare_attempt<A: AuthResolver>(
    State(state): State<ApiState<A>>,
    headers: HeaderMap,
    Path(intent_id): Path<String>,
    Json(req): Json<CreateAttemptRequest>,
) -> Response {
    let req_id = extract_request_id(&headers);
    let ctx = match authenticate(&*state.auth, &headers).await {
        Ok(c) => c,
        Err(err) => return app_error_response(err, &req_id),
    };
    let idempotency_key = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    match state
        .service
        .prepare_attempt(&ctx, &intent_id, idempotency_key, &req)
        .await
    {
        Ok(outcome) => (
            StatusCode::CREATED,
            [(CONTENT_TYPE, "application/json")],
            outcome.raw_json,
        )
            .into_response(),
        Err(err) => app_error_response(err, &req_id),
    }
}

async fn get_payment<A: AuthResolver>(
    State(state): State<ApiState<A>>,
    headers: HeaderMap,
    Path(intent_id): Path<String>,
) -> Response {
    let req_id = extract_request_id(&headers);
    let ctx = match authenticate(&*state.auth, &headers).await {
        Ok(c) => c,
        Err(err) => return app_error_response(err, &req_id),
    };
    match state.service.get_payment(&ctx, &intent_id).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => app_error_response(err, &req_id),
    }
}

async fn create_refund<A: AuthResolver>(
    State(state): State<ApiState<A>>,
    headers: HeaderMap,
    Path(intent_id): Path<String>,
    Json(req): Json<CreateRefundRequest>,
) -> Response {
    let req_id = extract_request_id(&headers);
    let ctx = match authenticate(&*state.auth, &headers).await {
        Ok(c) => c,
        Err(err) => return app_error_response(err, &req_id),
    };
    let idempotency_key = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    match state
        .service
        .create_refund(&ctx, &intent_id, idempotency_key, &req)
        .await
    {
        Ok(outcome) => (
            StatusCode::CREATED,
            [(CONTENT_TYPE, "application/json")],
            outcome.raw_json,
        )
            .into_response(),
        Err(err) => app_error_response(err, &req_id),
    }
}

async fn get_refund<A: AuthResolver>(
    State(state): State<ApiState<A>>,
    headers: HeaderMap,
    Path(refund_id): Path<String>,
) -> Response {
    let req_id = extract_request_id(&headers);
    let ctx = match authenticate(&*state.auth, &headers).await {
        Ok(c) => c,
        Err(err) => return app_error_response(err, &req_id),
    };
    match state.service.get_refund(&ctx, &refund_id).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(err) => app_error_response(err, &req_id),
    }
}

async fn authenticate<A: AuthResolver>(
    resolver: &A,
    headers: &HeaderMap,
) -> Result<TenantContext, AppError> {
    let raw = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| AppError::Unauthorized("missing authorization header".to_owned()))?;
    let token = raw
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| AppError::Unauthorized("invalid bearer token".to_owned()))?;
    resolver.resolve_bearer(token).await
}

fn extract_request_id(headers: &HeaderMap) -> String {
    headers
        .get("X-Request-Id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("req_unassigned")
        .to_owned()
}

fn app_error_response(err: AppError, request_id: &str) -> Response {
    let (status_u16, envelope): (u16, ErrorEnvelope) = err.to_http_parts(request_id);
    let status = StatusCode::from_u16(status_u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, Json(envelope)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct TestHealthResponse {
        status: String,
        mode: String,
    }

    #[tokio::test]
    async fn healthz_returns_ok() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");

        let server = tokio::spawn(async move {
            axum::serve(listener, app_router())
                .await
                .expect("serve api");
        });

        let resp = reqwest::get(format!("http://{addr}/healthz"))
            .await
            .expect("GET /healthz");
        assert_eq!(resp.status(), 200);

        let body: TestHealthResponse = resp.json().await.expect("parse json");
        assert_eq!(body.status, "ok");
        assert_eq!(body.mode, "sandbox");

        server.abort();
    }
}
