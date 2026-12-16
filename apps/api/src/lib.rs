use axum::{Json, Router, routing::get};
use serde::Serialize;

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct HealthResponse {
    pub status: &'static str,
    pub mode: &'static str,
}

/// Build the minimal F0 HTTP router (no payment endpoints yet).
pub fn app_router() -> Router {
    Router::new().route("/healthz", get(healthz))
}

async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        mode: "sandbox",
    })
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
