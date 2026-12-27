use std::{
    collections::{BTreeMap, HashMap},
    future::pending,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    extract::Request,
    middleware::{self, Next},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
};

use super::*;
use crate::store::Committed;

type FixtureRows = HashMap<Uuid, Transfer>;

#[derive(Clone)]
struct Fixture(Arc<Mutex<(FixtureRows, i64, i64)>>);

impl Store for Fixture {
    async fn initiate(&self, _: &Scope, _: Uuid, transfer: &Transfer) -> Result<(), StoreError> {
        let mut state = self.0.lock().unwrap();
        if let Some(previous) = state.0.get(&transfer.operation_id) {
            return if previous == transfer {
                Ok(())
            } else {
                Err(StoreError::Conflict)
            };
        }
        state.0.insert(transfer.operation_id, transfer.clone());
        state.1 -= transfer.amount_minor;
        state.2 += transfer.amount_minor;
        Ok(())
    }

    async fn inquire(
        &self,
        _: &Scope,
        _: Uuid,
        operation: Uuid,
    ) -> Result<Option<Committed>, StoreError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .0
            .get(&operation)
            .cloned()
            .map(|transfer| Committed {
                transfer,
                credit_id: Uuid::from_u128(101),
            }))
    }
}

fn config() -> Config {
    Config {
        scope: Scope {
            tenant_id: Uuid::from_u128(1),
            provider: "fake-one".into(),
            account_id: Uuid::from_u128(2),
            mode: "test".into(),
        },
        debit_account: Uuid::from_u128(3),
        key_id: "fixture-key".into(),
        request_key: [11; 32],
        inquiry_key: [22; 32],
    }
}

async fn request(
    address: SocketAddr,
    path: &str,
    body: &[u8],
    key: &[u8; 32],
    extra: &str,
) -> TcpStream {
    let time = now().unwrap().to_string();
    let signature = encode_hex(&mac(key, &time, body).unwrap().finalize().into_bytes());
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{TIME}: {time}\r\n{SIGNATURE}: {signature}\r\n{extra}\r\n",
        body.len()
    );
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    stream
}

async fn read(mut stream: TcpStream) -> (String, BTreeMap<String, String>, Vec<u8>) {
    let mut reply = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut reply))
        .await
        .unwrap()
        .unwrap();
    let boundary = reply
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .unwrap();
    let head = std::str::from_utf8(&reply[..boundary]).unwrap();
    let mut lines = head.split("\r\n");
    let status = lines.next().unwrap().to_owned();
    let headers = lines
        .map(|line| {
            let (name, value) = line.split_once(':').unwrap();
            (name.to_owned(), value.trim().to_owned())
        })
        .collect();
    (status, headers, reply[boundary + 4..].to_vec())
}

#[tokio::test]
async fn localhost_recovers_a_lost_response_without_a_second_virtual_movement() {
    let cfg = config();
    let fixture = Fixture(Arc::new(Mutex::new((HashMap::new(), 100, 0))));
    let committed = Arc::new(Notify::new());
    let gate = committed.clone();
    let routes = router(cfg.clone(), fixture.clone()).layer(middleware::from_fn(
        move |request: Request, next: Next| {
            let gate = gate.clone();
            async move {
                let drop_response = request.headers().contains_key("x-test-drop-response");
                let response = next.run(request).await;
                if drop_response && response.status() == StatusCode::OK {
                    gate.notify_one();
                    pending::<Response>().await
                } else {
                    response
                }
            }
        },
    ));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async { axum::serve(listener, routes).await.unwrap() });
    let operation = Uuid::from_u128(10);
    let attempt = Uuid::from_u128(11);
    let order = Uuid::from_u128(12);
    let mut transfer = json!({
        "scope": cfg.scope, "operation_id": operation, "attempt_id": attempt, "order_id": order,
        "order_reference": "sandbox-order", "amount_minor": "40", "currency": "INR",
    });
    let inquiry = json!({"scope": cfg.scope, "operation_id": operation});
    let idempotency = format!("Idempotency-Key: {operation}\r\n");
    let once = serde_json::to_vec(&transfer).unwrap();
    let get = serde_json::to_vec(&inquiry).unwrap();
    let init_path = "/sandbox/v1/transfers";
    let inquiry_path = "/sandbox/v1/transfers/inquiry";

    let (status, headers, body) =
        read(request(address, inquiry_path, &get, &cfg.request_key, "").await).await;
    assert!(status.contains(" 404 "));
    assert!(!headers.contains_key(SIGNATURE));
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["is_final"],
        false
    );

    let socket = request(
        address,
        init_path,
        &once,
        &cfg.request_key,
        &format!("{idempotency}x-test-drop-response: 1\r\n"),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), committed.notified())
        .await
        .unwrap();
    drop(socket);

    for _ in 0..2 {
        let (status, headers, body) =
            read(request(address, inquiry_path, &get, &cfg.request_key, "").await).await;
        assert!(status.contains(" 200 "));
        let time = &headers[TIME];
        let signature = parse_key(&headers[SIGNATURE]).unwrap();
        assert_eq!(headers[KEY_ID], cfg.key_id);
        mac(&cfg.inquiry_key, time, &body)
            .unwrap()
            .verify_slice(&signature)
            .unwrap();
        let mut altered = body.clone();
        altered.push(b' ');
        assert!(
            mac(&cfg.inquiry_key, time, &altered)
                .unwrap()
                .verify_slice(&signature)
                .is_err()
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({
                "scope": cfg.scope, "source": SOURCE, "key_id": cfg.key_id,
                "beneficiary": cfg.scope.account_id, "operation_id": operation, "attempt_id": attempt,
                "order_id": order, "order_reference": "sandbox-order", "amount_minor": "40",
                "currency": "INR", "provider_credit_id": Uuid::from_u128(101),
                "signed_at": time.parse::<u64>().unwrap(), "outcome": "succeeded", "is_final": true,
            })
        );
        let (status, headers, acknowledgment) =
            read(request(address, init_path, &once, &cfg.request_key, &idempotency).await).await;
        assert!(status.contains(" 200 "));
        assert!(!headers.contains_key(SIGNATURE));
        assert_eq!(
            serde_json::from_slice::<Value>(&acknowledgment).unwrap()["operation_id"],
            json!(operation)
        );
    }

    transfer["amount_minor"] = "41".into();
    let changed = serde_json::to_vec(&transfer).unwrap();
    let (status, _, _) =
        read(request(address, init_path, &changed, &cfg.request_key, &idempotency).await).await;
    assert!(status.contains(" 409 "));
    let (status, _, _) =
        read(request(address, init_path, &once, &[33; 32], &idempotency).await).await;
    assert!(status.contains(" 401 "));
    for (field, value) in [
        ("tenant_id", json!(Uuid::from_u128(99))),
        ("provider", json!("other")),
        ("account_id", json!(Uuid::from_u128(98))),
        ("mode", json!("live")),
    ] {
        let mut wrong = inquiry.clone();
        wrong["scope"][field] = value;
        let (status, _, _) = read(
            request(
                address,
                inquiry_path,
                &serde_json::to_vec(&wrong).unwrap(),
                &cfg.request_key,
                "",
            )
            .await,
        )
        .await;
        assert!(status.contains(" 403 "));
    }
    let (status, _, _) = read(request(address, init_path, &once, &cfg.request_key, "").await).await;
    assert!(status.contains(" 400 "));
    let state = fixture.0.lock().unwrap();
    assert_eq!((state.0.len(), state.1, state.2), (1, 60, 40));
    server.abort();
}

#[test]
fn incoming_signature_is_bound_to_raw_bytes_and_a_bounded_timestamp() {
    let cfg = config();
    let body =
        serde_json::to_vec(&json!({"scope": cfg.scope, "operation_id": Uuid::from_u128(10)}))
            .unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(TIME, HeaderValue::from_static("1000"));
    let signature = encode_hex(
        &mac(&cfg.request_key, "1000", &body)
            .unwrap()
            .finalize()
            .into_bytes(),
    );
    headers.insert(SIGNATURE, HeaderValue::from_str(&signature).unwrap());
    assert!(authenticate::<Inquiry>(&cfg, &headers, &body, 1300).is_ok());
    assert!(matches!(
        authenticate::<Inquiry>(&cfg, &headers, &body, 1301),
        Err(Failure::Authentication)
    ));
    assert!(matches!(
        authenticate::<Inquiry>(&cfg, &headers, &body, 699),
        Err(Failure::Authentication)
    ));
    let mut altered = body;
    altered.push(b' ');
    assert!(matches!(
        authenticate::<Inquiry>(&cfg, &headers, &altered, 1000),
        Err(Failure::Authentication)
    ));
}

fn require_fake_bank_db_url() -> Option<String> {
    let url = std::env::var("FAKE_BANK_TEST_DATABASE_URL")
        .or_else(|_| std::env::var("FAKE_BANK_DATABASE_URL"))
        .ok();
    match url {
        Some(u) => {
            let after_scheme = u
                .strip_prefix("postgres://")
                .or_else(|| u.strip_prefix("postgresql://"))
                .expect("FAKE_BANK_*_DATABASE_URL must use postgres:// or postgresql://");
            let authority = after_scheme
                .split_once('/')
                .map_or(after_scheme, |(a, _)| a);
            let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
            let host = host_port.split_once(':').map_or(host_port, |(h, _)| h);
            assert!(
                host == "127.0.0.1" || host == "localhost",
                "refusing non-localhost fake-bank DB host '{host}'"
            );
            Some(u)
        }
        None if std::env::var("CI").is_ok()
            || std::env::var("REQUIRE_DB_TESTS").is_ok()
            || std::env::var("REQUIRE_FAKE_BANK_DB_TESTS").is_ok() =>
        {
            panic!(
                "FAKE_BANK_TEST_DATABASE_URL or FAKE_BANK_DATABASE_URL must be set when CI/REQUIRE_DB_TESTS/REQUIRE_FAKE_BANK_DB_TESTS is enabled"
            );
        }
        None => {
            eprintln!("FAKE_BANK_*_DATABASE_URL not set; skipping postgres_http_acceptance");
            None
        }
    }
}

#[tokio::test]
async fn postgres_http_acceptance_and_fail_closed_guard() {
    let Some(db_url) = require_fake_bank_db_url() else {
        return;
    };
    let pool = sqlx::PgPool::connect(&db_url)
        .await
        .expect("connect fakebank_app disposable DB");

    let cfg = config();
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral localhost");
    let address = listener.local_addr().expect("local_addr");
    let server = tokio::spawn(async move {
        axum::serve(listener, router(cfg.clone(), pool))
            .await
            .unwrap();
    });

    let cfg = config();
    let operation = Uuid::from_u128(100);
    let init_path = "/sandbox/v1/transfers";
    let inquiry_path = "/sandbox/v1/transfers/inquiry";
    let idempotency = format!("Idempotency-Key: {operation}\r\n");

    // 1. Unknown operation inquiry returns 404 operation_unknown (is_final: false).
    let inquiry = json!({"scope": cfg.scope, "operation_id": operation});
    let inquiry_body = serde_json::to_vec(&inquiry).unwrap();
    let (status, _, body) =
        read(request(address, inquiry_path, &inquiry_body, &cfg.request_key, "").await).await;
    assert!(status.contains(" 404 "), "expected 404, got {status}");
    let unknown_json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(unknown_json["code"], "operation_unknown");
    assert_eq!(unknown_json["is_final"], false);

    // 2. Initiate 40 minor INR -> 200 accepted; identical retry -> 200 accepted.
    let mut transfer = json!({
        "scope": cfg.scope,
        "operation_id": operation,
        "attempt_id": Uuid::from_u128(11),
        "order_id": Uuid::from_u128(12),
        "order_reference": "pg-http-order",
        "amount_minor": "40",
        "currency": "INR"
    });
    let once = serde_json::to_vec(&transfer).unwrap();
    let (status, _, body) =
        read(request(address, init_path, &once, &cfg.request_key, &idempotency).await).await;
    assert!(status.contains(" 200 "), "expected 200, got {status}");
    let ack: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(ack["outcome"], "accepted");

    let (status, _, _) =
        read(request(address, init_path, &once, &cfg.request_key, &idempotency).await).await;
    assert!(status.contains(" 200 "), "expected 200 retry, got {status}");

    // 3. Conflicting retry -> 409 idempotency_conflict.
    transfer["amount_minor"] = "41".into();
    let changed = serde_json::to_vec(&transfer).unwrap();
    let (status, _, body) =
        read(request(address, init_path, &changed, &cfg.request_key, &idempotency).await).await;
    assert!(status.contains(" 409 "), "expected 409, got {status}");
    let conflict_json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(conflict_json["code"], "idempotency_conflict");
    assert_eq!(conflict_json["is_final"], false);

    // 4. Inquiry returns signed final evidence verifiable with inquiry_key.
    let (status, headers, body) =
        read(request(address, inquiry_path, &inquiry_body, &cfg.request_key, "").await).await;
    assert!(
        status.contains(" 200 "),
        "expected 200 inquiry, got {status}"
    );
    let ts = headers.get(TIME).expect("timestamp header");
    let sig = headers.get(SIGNATURE).expect("signature header");
    assert_eq!(headers.get(KEY_ID).map(String::as_str), Some("fixture-key"));
    let expected_sig = encode_hex(
        &mac(&cfg.inquiry_key, ts, &body)
            .unwrap()
            .finalize()
            .into_bytes(),
    );
    assert_eq!(sig, &expected_sig);

    let evidence: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(evidence["is_final"], true);
    assert_eq!(evidence["outcome"], "succeeded");
    assert_eq!(evidence["amount_minor"], "40");
    assert_eq!(evidence["currency"], "INR");
    assert_eq!(evidence["operation_id"], json!(operation));

    // 5. Over-balance transfer (61 > remaining 60) returns confirmed 422 insufficient_funds
    //    with definitive_no_credit: true and leaves inquiry unknown (no credit created).
    let op_over = Uuid::from_u128(101);
    let over_transfer = json!({
        "scope": cfg.scope,
        "operation_id": op_over,
        "attempt_id": Uuid::from_u128(21),
        "order_id": Uuid::from_u128(22),
        "order_reference": "pg-http-over",
        "amount_minor": "61",
        "currency": "INR"
    });
    let (status, _, body) = read(
        request(
            address,
            init_path,
            &serde_json::to_vec(&over_transfer).unwrap(),
            &cfg.request_key,
            &format!("Idempotency-Key: {op_over}\r\n"),
        )
        .await,
    )
    .await;
    assert!(
        status.contains(" 422 "),
        "expected 422 on confirmed insufficient funds, got {status}"
    );
    let insuff_json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(insuff_json["code"], "insufficient_funds");
    assert_eq!(insuff_json["operation_id"], json!(op_over));
    assert_eq!(insuff_json["outcome"], "failed");
    assert_eq!(insuff_json["is_final"], true);
    assert_eq!(insuff_json["definitive_no_credit"], true);

    let (inq_status, _, _) = read(
        request(
            address,
            inquiry_path,
            &serde_json::to_vec(&json!({"scope": cfg.scope, "operation_id": op_over})).unwrap(),
            &cfg.request_key,
            "",
        )
        .await,
    )
    .await;
    assert!(
        inq_status.contains(" 404 "),
        "expected 404 on rejected insufficient-funds operation, got {inq_status}"
    );

    // 6. Other non-balance DB check violations (debit == credit) remain 503 outcome_unavailable.
    let mut bad_cfg = cfg.clone();
    bad_cfg.debit_account = cfg.scope.account_id;
    let bad_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind bad_cfg");
    let bad_addr = bad_listener.local_addr().expect("bad local_addr");
    let bad_pool = sqlx::PgPool::connect(&db_url).await.expect("bad pool");
    let bad_server = tokio::spawn(async move {
        axum::serve(bad_listener, router(bad_cfg, bad_pool))
            .await
            .unwrap();
    });
    let op_self = Uuid::from_u128(102);
    let self_transfer = json!({
        "scope": cfg.scope,
        "operation_id": op_self,
        "attempt_id": Uuid::from_u128(23),
        "order_id": Uuid::from_u128(24),
        "order_reference": "pg-http-self",
        "amount_minor": "1",
        "currency": "INR"
    });
    let (status, _, body) = read(
        request(
            bad_addr,
            init_path,
            &serde_json::to_vec(&self_transfer).unwrap(),
            &cfg.request_key,
            &format!("Idempotency-Key: {op_self}\r\n"),
        )
        .await,
    )
    .await;
    assert!(
        status.contains(" 503 "),
        "expected 503 on non-balance check violation, got {status}"
    );
    let unavail_json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(unavail_json["code"], "outcome_unavailable");
    assert_eq!(unavail_json["is_final"], false);
    bad_server.abort();

    server.abort();
}
