//! Focused HTTP tests for `FakeBankHttpAdapter` and `FakeBankInquiryAuthenticator` (`ADP-01`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use domain::payment::evidence::{
    AuthenticationFailed, ExpectedInquiry, InquiryAuthenticator, InquiryObservation,
    InquiryTimePolicy, PaymentIdentity, verify_inquiry,
};
use domain::{
    AttemptId, EnvironmentMode, EvidenceNamespace, InitiatePaymentCmd, InquirePaymentQuery, Money,
    NormalizedOutcome, OperationId, OrderId, PortError, ProviderPort, TenantContext, TenantId,
    Uuid as DomainUuid,
};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use worker::{
    FakeBankAdapterConfig, FakeBankHttpAdapter, FakeBankInquiryAuthenticator,
    SignedInquiryTransport,
};

type HmacSha256 = Hmac<Sha256>;

fn hmac_hex(key: &[u8; 32], ts: &str, body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(key).expect("hmac");
    mac.update(ts.as_bytes());
    mac.update(b".");
    mac.update(body);
    let bytes = mac.finalize().into_bytes();
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 15)]));
    }
    out
}

#[test]
fn non_loopback_base_url_is_rejected_fail_closed() {
    let mut cfg = FakeBankAdapterConfig {
        base_url: "https://example.com".to_owned(),
        provider_key: "fake-one".to_owned(),
        account_id: DomainUuid::from_bytes([2; 16]),
        key_id: "k1".to_owned(),
        request_key: [11; 32],
        inquiry_key: [22; 32],
        request_timeout: Duration::from_secs(2),
    };
    assert!(matches!(
        FakeBankHttpAdapter::new(cfg.clone()),
        Err(PortError::Validation(_))
    ));
    cfg.base_url = "http://10.0.0.1:8090".to_owned();
    assert!(matches!(
        FakeBankHttpAdapter::new(cfg.clone()),
        Err(PortError::Validation(_))
    ));
    cfg.base_url = "http://localhost:8090".to_owned();
    assert!(matches!(
        FakeBankHttpAdapter::new(cfg.clone()),
        Err(PortError::Validation(_))
    ));
    cfg.base_url = "http://127.0.0.1:8090".to_owned();
    let cfg_dbg = format!("{cfg:?}");
    assert!(cfg_dbg.contains("[REDACTED]"));
    assert!(!cfg_dbg.contains("11, 11"));
    assert!(FakeBankHttpAdapter::new(cfg).is_ok());

    let auth = FakeBankInquiryAuthenticator {
        inquiry_key: [22; 32],
    };
    let auth_dbg = format!("{auth:?}");
    assert!(auth_dbg.contains("[REDACTED]"));
    assert!(!auth_dbg.contains("22, 22"));
}

#[tokio::test]
async fn fake_bank_adapter_handles_pending_nonfinal_422_conflict_and_signed_inquiry() {
    let tenant_id = TenantId::from_bytes([0x11; 16]);
    let account_id = DomainUuid::from_bytes([0x22; 16]);
    let order_id = OrderId::from_bytes([0x33; 16]);
    let attempt_id = AttemptId::from_bytes([0x44; 16]);
    let operation_id = OperationId::from_bytes([0x55; 16]);
    let credit_id = DomainUuid::from_bytes([0x66; 16]);
    let request_key = [11_u8; 32];
    let inquiry_key = [22_u8; 32];

    let mode_status = Arc::new(AtomicU16::new(200));
    let mode_srv = Arc::clone(&mode_status);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let status_code = mode_srv.load(Ordering::SeqCst);
            let (req, req_body) = read_http_request(&mut sock).await;
            let is_inquiry = req.starts_with("POST /sandbox/v1/transfers/inquiry ");

            // Verify incoming HMAC signature using request_key.
            let ts_hdr = req
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("x-fake-bank-timestamp:"))
                .and_then(|l| l.split_once(':'))
                .map(|(_, v)| v.trim().to_owned())
                .unwrap_or_default();
            let sig_hdr = req
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("x-fake-bank-signature:"))
                .and_then(|l| l.split_once(':'))
                .map(|(_, v)| v.trim().to_owned())
                .unwrap_or_default();
            assert_eq!(sig_hdr, hmac_hex(&request_key, &ts_hdr, &req_body));

            if is_inquiry {
                if status_code == 999 {
                    // Chunked oversize response without Content-Length.
                    let big = "A".repeat(20_000);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nx-fake-bank-timestamp: 1\r\nx-fake-bank-signature: {}\r\nx-fake-bank-key-id: k-test\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
                        "0".repeat(64),
                        big.len(),
                        big
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    continue;
                }
                if status_code != 200 {
                    let resp_body = r#"{"code":"operation_unknown","is_final":false}"#;
                    let resp = format!(
                        "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    continue;
                }
                let now_ts = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("time")
                    .as_secs();
                let resp_body = format!(
                    "{{\"scope\":{{\"tenant_id\":\"{}\",\"provider\":\"fake-one\",\"account_id\":\"{}\",\"mode\":\"test\"}},\"source\":\"fake-bank-local\",\"key_id\":\"k-test\",\"beneficiary\":\"{}\",\"operation_id\":\"{}\",\"attempt_id\":\"{}\",\"order_id\":\"{}\",\"order_reference\":\"ord-1\",\"amount_minor\":\"15000\",\"currency\":\"INR\",\"provider_credit_id\":\"{}\",\"signed_at\":{},\"outcome\":\"succeeded\",\"is_final\":true}}",
                    tenant_id.as_uuid(),
                    account_id,
                    account_id,
                    operation_id.as_uuid(),
                    attempt_id.as_uuid(),
                    order_id.as_uuid(),
                    credit_id,
                    now_ts
                );
                let ts_s = now_ts.to_string();
                let sig = hmac_hex(&inquiry_key, &ts_s, resp_body.as_bytes());
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nx-fake-bank-timestamp: {ts_s}\r\nx-fake-bank-signature: {sig}\r\nx-fake-bank-key-id: k-test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            } else {
                if status_code == 999 {
                    let big = "B".repeat(20_000);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
                        big.len(),
                        big
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    continue;
                }
                let (status_line, resp_body) = match status_code {
                    200 => (
                        "200 OK",
                        format!(
                            "{{\"operation_id\":\"{}\",\"outcome\":\"accepted\"}}",
                            operation_id.as_uuid()
                        ),
                    ),
                    422 => (
                        "422 Unprocessable Entity",
                        r#"{"code":"insufficient_funds","is_final":false}"#.to_owned(),
                    ),
                    409 => (
                        "409 Conflict",
                        r#"{"code":"idempotency_conflict","is_final":false}"#.to_owned(),
                    ),
                    _ => (
                        "503 Service Unavailable",
                        r#"{"code":"outcome_unavailable","is_final":false}"#.to_owned(),
                    ),
                };
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    });

    let adapter = FakeBankHttpAdapter::new(FakeBankAdapterConfig {
        base_url: format!("http://127.0.0.1:{}", addr.port()),
        provider_key: "fake-one".to_owned(),
        account_id,
        key_id: "k-test".to_owned(),
        request_key,
        inquiry_key,
        request_timeout: Duration::from_secs(2),
    })
    .expect("adapter");

    let ctx = TenantContext::new(tenant_id, EnvironmentMode::Test);
    let cmd = InitiatePaymentCmd {
        tenant: ctx,
        order_id,
        attempt_id,
        operation_id,
        idempotency_key: operation_id.to_string(),
        amount: Money::inr(15_000).expect("15000"),
        order_ref: "ord-1".to_owned(),
        timeout_ms: 2_000,
    };

    // 1. 200 accepted -> Pending, is_final: false.
    let init_ok = adapter
        .initiate_payment(cmd.clone())
        .await
        .expect("init 200");
    assert_eq!(init_ok.outcome, NormalizedOutcome::Pending);
    assert!(!init_ok.is_final);

    // 2. 422 insufficient_funds -> non-final TemporarilyUnavailable (no finality from unsigned 422).
    mode_status.store(422, Ordering::SeqCst);
    assert!(matches!(
        adapter.initiate_payment(cmd.clone()).await,
        Err(PortError::TemporarilyUnavailable(_))
    ));

    // 3. 409 conflict & 503 unavailable.
    mode_status.store(409, Ordering::SeqCst);
    assert!(matches!(
        adapter.initiate_payment(cmd.clone()).await,
        Err(PortError::Conflict(_))
    ));
    mode_status.store(503, Ordering::SeqCst);
    assert!(matches!(
        adapter.initiate_payment(cmd.clone()).await,
        Err(PortError::TemporarilyUnavailable(_))
    ));

    // 4. Inquiry 404 -> TemporarilyUnavailable; Inquiry 200 -> verified InquiryClaims.
    let inq_query = InquirePaymentQuery {
        tenant: ctx,
        attempt_id,
        operation_id,
        provider_ref: None,
    };
    mode_status.store(404, Ordering::SeqCst);
    assert!(matches!(
        adapter.fetch_signed_inquiry(inq_query.clone()).await,
        Err(PortError::TemporarilyUnavailable(_))
    ));

    mode_status.store(200, Ordering::SeqCst);
    let signed = adapter
        .fetch_signed_inquiry(inq_query)
        .await
        .expect("signed inquiry bytes");

    let expected = ExpectedInquiry {
        payment: PaymentIdentity {
            tenant: ctx,
            operation_id,
            attempt_id,
            order_id,
            order_reference: "ord-1".to_owned(),
            beneficiary: account_id.to_string(),
        },
        namespace: EvidenceNamespace {
            provider: "fake-one".to_owned(),
            account_ref: account_id.to_string(),
            mode: EnvironmentMode::Test,
        },
        amount: Money::inr(15_000).expect("15000"),
        source: "fake-bank-local".to_owned(),
        key_id: "k-test".to_owned(),
    };

    let auth = FakeBankInquiryAuthenticator { inquiry_key };
    let claims = auth
        .authenticate(&expected, &signed)
        .expect("authenticated claims");
    assert_eq!(claims.evidence.outcome, NormalizedOutcome::Succeeded);
    assert!(claims.evidence.is_final);
    assert_eq!(claims.evidence.provider_credit_id, credit_id.to_string());

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let obs = verify_inquiry(
        &auth,
        &expected,
        InquiryTimePolicy {
            now: now_secs,
            max_age: 300,
            max_future_skew: 60,
        },
        &signed,
    )
    .expect("verify_inquiry round-trip");
    assert!(matches!(obs, InquiryObservation::Final(_)));

    // Tampered signed bytes must fail authentication.
    let mut tampered = signed.clone();
    let last = tampered.len() - 2;
    tampered[last] ^= 0x01;
    assert_eq!(
        auth.authenticate(&expected, &tampered),
        Err(AuthenticationFailed)
    );

    // Wrong inquiry_key must fail authentication.
    let wrong_auth = FakeBankInquiryAuthenticator {
        inquiry_key: [99; 32],
    };
    assert_eq!(
        wrong_auth.authenticate(&expected, &signed),
        Err(AuthenticationFailed)
    );

    // 5. Oversize chunked response without Content-Length stops reading and fails closed.
    mode_status.store(999, Ordering::SeqCst);
    assert!(matches!(
        adapter.initiate_payment(cmd).await,
        Err(PortError::TemporarilyUnavailable(_))
    ));
    let inq_oversize = InquirePaymentQuery {
        tenant: ctx,
        attempt_id,
        operation_id,
        provider_ref: None,
    };
    assert!(matches!(
        adapter.fetch_signed_inquiry(inq_oversize).await,
        Err(PortError::TemporarilyUnavailable(_))
    ));

    server.abort();
}

fn frame_signed_response(key: &[u8; 32], ts: &str, key_id: &str, raw_json: &str) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("hmac");
    mac.update(ts.as_bytes());
    mac.update(b".");
    mac.update(raw_json.as_bytes());
    let bytes = mac.finalize().into_bytes();
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut sig = String::with_capacity(64);
    for b in bytes {
        sig.push(char::from(HEX[usize::from(b >> 4)]));
        sig.push(char::from(HEX[usize::from(b & 15)]));
    }
    format!("{ts}\n{sig}\n{key_id}\n{raw_json}").into_bytes()
}

#[test]
fn strict_structural_inquiry_decoding_rejects_malformed_duplicate_unknown_and_spoofed_json() {
    let tenant_id = TenantId::from_bytes([1; 16]);
    let account_id = DomainUuid::from_bytes([2; 16]);
    let operation_id = OperationId::from_bytes([3; 16]);
    let attempt_id = AttemptId::from_bytes([4; 16]);
    let order_id = OrderId::from_bytes([5; 16]);
    let credit_id = DomainUuid::from_bytes([6; 16]);
    let inquiry_key = [88_u8; 32];
    let ts = "1798156800";

    let expected = ExpectedInquiry {
        payment: PaymentIdentity {
            tenant: TenantContext::new(tenant_id, EnvironmentMode::Test),
            operation_id,
            attempt_id,
            order_id,
            order_reference: "ord-strict".to_owned(),
            beneficiary: account_id.to_string(),
        },
        namespace: EvidenceNamespace {
            provider: "fake-one".to_owned(),
            account_ref: account_id.to_string(),
            mode: EnvironmentMode::Test,
        },
        amount: Money::inr(15_000).expect("15000"),
        source: "fake-bank-local".to_owned(),
        key_id: "k-test".to_owned(),
    };
    let auth = FakeBankInquiryAuthenticator { inquiry_key };

    let valid_json = format!(
        r#"{{"scope":{{"tenant_id":"{tenant_id}","provider":"fake-one","account_id":"{account_id}","mode":"test"}},"source":"fake-bank-local","key_id":"k-test","beneficiary":"{account_id}","operation_id":"{operation_id}","attempt_id":"{attempt_id}","order_id":"{order_id}","order_reference":"ord-strict","amount_minor":"15000","currency":"INR","provider_credit_id":"{credit_id}","signed_at":1798156800,"outcome":"succeeded","is_final":true}}"#,
    );
    let valid_framed = frame_signed_response(&inquiry_key, ts, "k-test", &valid_json);
    assert!(matches!(
        verify_inquiry(
            &auth,
            &expected,
            InquiryTimePolicy {
                now: 1798156805,
                max_age: 300,
                max_future_skew: 60,
            },
            &valid_framed,
        ),
        Ok(InquiryObservation::Final(_))
    ));

    // Unknown top-level field
    let unknown_top = valid_json.replacen(r#""is_final":true"#, r#""is_final":true,"extra":1"#, 1);
    assert_eq!(
        auth.authenticate(
            &expected,
            &frame_signed_response(&inquiry_key, ts, "k-test", &unknown_top)
        ),
        Err(AuthenticationFailed)
    );

    // Unknown nested scope field (spoofed field)
    let unknown_scope = valid_json.replacen(r#""mode":"test""#, r#""mode":"test","spoof":"x""#, 1);
    assert_eq!(
        auth.authenticate(
            &expected,
            &frame_signed_response(&inquiry_key, ts, "k-test", &unknown_scope)
        ),
        Err(AuthenticationFailed)
    );

    // Duplicate key
    let dup_key = valid_json.replacen(
        r#""outcome":"succeeded""#,
        r#""outcome":"failed","outcome":"succeeded""#,
        1,
    );
    assert_eq!(
        auth.authenticate(
            &expected,
            &frame_signed_response(&inquiry_key, ts, "k-test", &dup_key)
        ),
        Err(AuthenticationFailed)
    );

    // Missing field
    let missing_field = valid_json.replacen(r#","is_final":true"#, "", 1);
    assert_eq!(
        auth.authenticate(
            &expected,
            &frame_signed_response(&inquiry_key, ts, "k-test", &missing_field)
        ),
        Err(AuthenticationFailed)
    );

    // Wrong JSON types
    let wrong_types = [
        valid_json.replacen(
            r#""signed_at":1798156800"#,
            r#""signed_at":"1798156800""#,
            1,
        ),
        valid_json.replacen(r#""is_final":true"#, r#""is_final":"true""#, 1),
        valid_json.replacen(r#""amount_minor":"15000""#, r#""amount_minor":15000"#, 1),
    ];
    for bad in wrong_types {
        assert_eq!(
            auth.authenticate(
                &expected,
                &frame_signed_response(&inquiry_key, ts, "k-test", &bad)
            ),
            Err(AuthenticationFailed)
        );
    }

    // Wrong scoped tenant/mode/currency/amount/operation/provider/account
    let wrong_scope_or_money = [
        valid_json.replacen(
            &tenant_id.to_string(),
            &TenantId::from_bytes([99; 16]).to_string(),
            1,
        ),
        valid_json.replacen(r#""mode":"test""#, r#""mode":"live""#, 1),
        valid_json.replacen(r#""currency":"INR""#, r#""currency":"USD""#, 1),
        valid_json.replacen(r#""amount_minor":"15000""#, r#""amount_minor":"15001""#, 1),
        valid_json.replacen(r#""provider":"fake-one""#, r#""provider":"fake-two""#, 1),
        valid_json.replacen(
            &operation_id.to_string(),
            &OperationId::from_bytes([99; 16]).to_string(),
            1,
        ),
        "not-json-at-all".to_owned(),
    ];
    for bad in wrong_scope_or_money {
        assert_eq!(
            auth.authenticate(
                &expected,
                &frame_signed_response(&inquiry_key, ts, "k-test", &bad)
            ),
            Err(AuthenticationFailed)
        );
    }

    // Blank provider_credit_id, nested duplicate key in scope, and trailing JSON
    let extra_bad_payloads = [
        valid_json.replacen(&credit_id.to_string(), "   ", 1),
        valid_json.replacen(&credit_id.to_string(), "", 1),
        valid_json.replacen(
            &format!(r#""tenant_id":"{tenant_id}""#),
            &format!(r#""tenant_id":"{tenant_id}","tenant_id":"{tenant_id}""#),
            1,
        ),
        format!("{valid_json} {{\"trailing\":true}}"),
    ];
    for bad in extra_bad_payloads {
        assert_eq!(
            auth.authenticate(
                &expected,
                &frame_signed_response(&inquiry_key, ts, "k-test", &bad)
            ),
            Err(AuthenticationFailed)
        );
    }

    // Reject Live expected modes even when signed response is valid test-mode JSON:
    // (Live, Live), (Test, Live), and (Live, Test).
    for (tenant_mode, ns_mode) in [
        (EnvironmentMode::Live, EnvironmentMode::Live),
        (EnvironmentMode::Test, EnvironmentMode::Live),
        (EnvironmentMode::Live, EnvironmentMode::Test),
    ] {
        let mut live_expected = expected.clone();
        live_expected.payment.tenant = TenantContext::new(tenant_id, tenant_mode);
        live_expected.namespace.mode = ns_mode;
        assert_eq!(
            auth.authenticate(&live_expected, &valid_framed),
            Err(AuthenticationFailed)
        );
        assert!(
            verify_inquiry(
                &auth,
                &live_expected,
                InquiryTimePolicy {
                    now: 1798156805,
                    max_age: 300,
                    max_future_skew: 60,
                },
                &valid_framed,
            )
            .is_err()
        );
    }
}

async fn read_http_request(sock: &mut tokio::net::TcpStream) -> (String, Vec<u8>) {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0_u8; 1024];
    let header_end = loop {
        let n = sock.read(&mut tmp).await.unwrap_or(0);
        if n == 0 {
            return (String::from_utf8_lossy(&buf).into_owned(), Vec::new());
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let headers = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let content_len = headers
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("content-length:"))
        .and_then(|l| l.split_once(':'))
        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        let n = sock.read(&mut tmp).await.unwrap_or(0);
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body = buf[header_end..buf.len().min(header_end + content_len)].to_vec();
    (headers, body)
}

#[tokio::test]
async fn real_fake_bank_simulator_initiate_and_verified_inquiry_roundtrip() {
    let base_url = match std::env::var("FAKE_BANK_SIMULATOR_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("REQUIRE_FAKE_BANK_SIMULATOR").is_ok() => {
            panic!("FAKE_BANK_SIMULATOR_URL must be set when REQUIRE_FAKE_BANK_SIMULATOR is set");
        }
        Err(_) => {
            eprintln!(
                "FAKE_BANK_SIMULATOR_URL not set; skipping real fake-bank simulator round-trip"
            );
            return;
        }
    };

    let tenant_id: TenantId = std::env::var("FAKE_BANK_TENANT_ID")
        .expect("FAKE_BANK_TENANT_ID")
        .parse()
        .expect("tenant_id");
    let account_id: DomainUuid = std::env::var("FAKE_BANK_CREDIT_ACCOUNT")
        .expect("FAKE_BANK_CREDIT_ACCOUNT")
        .parse()
        .expect("credit_account");
    let provider = std::env::var("FAKE_BANK_PROVIDER").expect("FAKE_BANK_PROVIDER");
    let key_id = std::env::var("FAKE_BANK_KEY_ID").expect("FAKE_BANK_KEY_ID");
    let request_key = decode_hex32(&std::env::var("FAKE_BANK_REQUEST_KEY_HEX").expect("req key"));
    let inquiry_key = decode_hex32(&std::env::var("FAKE_BANK_INQUIRY_KEY_HEX").expect("inq key"));

    let adapter = FakeBankHttpAdapter::new(FakeBankAdapterConfig {
        base_url,
        provider_key: provider.clone(),
        account_id,
        key_id: key_id.clone(),
        request_key,
        inquiry_key,
        request_timeout: Duration::from_secs(3),
    })
    .expect("adapter");

    let ctx = TenantContext::new(tenant_id, EnvironmentMode::Test);
    let operation_id = OperationId::from_bytes([0x1a; 16]);
    let attempt_id = AttemptId::from_bytes([0x2b; 16]);
    let order_id = OrderId::from_bytes([0x3c; 16]);
    let amount = Money::inr(25_000).expect("25000");

    let cmd = InitiatePaymentCmd {
        tenant: ctx,
        order_id,
        order_ref: "sim-ord-1".to_owned(),
        attempt_id,
        operation_id,
        amount,
        idempotency_key: operation_id.to_string(),
        timeout_ms: 2_500,
    };
    let init_resp = adapter.initiate_payment(cmd).await.expect("real initiate");
    assert_eq!(init_resp.outcome, NormalizedOutcome::Pending);
    assert!(!init_resp.is_final);
    assert_eq!(init_resp.raw_code.as_deref(), Some("accepted"));

    let signed = adapter
        .fetch_signed_inquiry(InquirePaymentQuery {
            tenant: ctx,
            attempt_id,
            operation_id,
            provider_ref: None,
        })
        .await
        .expect("real signed inquiry");

    let auth = FakeBankInquiryAuthenticator { inquiry_key };
    let expected = ExpectedInquiry {
        payment: PaymentIdentity {
            tenant: ctx,
            operation_id,
            attempt_id,
            order_id,
            order_reference: "sim-ord-1".to_owned(),
            beneficiary: account_id.to_string(),
        },
        namespace: EvidenceNamespace {
            provider,
            account_ref: account_id.to_string(),
            mode: EnvironmentMode::Test,
        },
        amount,
        source: "fake-bank-local".to_owned(),
        key_id,
    };
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let verified = verify_inquiry(
        &auth,
        &expected,
        InquiryTimePolicy {
            now: now_secs + 1,
            max_age: 300,
            max_future_skew: 60,
        },
        &signed,
    )
    .expect("real simulator verify_inquiry");
    assert!(matches!(verified, InquiryObservation::Final(_)));

    // Insufficient funds against real fake-bank simulator -> 422 non-final + inquiry 404 non-final.
    let over_op = OperationId::from_bytes([0x4d; 16]);
    let over_cmd = InitiatePaymentCmd {
        tenant: ctx,
        order_id: OrderId::from_bytes([0x5e; 16]),
        order_ref: "sim-ord-over".to_owned(),
        attempt_id: AttemptId::from_bytes([0x6f; 16]),
        operation_id: over_op,
        amount: Money::inr(999_999_900).expect("huge"),
        idempotency_key: over_op.to_string(),
        timeout_ms: 2_500,
    };
    assert!(matches!(
        adapter.initiate_payment(over_cmd).await,
        Err(PortError::TemporarilyUnavailable(_))
    ));
    assert!(matches!(
        adapter
            .fetch_signed_inquiry(InquirePaymentQuery {
                tenant: ctx,
                attempt_id: AttemptId::from_bytes([0x6f; 16]),
                operation_id: over_op,
                provider_ref: None,
            })
            .await,
        Err(PortError::TemporarilyUnavailable(_))
    ));
}

fn decode_hex32(hex: &str) -> [u8; 32] {
    assert_eq!(hex.len(), 64);
    let mut out = [0_u8; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).expect("hex byte");
    }
    out
}
