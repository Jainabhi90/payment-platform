//! Sandbox-only HTTP adapter for the standalone `fake-bank` simulator (`ADP-01`).
//!
//! Enforces explicit loopback-only base URLs, bounded timeouts with redirects disabled,
//! HMAC-SHA256 request signing, authenticated inquiry verification, and non-finality
//! for unsigned `422 insufficient_funds` and transport/503 errors.

use std::fmt;
use std::net::IpAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use domain::payment::evidence::{
    AuthenticationFailed, ExpectedInquiry, InquiryAuthenticator, InquiryClaims, PaymentIdentity,
};
use domain::{
    Currency, EnvironmentMode, EvidenceId, InitiatePaymentCmd, InitiateRefundCmd,
    InquirePaymentQuery, InquireRefundQuery, Money, NormalizedEvidence, NormalizedOutcome,
    NormalizedProviderResponse, PortError, ProviderCapabilities, ProviderPort, Uuid as DomainUuid,
};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::Client;
use reqwest::redirect::Policy;
use sha2::{Digest, Sha256};

use crate::SignedInquiryTransport;

const HEADER_TIMESTAMP: &str = "x-fake-bank-timestamp";
const HEADER_SIGNATURE: &str = "x-fake-bank-signature";
const HEADER_KEY_ID: &str = "x-fake-bank-key-id";
const DEFAULT_MAX_TIMEOUT_MS: u64 = 30_000;

const MAX_RESPONSE_BYTES: usize = 16_384;

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, PartialEq, Eq)]
pub struct FakeBankAdapterConfig {
    pub base_url: String,
    pub provider_key: String,
    pub account_id: DomainUuid,
    pub key_id: String,
    pub request_key: [u8; 32],
    pub inquiry_key: [u8; 32],
    pub request_timeout: Duration,
}

impl fmt::Debug for FakeBankAdapterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeBankAdapterConfig")
            .field("base_url", &self.base_url)
            .field("provider_key", &self.provider_key)
            .field("account_id", &self.account_id)
            .field("key_id", &self.key_id)
            .field("request_key", &"[REDACTED]")
            .field("inquiry_key", &"[REDACTED]")
            .field("request_timeout", &self.request_timeout)
            .finish()
    }
}

#[derive(Clone)]
pub struct FakeBankHttpAdapter {
    config: FakeBankAdapterConfig,
    client: Client,
}

impl FakeBankHttpAdapter {
    pub fn new(config: FakeBankAdapterConfig) -> Result<Self, PortError> {
        validate_loopback_base_url(&config.base_url)?;
        if config.provider_key.trim().is_empty() || config.key_id.trim().is_empty() {
            return Err(PortError::Validation(
                "fake-bank provider_key and key_id must not be blank".to_owned(),
            ));
        }
        if config.account_id.is_nil() {
            return Err(PortError::Validation(
                "fake-bank account_id must not be nil".to_owned(),
            ));
        }
        if config.request_timeout < Duration::from_millis(100)
            || config.request_timeout > Duration::from_millis(DEFAULT_MAX_TIMEOUT_MS)
        {
            return Err(PortError::Validation(
                "fake-bank request_timeout must be between 100ms and 30s".to_owned(),
            ));
        }

        let client = Client::builder()
            .redirect(Policy::none())
            .no_proxy()
            .timeout(config.request_timeout)
            .build()
            .map_err(|e| PortError::Internal(format!("failed to build HTTP client: {e}")))?;

        Ok(Self { config, client })
    }

    fn sign_request(&self, body: &[u8]) -> Result<(String, String), PortError> {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| PortError::Internal("system clock before UNIX_EPOCH".to_owned()))?
            .as_secs()
            .to_string();
        let sig = compute_hmac_hex(&self.config.request_key, &ts, body)?;
        Ok((ts, sig))
    }

    fn effective_timeout(&self, cmd_timeout_ms: u64) -> Duration {
        let bounded = Duration::from_millis(cmd_timeout_ms.clamp(100, DEFAULT_MAX_TIMEOUT_MS));
        self.config.request_timeout.min(bounded)
    }
}

impl ProviderPort for FakeBankHttpAdapter {
    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            provider_key: self.config.provider_key.clone(),
            supported_currencies: vec![Currency::Inr],
            min_amount: Money::new(100, Currency::Inr).unwrap_or_else(|_| unreachable!()),
            max_amount: Money::new(10_000_000, Currency::Inr).unwrap_or_else(|_| unreachable!()),
            supports_authenticated_inquiry: true,
            supports_idempotent_initiation: true,
            supports_refunds: false,
            supports_payouts: false,
        }
    }

    async fn initiate_payment(
        &self,
        cmd: InitiatePaymentCmd,
    ) -> Result<NormalizedProviderResponse, PortError> {
        if cmd.tenant.mode() != EnvironmentMode::Test {
            return Err(PortError::Validation(
                "fake-bank adapter is strictly sandbox test-mode only".to_owned(),
            ));
        }
        if cmd.amount.currency() != Currency::Inr || cmd.amount.is_zero() {
            return Err(PortError::Validation(
                "fake-bank adapter requires positive INR amount".to_owned(),
            ));
        }

        let op_str = cmd.operation_id.to_string();
        let body = format!(
            "{{\"scope\":{{\"tenant_id\":{},\"provider\":{},\"account_id\":{},\"mode\":\"test\"}},\"operation_id\":{},\"attempt_id\":{},\"order_id\":{},\"order_reference\":{},\"amount_minor\":{},\"currency\":\"INR\"}}",
            json_str(&cmd.tenant.tenant_id().to_string()),
            json_str(&self.config.provider_key),
            json_str(&self.config.account_id.to_string()),
            json_str(&op_str),
            json_str(&cmd.attempt_id.to_string()),
            json_str(&cmd.order_id.to_string()),
            json_str(&cmd.order_ref),
            json_str(&cmd.amount.to_digit_string()),
        );
        let (ts, sig) = self.sign_request(body.as_bytes())?;
        let url = format!("{}/sandbox/v1/transfers", self.config.base_url);

        let resp = self
            .client
            .post(&url)
            .timeout(self.effective_timeout(cmd.timeout_ms))
            .header("content-type", "application/json")
            .header("idempotency-key", &op_str)
            .header(HEADER_TIMESTAMP, &ts)
            .header(HEADER_SIGNATURE, &sig)
            .body(body)
            .send()
            .await
            .map_err(|e| PortError::TemporarilyUnavailable(format!("fake-bank transport: {e}")))?;

        let status = resp.status().as_u16();
        if resp
            .content_length()
            .is_some_and(|len| len > MAX_RESPONSE_BYTES as u64)
        {
            return Err(PortError::TemporarilyUnavailable(
                "fake-bank response exceeded MAX_RESPONSE_BYTES".to_owned(),
            ));
        }
        let raw_bytes = resp
            .bytes()
            .await
            .map_err(|e| PortError::TemporarilyUnavailable(format!("fake-bank read body: {e}")))?;
        if raw_bytes.len() > MAX_RESPONSE_BYTES {
            return Err(PortError::TemporarilyUnavailable(
                "fake-bank response body exceeded MAX_RESPONSE_BYTES".to_owned(),
            ));
        }
        let raw_sha256: [u8; 32] = Sha256::digest(&raw_bytes).into();
        let observed = now_rfc3339()?;

        match status {
            200 => Ok(NormalizedProviderResponse {
                outcome: NormalizedOutcome::Pending,
                is_final: false,
                provider_ref: Some(op_str),
                raw_code: Some("accepted".to_owned()),
                mode: EnvironmentMode::Test,
                observed_at_rfc3339: observed,
                provider_timestamp_rfc3339: None,
                raw_sha256,
            }),
            409 => Err(PortError::Conflict(
                "fake-bank idempotency_conflict".to_owned(),
            )),
            400 => Err(PortError::Validation(
                "fake-bank invalid_request".to_owned(),
            )),
            // Unsigned 422 insufficient_funds and 503/401/403 carry NO finality.
            422 => Err(PortError::TemporarilyUnavailable(
                "fake-bank 422 insufficient_funds (non-final)".to_owned(),
            )),
            _ => Err(PortError::TemporarilyUnavailable(format!(
                "fake-bank non-final HTTP {status}"
            ))),
        }
    }

    async fn inquire_payment(
        &self,
        _query: InquirePaymentQuery,
    ) -> Result<NormalizedEvidence, PortError> {
        Err(PortError::CapabilityUnsupported(
            "use SignedInquiryTransport::fetch_signed_inquiry with InquiryAuthenticator".to_owned(),
        ))
    }

    async fn initiate_refund(
        &self,
        _cmd: InitiateRefundCmd,
    ) -> Result<NormalizedProviderResponse, PortError> {
        Err(PortError::CapabilityUnsupported(
            "fake-bank HTTP slice does not support refunds".to_owned(),
        ))
    }

    async fn inquire_refund(
        &self,
        _query: InquireRefundQuery,
    ) -> Result<NormalizedEvidence, PortError> {
        Err(PortError::CapabilityUnsupported(
            "fake-bank HTTP slice does not support refunds".to_owned(),
        ))
    }
}

impl SignedInquiryTransport for FakeBankHttpAdapter {
    async fn fetch_signed_inquiry(&self, query: InquirePaymentQuery) -> Result<Vec<u8>, PortError> {
        if query.tenant.mode() != EnvironmentMode::Test {
            return Err(PortError::Validation(
                "fake-bank inquiry is strictly sandbox test-mode only".to_owned(),
            ));
        }

        let body = format!(
            "{{\"scope\":{{\"tenant_id\":{},\"provider\":{},\"account_id\":{},\"mode\":\"test\"}},\"operation_id\":{}}}",
            json_str(&query.tenant.tenant_id().to_string()),
            json_str(&self.config.provider_key),
            json_str(&self.config.account_id.to_string()),
            json_str(&query.operation_id.to_string()),
        );
        let (ts, sig) = self.sign_request(body.as_bytes())?;
        let url = format!("{}/sandbox/v1/transfers/inquiry", self.config.base_url);

        let resp = self
            .client
            .post(&url)
            .header("content-type", "application/json")
            .header(HEADER_TIMESTAMP, &ts)
            .header(HEADER_SIGNATURE, &sig)
            .body(body)
            .send()
            .await
            .map_err(|e| PortError::TemporarilyUnavailable(format!("fake-bank inquiry: {e}")))?;

        let status = resp.status().as_u16();
        if status != 200 {
            return Err(PortError::TemporarilyUnavailable(format!(
                "fake-bank inquiry non-final HTTP {status}"
            )));
        }

        let resp_ts = header_str(resp.headers(), HEADER_TIMESTAMP)
            .ok_or_else(|| PortError::TemporarilyUnavailable("missing timestamp header".into()))?
            .to_owned();
        let resp_sig = header_str(resp.headers(), HEADER_SIGNATURE)
            .ok_or_else(|| PortError::TemporarilyUnavailable("missing signature header".into()))?
            .to_owned();
        let resp_kid = header_str(resp.headers(), HEADER_KEY_ID)
            .ok_or_else(|| PortError::TemporarilyUnavailable("missing key-id header".into()))?
            .to_owned();
        if resp
            .content_length()
            .is_some_and(|len| len > MAX_RESPONSE_BYTES as u64)
        {
            return Err(PortError::TemporarilyUnavailable(
                "fake-bank inquiry exceeded MAX_RESPONSE_BYTES".to_owned(),
            ));
        }
        let raw_body = resp.bytes().await.map_err(|e| {
            PortError::TemporarilyUnavailable(format!("fake-bank inquiry body: {e}"))
        })?;
        if raw_body.len() > MAX_RESPONSE_BYTES {
            return Err(PortError::TemporarilyUnavailable(
                "fake-bank inquiry body exceeded MAX_RESPONSE_BYTES".to_owned(),
            ));
        }

        let mut framed = Vec::with_capacity(
            resp_ts.len() + resp_sig.len() + resp_kid.len() + 3 + raw_body.len(),
        );
        framed.extend_from_slice(resp_ts.as_bytes());
        framed.push(b'\n');
        framed.extend_from_slice(resp_sig.as_bytes());
        framed.push(b'\n');
        framed.extend_from_slice(resp_kid.as_bytes());
        framed.push(b'\n');
        framed.extend_from_slice(&raw_body);
        Ok(framed)
    }
}

/// Verifies framed HMAC-SHA256 inquiry responses from `FakeBankHttpAdapter`.
#[derive(Clone)]
pub struct FakeBankInquiryAuthenticator {
    pub inquiry_key: [u8; 32],
}

impl fmt::Debug for FakeBankInquiryAuthenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeBankInquiryAuthenticator")
            .field("inquiry_key", &"[REDACTED]")
            .finish()
    }
}

impl InquiryAuthenticator for FakeBankInquiryAuthenticator {
    fn authenticate(
        &self,
        expected: &ExpectedInquiry,
        signed_response: &[u8],
    ) -> Result<InquiryClaims, AuthenticationFailed> {
        let mut lines = signed_response.splitn(4, |&b| b == b'\n');
        let ts_str = std::str::from_utf8(lines.next().ok_or(AuthenticationFailed)?)
            .map_err(|_| AuthenticationFailed)?;
        let sig_hex = std::str::from_utf8(lines.next().ok_or(AuthenticationFailed)?)
            .map_err(|_| AuthenticationFailed)?;
        let header_kid = std::str::from_utf8(lines.next().ok_or(AuthenticationFailed)?)
            .map_err(|_| AuthenticationFailed)?;
        let raw_body = lines.next().ok_or(AuthenticationFailed)?;

        if header_kid != expected.key_id {
            return Err(AuthenticationFailed);
        }
        let sig_bytes = decode_hex_32(sig_hex).ok_or(AuthenticationFailed)?;
        let mut mac =
            HmacSha256::new_from_slice(&self.inquiry_key).map_err(|_| AuthenticationFailed)?;
        mac.update(ts_str.as_bytes());
        mac.update(b".");
        mac.update(raw_body);
        mac.verify_slice(&sig_bytes)
            .map_err(|_| AuthenticationFailed)?;

        let json = std::str::from_utf8(raw_body).map_err(|_| AuthenticationFailed)?;
        let ts_num = ts_str.parse::<u64>().map_err(|_| AuthenticationFailed)?;

        let source = extract_json_str(json, "source").ok_or(AuthenticationFailed)?;
        let body_kid = extract_json_str(json, "key_id").ok_or(AuthenticationFailed)?;
        let tenant_str = extract_json_str(json, "tenant_id").ok_or(AuthenticationFailed)?;
        let provider = extract_json_str(json, "provider").ok_or(AuthenticationFailed)?;
        let account_str = extract_json_str(json, "account_id").ok_or(AuthenticationFailed)?;
        let mode_str = extract_json_str(json, "mode").ok_or(AuthenticationFailed)?;
        let beneficiary = extract_json_str(json, "beneficiary").ok_or(AuthenticationFailed)?;
        let op_str = extract_json_str(json, "operation_id").ok_or(AuthenticationFailed)?;
        let att_str = extract_json_str(json, "attempt_id").ok_or(AuthenticationFailed)?;
        let ord_str = extract_json_str(json, "order_id").ok_or(AuthenticationFailed)?;
        let ord_ref = extract_json_str(json, "order_reference").ok_or(AuthenticationFailed)?;
        let amount_str = extract_json_str(json, "amount_minor").ok_or(AuthenticationFailed)?;
        let currency = extract_json_str(json, "currency").ok_or(AuthenticationFailed)?;
        let credit_id = extract_json_str(json, "provider_credit_id").ok_or(AuthenticationFailed)?;
        let outcome = extract_json_str(json, "outcome").ok_or(AuthenticationFailed)?;
        let signed_at = extract_json_u64(json, "signed_at").ok_or(AuthenticationFailed)?;
        let is_final = extract_json_bool(json, "is_final").ok_or(AuthenticationFailed)?;

        if source != expected.source
            || body_kid != expected.key_id
            || mode_str != "test"
            || tenant_str != expected.payment.tenant.tenant_id().to_string()
            || provider != expected.namespace.provider
            || account_str != expected.namespace.account_ref
            || beneficiary != expected.payment.beneficiary
            || op_str != expected.payment.operation_id.to_string()
            || att_str != expected.payment.attempt_id.to_string()
            || ord_str != expected.payment.order_id.to_string()
            || ord_ref != expected.payment.order_reference
            || outcome != "succeeded"
            || !is_final
            || signed_at != ts_num
        {
            return Err(AuthenticationFailed);
        }

        let amount =
            Money::from_digit_str(&amount_str, Currency::Inr).map_err(|_| AuthenticationFailed)?;
        if amount != expected.amount {
            return Err(AuthenticationFailed);
        }

        let raw_sha256: [u8; 32] = Sha256::digest(raw_body).into();
        let evidence_id_bytes: [u8; 16] = raw_sha256[..16]
            .try_into()
            .map_err(|_| AuthenticationFailed)?;
        let signed_rfc3339 = contracts::format_unix_secs_rfc3339(signed_at);
        let observed = now_rfc3339().map_err(|_| AuthenticationFailed)?;

        Ok(InquiryClaims {
            payment: PaymentIdentity {
                tenant: expected.payment.tenant,
                operation_id: expected.payment.operation_id,
                attempt_id: expected.payment.attempt_id,
                order_id: expected.payment.order_id,
                order_reference: ord_ref,
                beneficiary,
            },
            evidence: NormalizedEvidence {
                evidence_id: EvidenceId::from_bytes(evidence_id_bytes),
                provider_credit_id: credit_id,
                namespace: expected.namespace.clone(),
                outcome: NormalizedOutcome::Succeeded,
                is_final: true,
                amount,
                raw_sha256,
                raw_code: Some("succeeded".to_owned()),
                provider_timestamp_rfc3339: Some(signed_rfc3339),
                observed_at_rfc3339: observed,
            },
            source,
            key_id: body_kid,
            signed_at,
            currency_code: currency,
            definitive_no_credit: false,
        })
    }
}

fn validate_loopback_base_url(url_str: &str) -> Result<(), PortError> {
    let parsed = reqwest::Url::parse(url_str)
        .map_err(|_| PortError::Validation("invalid fake-bank base_url".to_owned()))?;
    if parsed.scheme() != "http"
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || (parsed.path() != "/" && !parsed.path().is_empty())
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(PortError::Validation(
            "fake-bank base_url must be http://<numeric-loopback>[:port] with no path/query/userinfo"
                .to_owned(),
        ));
    }
    let host_str = parsed
        .host_str()
        .ok_or_else(|| PortError::Validation("missing host in fake-bank base_url".to_owned()))?;
    let trimmed = host_str.trim_start_matches('[').trim_end_matches(']');
    let ip: IpAddr = trimmed.parse().map_err(|_| {
        PortError::Validation(format!(
            "fake-bank adapter requires numeric loopback IP, got '{host_str}'"
        ))
    })?;
    if !ip.is_loopback() {
        return Err(PortError::Validation(format!(
            "fake-bank adapter refuses non-loopback IP '{ip}'"
        )));
    }
    Ok(())
}

fn compute_hmac_hex(key: &[u8; 32], ts: &str, body: &[u8]) -> Result<String, PortError> {
    let mut mac =
        HmacSha256::new_from_slice(key).map_err(|_| PortError::Internal("hmac init".to_owned()))?;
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
    Ok(out)
}

fn decode_hex_32(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

fn header_str<'a>(headers: &'a reqwest::header::HeaderMap, name: &str) -> Option<&'a str> {
    let mut all = headers.get_all(name).iter();
    let first = all.next()?.to_str().ok()?;
    all.next().is_none().then_some(first)
}

fn now_rfc3339() -> Result<String, PortError> {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| PortError::Internal("clock before UNIX_EPOCH".to_owned()))?
        .as_secs();
    Ok(contracts::format_unix_secs_rfc3339(secs))
}

fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn extract_json_str(json: &str, key: &str) -> Option<String> {
    let pat = format!("\"{key}\":\"");
    let start = json.find(&pat)? + pat.len();
    let mut out = String::new();
    let mut chars = json[start..].chars();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => return Some(out),
            '\\' => match chars.next()? {
                '"' => out.push('"'),
                '\\' => out.push('\\'),
                '/' => out.push('/'),
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                _ => return None,
            },
            c => out.push(c),
        }
    }
    None
}

fn extract_json_u64(json: &str, key: &str) -> Option<u64> {
    let pat = format!("\"{key}\":");
    let start = json.find(&pat)? + pat.len();
    let rest = json[start..].trim_start();
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    digits.parse::<u64>().ok()
}

fn extract_json_bool(json: &str, key: &str) -> Option<bool> {
    let pat = format!("\"{key}\":");
    let start = json.find(&pat)? + pat.len();
    let rest = json[start..].trim_start();
    if rest.starts_with("true") {
        Some(true)
    } else if rest.starts_with("false") {
        Some(false)
    } else {
        None
    }
}
