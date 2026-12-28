//! Outbound HMAC-SHA256 webhook signer, SSRF guard, and `SqlxOutboxRepository` dispatcher
//! (`WHK-02` – `WHK-05`, `docs/event-contracts.md` §2).

use std::net::IpAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use database::{ClaimedOutboxEvent, DbError, SqlxOutboxRepository};
use domain::{EnvironmentMode, TenantContext};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::Client;
use reqwest::redirect::Policy;
use sha2::Sha256;
use sqlx::{PgPool, Postgres, Transaction};

type HmacSha256 = Hmac<Sha256>;

const HEADER_WEBHOOK_TIMESTAMP: &str = "x-webhook-timestamp";
const HEADER_WEBHOOK_SIGNATURE: &str = "x-webhook-signature";
const HEADER_WEBHOOK_KEY_ID: &str = "x-webhook-key-id";
const HEADER_WEBHOOK_EVENT_ID: &str = "x-webhook-event-id";
const HEADER_WEBHOOK_EVENT_TYPE: &str = "x-webhook-event-type";
const MAX_TIMEOUT_MS: u64 = 30_000;

/// Bounded retry delays in seconds per `docs/event-contracts.md` §2:
/// `30s`, `2m`, `10m`, `1h`, `6h`, `24h`.
const BACKOFF_SECS: [f64; 6] = [30.0, 120.0, 600.0, 3_600.0, 21_600.0, 86_400.0];

#[derive(Debug, Clone, PartialEq)]
pub struct WebhookTargetConfig {
    pub worker_id: String,
    pub target_url: String,
    pub key_id: String,
    pub signing_secret: [u8; 32],
    pub lease_seconds: f64,
    pub max_attempts: i32,
    pub request_timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WebhookDispatchOutcome {
    Empty,
    Dispatched {
        outbox_id: sqlx::types::Uuid,
    },
    RetryScheduled {
        outbox_id: sqlx::types::Uuid,
        status_code: Option<u16>,
    },
}

#[derive(Clone)]
pub struct WebhookDispatcher {
    config: WebhookTargetConfig,
    outbox: SqlxOutboxRepository,
    client: Client,
}

impl WebhookDispatcher {
    pub fn new(config: WebhookTargetConfig, mode: EnvironmentMode) -> Result<Self, DbError> {
        if config.worker_id.trim().is_empty() || config.key_id.trim().is_empty() {
            return Err(DbError::InvalidState(
                "webhook worker_id and key_id must not be blank".to_owned(),
            ));
        }
        if config.max_attempts < 1 {
            return Err(DbError::InvalidState(
                "webhook max_attempts must be >= 1".to_owned(),
            ));
        }
        if config.request_timeout < Duration::from_millis(100)
            || config.request_timeout > Duration::from_millis(MAX_TIMEOUT_MS)
        {
            return Err(DbError::InvalidState(
                "webhook request_timeout must be between 100ms and 30s".to_owned(),
            ));
        }
        validate_webhook_target_url(&config.target_url, mode)?;

        let client = Client::builder()
            .redirect(Policy::none())
            .timeout(config.request_timeout)
            .build()
            .map_err(|e| DbError::Integration(format!("failed to build webhook client: {e}")))?;

        Ok(Self {
            config,
            outbox: SqlxOutboxRepository::new(),
            client,
        })
    }

    pub async fn dispatch_next(
        &self,
        pool: &PgPool,
        ctx: &TenantContext,
    ) -> Result<WebhookDispatchOutcome, DbError> {
        validate_webhook_target_url(&self.config.target_url, ctx.mode())?;

        let claimed = {
            let mut tx = begin_scoped_tx_static(pool, ctx).await?;
            let ev = self
                .outbox
                .claim_next_in_tx(
                    &mut tx,
                    ctx,
                    &self.config.worker_id,
                    self.config.lease_seconds,
                )
                .await?;
            tx.commit().await?;
            ev
        };

        let Some(event) = claimed else {
            return Ok(WebhookDispatchOutcome::Empty);
        };

        let delivery = self.deliver_signed(&event).await;
        match delivery {
            Ok(()) => {
                let mut tx = begin_scoped_tx_static(pool, ctx).await?;
                let updated = self
                    .outbox
                    .mark_dispatched_in_tx(
                        &mut tx,
                        ctx,
                        event.id,
                        event.lease_token,
                        &self.config.worker_id,
                    )
                    .await?;
                tx.commit().await?;
                if updated {
                    Ok(WebhookDispatchOutcome::Dispatched {
                        outbox_id: event.id,
                    })
                } else {
                    Err(DbError::StaleLease)
                }
            }
            Err((status_code, err_msg)) => {
                let delay = backoff_delay_secs(event.attempt_count);
                let mut tx = begin_scoped_tx_static(pool, ctx).await?;
                let updated = self
                    .outbox
                    .reschedule_retry_in_tx(
                        &mut tx,
                        ctx,
                        event.id,
                        event.lease_token,
                        &self.config.worker_id,
                        delay,
                        self.config.max_attempts,
                        &err_msg,
                    )
                    .await?;
                tx.commit().await?;
                if updated {
                    Ok(WebhookDispatchOutcome::RetryScheduled {
                        outbox_id: event.id,
                        status_code,
                    })
                } else {
                    Err(DbError::StaleLease)
                }
            }
        }
    }

    async fn deliver_signed(
        &self,
        event: &ClaimedOutboxEvent,
    ) -> Result<(), (Option<u16>, String)> {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| (None, "clock before UNIX_EPOCH".to_owned()))?
            .as_secs()
            .to_string();
        let sig = sign_webhook_payload(
            &self.config.signing_secret,
            &ts,
            event.payload_json.as_bytes(),
        )
        .map_err(|e| (None, e.to_string()))?;

        let resp = self
            .client
            .post(&self.config.target_url)
            .header("content-type", "application/json")
            .header(HEADER_WEBHOOK_TIMESTAMP, &ts)
            .header(HEADER_WEBHOOK_SIGNATURE, &sig)
            .header(HEADER_WEBHOOK_KEY_ID, &self.config.key_id)
            .header(HEADER_WEBHOOK_EVENT_ID, event.id.to_string())
            .header(HEADER_WEBHOOK_EVENT_TYPE, &event.event_type)
            .body(event.payload_json.clone())
            .send()
            .await
            .map_err(|e| (None, format!("webhook transport error: {e}")))?;

        let status = resp.status().as_u16();
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err((
                Some(status),
                format!("webhook target returned HTTP {status}"),
            ))
        }
    }
}

/// Computes hex HMAC-SHA256 over `"{timestamp}.{raw_body}"`.
pub fn sign_webhook_payload(
    secret: &[u8; 32],
    timestamp: &str,
    raw_body: &[u8],
) -> Result<String, DbError> {
    let mut mac = HmacSha256::new_from_slice(secret)
        .map_err(|_| DbError::Integration("hmac init failed".to_owned()))?;
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(raw_body);
    let bytes = mac.finalize().into_bytes();
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 15)]));
    }
    Ok(out)
}

/// Constant-time verification of hex HMAC-SHA256 over `"{timestamp}.{raw_body}"`.
pub fn verify_webhook_signature(
    secret: &[u8; 32],
    timestamp: &str,
    raw_body: &[u8],
    sig_hex: &str,
) -> bool {
    if sig_hex.len() != 64 || !sig_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    let mut sig_bytes = [0u8; 32];
    for (i, slot) in sig_bytes.iter_mut().enumerate() {
        let Ok(byte) = u8::from_str_radix(&sig_hex[i * 2..i * 2 + 2], 16) else {
            return false;
        };
        *slot = byte;
    }
    let Ok(mut mac) = HmacSha256::new_from_slice(secret) else {
        return false;
    };
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(raw_body);
    mac.verify_slice(&sig_bytes).is_ok()
}

/// Validates webhook URL against `WHK-05` SSRF rules (`docs/event-contracts.md` §2).
pub fn validate_webhook_target_url(url: &str, mode: EnvironmentMode) -> Result<(), DbError> {
    let (scheme_ok, rest) = if let Some(r) = url.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("http://") {
        (mode == EnvironmentMode::Test, r)
    } else {
        return Err(DbError::InvalidState(
            "webhook URL must use https:// (or http:// loopback in test mode)".to_owned(),
        ));
    };

    if !scheme_ok {
        return Err(DbError::InvalidState(
            "live mode webhook URL must use https://".to_owned(),
        ));
    }

    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return Err(DbError::InvalidState(
            "webhook URL authority is empty or contains userinfo".to_owned(),
        ));
    }

    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        let Some((h, _)) = bracketed.split_once(']') else {
            return Err(DbError::InvalidState("invalid IPv6 host".to_owned()));
        };
        h
    } else {
        authority.split_once(':').map_or(authority, |(h, _)| h)
    };

    if host.is_empty() {
        return Err(DbError::InvalidState("missing webhook host".to_owned()));
    }

    if let Ok(ip) = host.parse::<IpAddr>() {
        return validate_resolved_ip(ip, mode);
    }

    let lower = host.to_ascii_lowercase();
    if lower == "localhost" || lower.ends_with(".localhost") {
        if mode == EnvironmentMode::Test {
            return Ok(());
        }
        return Err(DbError::InvalidState(
            "localhost webhook targets are forbidden outside test mode".to_owned(),
        ));
    }
    if lower.ends_with(".local") || lower.ends_with(".internal") {
        return Err(DbError::InvalidState(
            "internal/local domain webhook targets are forbidden".to_owned(),
        ));
    }

    if mode == EnvironmentMode::Test {
        return Err(DbError::InvalidState(
            "test mode webhook targets are restricted to localhost/127.0.0.1".to_owned(),
        ));
    }

    Ok(())
}

/// Validates a resolved IP against `WHK-05` SSRF rules.
pub fn validate_resolved_ip(ip: IpAddr, mode: EnvironmentMode) -> Result<(), DbError> {
    if mode == EnvironmentMode::Test {
        return if ip.is_loopback() {
            Ok(())
        } else {
            Err(DbError::InvalidState(format!(
                "test mode webhook IP {ip} must be loopback"
            )))
        };
    }

    let forbidden = match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_multicast()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.octets()[0] == 100 && (v4.octets()[1] & 0b1100_0000) == 64
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_multicast()
                || v6.is_unspecified()
                || (v6.segments()[0] & 0xfe00) == 0xfc00
                || (v6.segments()[0] & 0xffc0) == 0xfe80
        }
    };

    if forbidden {
        Err(DbError::InvalidState(format!(
            "webhook IP {ip} is blocked by SSRF policy"
        )))
    } else {
        Ok(())
    }
}

fn backoff_delay_secs(attempt_count: i32) -> f64 {
    let idx = usize::try_from(attempt_count.saturating_sub(1))
        .unwrap_or(0)
        .min(BACKOFF_SECS.len() - 1);
    BACKOFF_SECS[idx]
}

async fn begin_scoped_tx_static(
    pool: &PgPool,
    ctx: &TenantContext,
) -> Result<Transaction<'static, Postgres>, DbError> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT set_config('app.tenant_id', $1, true)")
        .bind(ctx.tenant_id().to_string())
        .execute(&mut *tx)
        .await?;
    sqlx::query("SELECT set_config('app.mode', $1, true)")
        .bind(ctx.mode().as_str())
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}
