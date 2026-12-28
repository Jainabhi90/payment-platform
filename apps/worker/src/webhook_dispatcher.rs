//! Sandbox-only outbound HMAC-SHA256 webhook signer and `SqlxOutboxRepository` dispatcher
//! (`WHK-02` – `WHK-03`, sandbox scope only).
//!
//! Strictly restricted to `EnvironmentMode::Test`, a single configured `tenant_id`, and
//! numeric loopback URLs (`127.0.0.1` / `[::1]`) with redirects and proxies disabled.
//! Live SSRF DNS-after-resolution, key rotation, manual replay, and jitter remain deferred.
//!
//! `x-webhook-outbox-id` carries the database outbox row UUID (`outbox_events.id`);
//! the canonical event `id` remains inside the signed JSON `payload_json` body.

use std::fmt;
use std::net::IpAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use database::{ClaimedOutboxEvent, DbError, SqlxOutboxRepository};
use domain::{EnvironmentMode, TenantContext, TenantId};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::Client;
use reqwest::redirect::Policy;
use sha2::Sha256;
use sqlx::{PgPool, Postgres, Transaction};

type HmacSha256 = Hmac<Sha256>;

const HEADER_WEBHOOK_TIMESTAMP: &str = "x-webhook-timestamp";
const HEADER_WEBHOOK_SIGNATURE: &str = "x-webhook-signature";
const HEADER_WEBHOOK_KEY_ID: &str = "x-webhook-key-id";
const HEADER_WEBHOOK_OUTBOX_ID: &str = "x-webhook-outbox-id";
const HEADER_WEBHOOK_EVENT_TYPE: &str = "x-webhook-event-type";
const MAX_TIMEOUT_MS: u64 = 30_000;
const MIN_LEASE_MARGIN_SECS: f64 = 5.0;

/// Bounded retry delays in seconds per `docs/event-contracts.md` §2:
/// `30s`, `2m`, `10m`, `1h`, `6h`, `24h`.
const BACKOFF_SECS: [f64; 6] = [30.0, 120.0, 600.0, 3_600.0, 21_600.0, 86_400.0];

#[derive(Clone, PartialEq)]
pub struct WebhookTargetConfig {
    pub tenant_id: TenantId,
    pub mode: EnvironmentMode,
    pub worker_id: String,
    pub target_url: String,
    pub key_id: String,
    pub signing_secret: [u8; 32],
    pub lease_seconds: f64,
    pub max_attempts: i32,
    pub request_timeout: Duration,
}

impl fmt::Debug for WebhookTargetConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebhookTargetConfig")
            .field("tenant_id", &self.tenant_id)
            .field("mode", &self.mode)
            .field("worker_id", &self.worker_id)
            .field("target_url", &self.target_url)
            .field("key_id", &self.key_id)
            .field("signing_secret", &"[REDACTED]")
            .field("lease_seconds", &self.lease_seconds)
            .field("max_attempts", &self.max_attempts)
            .field("request_timeout", &self.request_timeout)
            .finish()
    }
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
    DeadLettered {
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
    pub fn new(config: WebhookTargetConfig) -> Result<Self, DbError> {
        if config.mode != EnvironmentMode::Test {
            return Err(DbError::InvalidState(
                "sandbox webhook dispatcher permits EnvironmentMode::Test only; live delivery is deferred"
                    .to_owned(),
            ));
        }
        if config.worker_id.trim().is_empty() || config.key_id.trim().is_empty() {
            return Err(DbError::InvalidState(
                "webhook worker_id and key_id must not be blank".to_owned(),
            ));
        }
        if config.max_attempts < 1 || config.max_attempts > 20 {
            return Err(DbError::InvalidState(
                "webhook max_attempts must be between 1 and 20".to_owned(),
            ));
        }
        if config.request_timeout < Duration::from_millis(100)
            || config.request_timeout > Duration::from_millis(MAX_TIMEOUT_MS)
        {
            return Err(DbError::InvalidState(
                "webhook request_timeout must be between 100ms and 30s".to_owned(),
            ));
        }
        if !config.lease_seconds.is_finite()
            || config.lease_seconds < config.request_timeout.as_secs_f64() + MIN_LEASE_MARGIN_SECS
        {
            return Err(DbError::InvalidState(
                "webhook lease_seconds must exceed request_timeout by at least 5s".to_owned(),
            ));
        }
        validate_sandbox_loopback_url(&config.target_url)?;

        let client = Client::builder()
            .redirect(Policy::none())
            .no_proxy()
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
        if ctx.mode() != EnvironmentMode::Test || ctx.tenant_id() != self.config.tenant_id {
            return Err(DbError::InvalidState(
                "webhook dispatch caller tenant/mode does not match sandbox target config"
                    .to_owned(),
            ));
        }
        validate_sandbox_loopback_url(&self.config.target_url)?;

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

        // Reclaimed expired leases increment attempt_count; fence to DEAD_LETTER before any HTTP send
        // so crashes on the final attempt cannot send beyond max_attempts.
        if event.attempt_count > self.config.max_attempts {
            let mut tx = begin_scoped_tx_static(pool, ctx).await?;
            let updated = self
                .outbox
                .reschedule_retry_in_tx(
                    &mut tx,
                    ctx,
                    event.id,
                    event.lease_token,
                    &self.config.worker_id,
                    0.0,
                    self.config.max_attempts,
                    "lease reclaimed after max_attempts exhausted",
                )
                .await?;
            tx.commit().await?;
            return if updated {
                Ok(WebhookDispatchOutcome::DeadLettered {
                    outbox_id: event.id,
                    status_code: None,
                })
            } else {
                Err(DbError::StaleLease)
            };
        }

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
                    if event.attempt_count >= self.config.max_attempts {
                        Ok(WebhookDispatchOutcome::DeadLettered {
                            outbox_id: event.id,
                            status_code,
                        })
                    } else {
                        Ok(WebhookDispatchOutcome::RetryScheduled {
                            outbox_id: event.id,
                            status_code,
                        })
                    }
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
            .header(HEADER_WEBHOOK_OUTBOX_ID, event.id.to_string())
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

/// Validates that a sandbox webhook target URL uses `http://` with a numeric loopback IP
/// (`127.0.0.1` or `[::1]`) and no userinfo.
pub fn validate_sandbox_loopback_url(url_str: &str) -> Result<(), DbError> {
    let parsed = reqwest::Url::parse(url_str)
        .map_err(|_| DbError::InvalidState("invalid sandbox webhook URL".to_owned()))?;
    if parsed.scheme() != "http" || !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(DbError::InvalidState(
            "sandbox webhook URL must use http:// without userinfo".to_owned(),
        ));
    }
    let host_str = parsed
        .host_str()
        .ok_or_else(|| DbError::InvalidState("missing webhook host".to_owned()))?;
    let trimmed = host_str.trim_start_matches('[').trim_end_matches(']');
    let ip: IpAddr = trimmed.parse().map_err(|_| {
        DbError::InvalidState(format!(
            "sandbox webhook target requires numeric loopback IP, got '{host_str}'"
        ))
    })?;
    if !ip.is_loopback() {
        return Err(DbError::InvalidState(format!(
            "sandbox webhook target refuses non-loopback IP '{ip}'"
        )));
    }
    Ok(())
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
