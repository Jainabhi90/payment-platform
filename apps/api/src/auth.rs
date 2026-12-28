//! Sandbox-only Argon2id credential hashing and synthetic `AuthResolver` foundation (`AUTH-01`).
//!
//! Strictly restricted to `EnvironmentMode::Test`. Does not grant database privileges
//! or handle live/production credentials.

use std::collections::BTreeMap;
use std::fmt;

use application::{AppError, AuthResolver};
use argon2::password_hash::SaltString;
use argon2::password_hash::rand_core::OsRng;
use argon2::{Algorithm, Argon2, Params, PasswordHash, PasswordHasher, PasswordVerifier, Version};
use domain::{EnvironmentMode, TenantContext};

const MIN_KEY_PREFIX_BYTES: usize = 12;
const MAX_KEY_PREFIX_BYTES: usize = 64;
const MAX_SECRET_BYTES: usize = 256;
const MAX_PHC_HASH_BYTES: usize = 256;
const MAX_BEARER_TOKEN_BYTES: usize = MAX_KEY_PREFIX_BYTES + 1 + MAX_SECRET_BYTES; // 321

/// Hashes a non-empty synthetic secret (1..=256 bytes, no leading/trailing whitespace)
/// using Argon2id v1.3 (`Params::DEFAULT`).
pub fn hash_secret_argon2id(secret: &str) -> Result<String, AppError> {
    if secret.is_empty() || secret.len() > MAX_SECRET_BYTES || secret != secret.trim() {
        return Err(AppError::Validation {
            message: "credential secret must be 1..=256 bytes without leading/trailing whitespace"
                .to_owned(),
            fields: Vec::new(),
        });
    }
    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, Params::DEFAULT);
    argon2
        .hash_password(secret.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|_| AppError::Internal("argon2id hashing failed".to_owned()))
}

/// Verifies a synthetic secret against a stored Argon2id v1.3 PHC hash string,
/// enforcing bounded input lengths and exact `Params::DEFAULT` (`m=19456,t=2,p=1`)
/// before running verification.
pub fn verify_secret_argon2id(secret: &str, phc_hash: &str) -> bool {
    if secret.is_empty()
        || secret.len() > MAX_SECRET_BYTES
        || secret != secret.trim()
        || phc_hash.is_empty()
        || phc_hash.len() > MAX_PHC_HASH_BYTES
    {
        return false;
    }
    let Ok(parsed) = PasswordHash::new(phc_hash) else {
        return false;
    };
    if parsed.algorithm != Algorithm::Argon2id.ident() {
        return false;
    }
    if parsed.version != Some(u32::from(Version::V0x13)) {
        return false;
    }
    let Ok(params) = Params::try_from(&parsed) else {
        return false;
    };
    if params.m_cost() != Params::DEFAULT.m_cost()
        || params.t_cost() != Params::DEFAULT.t_cost()
        || params.p_cost() != Params::DEFAULT.p_cost()
    {
        return false;
    }
    Argon2::new(Algorithm::Argon2id, Version::V0x13, Params::DEFAULT)
        .verify_password(secret.as_bytes(), &parsed)
        .is_ok()
}

#[derive(Clone)]
struct StoredSandboxCredential {
    tenant: TenantContext,
    secret_phc_hash: String,
}

impl fmt::Debug for StoredSandboxCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredSandboxCredential")
            .field("tenant", &self.tenant)
            .field("secret_phc_hash", &"[REDACTED]")
            .finish()
    }
}

/// In-memory synthetic `AuthResolver` for sandbox (`EnvironmentMode::Test`) bearer tokens
/// formatted as `pk_test_<prefix>.<secret>` (exact byte matching, max 321 bytes).
#[derive(Debug, Clone, Default)]
pub struct InMemorySandboxAuthResolver {
    credentials: BTreeMap<String, StoredSandboxCredential>,
}

impl InMemorySandboxAuthResolver {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a synthetic `Test`-mode credential, hashing `secret` with Argon2id.
    /// Rejects duplicate `key_prefix` registrations (including cross-tenant collisions)
    /// and rejects secrets with leading/trailing whitespace so registration and
    /// `resolve_bearer` agree on the exact token grammar.
    pub fn register_test_credential(
        &mut self,
        key_prefix: impl Into<String>,
        secret: &str,
        tenant: TenantContext,
    ) -> Result<(), AppError> {
        if tenant.mode() != EnvironmentMode::Test {
            return Err(AppError::Validation {
                message: "sandbox auth resolver permits EnvironmentMode::Test only".to_owned(),
                fields: Vec::new(),
            });
        }
        let prefix = key_prefix.into();
        if !prefix.starts_with("pk_test_")
            || prefix.contains('.')
            || prefix != prefix.trim()
            || prefix.len() < MIN_KEY_PREFIX_BYTES
            || prefix.len() > MAX_KEY_PREFIX_BYTES
        {
            return Err(AppError::Validation {
                message: "sandbox key_prefix must be 12..=64 bytes starting with 'pk_test_' without '.' or outer whitespace"
                    .to_owned(),
                fields: Vec::new(),
            });
        }
        if self.credentials.contains_key(&prefix) {
            return Err(AppError::IdempotencyConflict);
        }
        let hash = hash_secret_argon2id(secret)?;
        self.credentials.insert(
            prefix,
            StoredSandboxCredential {
                tenant,
                secret_phc_hash: hash,
            },
        );
        Ok(())
    }
}

impl AuthResolver for InMemorySandboxAuthResolver {
    async fn resolve_bearer(&self, bearer_token: &str) -> Result<TenantContext, AppError> {
        if bearer_token.is_empty() || bearer_token.len() > MAX_BEARER_TOKEN_BYTES {
            return Err(AppError::Unauthorized(
                "invalid sandbox credential".to_owned(),
            ));
        }
        let Some((prefix, secret)) = bearer_token.split_once('.') else {
            return Err(AppError::Unauthorized(
                "invalid sandbox credential".to_owned(),
            ));
        };
        if !prefix.starts_with("pk_test_")
            || prefix.len() < MIN_KEY_PREFIX_BYTES
            || prefix.len() > MAX_KEY_PREFIX_BYTES
        {
            return Err(AppError::Unauthorized(
                "invalid sandbox credential".to_owned(),
            ));
        }
        let Some(entry) = self.credentials.get(prefix) else {
            return Err(AppError::Unauthorized(
                "invalid sandbox credential".to_owned(),
            ));
        };
        if entry.tenant.mode() != EnvironmentMode::Test {
            return Err(AppError::Unauthorized(
                "invalid sandbox credential".to_owned(),
            ));
        }
        if verify_secret_argon2id(secret, &entry.secret_phc_hash) {
            Ok(entry.tenant)
        } else {
            Err(AppError::Unauthorized(
                "invalid sandbox credential".to_owned(),
            ))
        }
    }
}
