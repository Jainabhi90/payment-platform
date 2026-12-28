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

/// Hashes a non-empty synthetic secret using Argon2id v1.3.
pub fn hash_secret_argon2id(secret: &str) -> Result<String, AppError> {
    if secret.trim().is_empty() {
        return Err(AppError::Validation {
            message: "credential secret must not be blank".to_owned(),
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

/// Verifies a synthetic secret against a stored Argon2id PHC hash string.
pub fn verify_secret_argon2id(secret: &str, phc_hash: &str) -> bool {
    if secret.trim().is_empty() {
        return false;
    }
    let Ok(parsed) = PasswordHash::new(phc_hash) else {
        return false;
    };
    if parsed.algorithm != argon2::Algorithm::Argon2id.ident() {
        return false;
    }
    Argon2::default()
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
/// formatted as `pk_test_<prefix>.<secret>`.
#[derive(Debug, Clone, Default)]
pub struct InMemorySandboxAuthResolver {
    credentials: BTreeMap<String, StoredSandboxCredential>,
}

impl InMemorySandboxAuthResolver {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a synthetic `Test`-mode credential, hashing `secret` with Argon2id.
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
        if !prefix.starts_with("pk_test_") || prefix.contains('.') || prefix.len() < 12 {
            return Err(AppError::Validation {
                message: "sandbox key_prefix must start with 'pk_test_' and contain no '.'"
                    .to_owned(),
                fields: Vec::new(),
            });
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
        let token = bearer_token.trim();
        let Some((prefix, secret)) = token.split_once('.') else {
            return Err(AppError::Unauthorized(
                "invalid sandbox credential".to_owned(),
            ));
        };
        if !prefix.starts_with("pk_test_") {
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
