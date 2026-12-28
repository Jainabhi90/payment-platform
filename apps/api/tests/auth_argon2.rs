//! Focused tests for Argon2id credential hashing and `InMemorySandboxAuthResolver` (`AUTH-01`).

use api::{InMemorySandboxAuthResolver, hash_secret_argon2id, verify_secret_argon2id};
use application::{AppError, AuthResolver};
use domain::{EnvironmentMode, TenantContext, TenantId};

#[test]
fn argon2id_hash_verify_and_fail_closed_validation() {
    let secret = "unit-test-passphrase";
    let hash = hash_secret_argon2id(secret).expect("hash");
    assert!(hash.starts_with("$argon2id$v=19$"));
    assert!(verify_secret_argon2id(secret, &hash));
    assert!(!verify_secret_argon2id("wrong_secret", &hash));
    assert!(!verify_secret_argon2id("", &hash));
    assert!(!verify_secret_argon2id(secret, "not-a-phc-hash"));

    // Reject non-Argon2id algorithm (e.g. argon2i)
    let argon2i = hash.replacen("$argon2id$", "$argon2i$", 1);
    assert!(!verify_secret_argon2id(secret, &argon2i));

    // Blank secret rejected on hash
    assert!(matches!(
        hash_secret_argon2id("   "),
        Err(AppError::Validation { .. })
    ));
}

#[tokio::test]
async fn sandbox_auth_resolver_enforces_test_mode_redaction_and_bearer_verify() {
    let tenant_a = TenantContext::new(TenantId::from_bytes([0x11; 16]), EnvironmentMode::Test);
    let live_tenant = TenantContext::new(TenantId::from_bytes([0x11; 16]), EnvironmentMode::Live);

    let mut resolver = InMemorySandboxAuthResolver::new();
    assert!(matches!(
        resolver.register_test_credential("pk_test_live1", "secret123456", live_tenant),
        Err(AppError::Validation { .. })
    ));
    assert!(matches!(
        resolver.register_test_credential("pk_live_12345", "secret123456", tenant_a),
        Err(AppError::Validation { .. })
    ));

    resolver
        .register_test_credential("pk_test_alpha1", "secret_alpha_123", tenant_a)
        .expect("register");

    let dbg = format!("{resolver:?}");
    assert!(dbg.contains("[REDACTED]"));
    assert!(!dbg.contains("$argon2id$"));
    assert!(!dbg.contains("secret_alpha_123"));

    assert_eq!(
        resolver
            .resolve_bearer("pk_test_alpha1.secret_alpha_123")
            .await
            .expect("valid"),
        tenant_a
    );
    assert!(matches!(
        resolver.resolve_bearer("pk_test_alpha1.wrong_secret").await,
        Err(AppError::Unauthorized(_))
    ));
    assert!(matches!(
        resolver
            .resolve_bearer("pk_test_other.secret_alpha_123")
            .await,
        Err(AppError::Unauthorized(_))
    ));
    assert!(matches!(
        resolver.resolve_bearer("malformed_no_dot").await,
        Err(AppError::Unauthorized(_))
    ));
}
