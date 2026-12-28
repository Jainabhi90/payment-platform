//! Focused tests for Argon2id credential hashing and `InMemorySandboxAuthResolver` (`AUTH-01`).

use api::{InMemorySandboxAuthResolver, hash_secret_argon2id, verify_secret_argon2id};
use application::{AppError, AuthResolver};
use domain::{EnvironmentMode, TenantContext, TenantId};

#[test]
fn argon2id_hash_verify_parameter_profile_and_length_bounds() {
    let secret = "unit-test-passphrase";
    let hash = hash_secret_argon2id(secret).expect("hash");
    assert!(hash.starts_with("$argon2id$v=19$"));
    assert!(verify_secret_argon2id(secret, &hash));
    assert!(!verify_secret_argon2id("wrong_secret", &hash));
    assert!(!verify_secret_argon2id("", &hash));
    assert!(!verify_secret_argon2id(secret, "not-a-phc-hash"));

    // Reject non-Argon2id algorithm, wrong version, and non-default parameter profiles
    let argon2i = hash.replacen("$argon2id$", "$argon2i$", 1);
    assert!(!verify_secret_argon2id(secret, &argon2i));
    let wrong_ver = hash.replacen("v=19$", "v=16$", 1);
    assert!(!verify_secret_argon2id(secret, &wrong_ver));
    let bloated_params = hash.replacen("m=19456,t=2,p=1", "m=1048576,t=10,p=4", 1);
    assert!(!verify_secret_argon2id(secret, &bloated_params));

    // Leading/trailing whitespace & oversize secrets/hashes rejected fail-closed
    assert!(matches!(
        hash_secret_argon2id("   "),
        Err(AppError::Validation { .. })
    ));
    assert!(matches!(
        hash_secret_argon2id("secret "),
        Err(AppError::Validation { .. })
    ));
    assert!(matches!(
        hash_secret_argon2id(" secret"),
        Err(AppError::Validation { .. })
    ));
    let huge_secret = "a".repeat(257);
    assert!(matches!(
        hash_secret_argon2id(&huge_secret),
        Err(AppError::Validation { .. })
    ));
    assert!(!verify_secret_argon2id(&huge_secret, &hash));
    assert!(!verify_secret_argon2id(secret, &"a".repeat(257)));
}

#[tokio::test]
async fn sandbox_auth_resolver_enforces_grammar_uniqueness_redaction_and_max_bounds() {
    let tenant_a = TenantContext::new(TenantId::from_bytes([0x11; 16]), EnvironmentMode::Test);
    let tenant_b = TenantContext::new(TenantId::from_bytes([0x22; 16]), EnvironmentMode::Test);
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
    assert!(matches!(
        resolver.register_test_credential("pk_test_alpha1", "secret_space ", tenant_a),
        Err(AppError::Validation { .. })
    ));

    // Dotted secrets are permitted and preserved via split_once('.').
    resolver
        .register_test_credential("pk_test_alpha1", "sec.with.dots", tenant_a)
        .expect("register dotted");

    // Maximum combined valid length: 64-byte prefix + '.' + 256-byte secret = 321 bytes.
    let max_prefix = format!("pk_test_{}", "p".repeat(56));
    assert_eq!(max_prefix.len(), 64);
    let max_secret = "s".repeat(256);
    resolver
        .register_test_credential(&max_prefix, &max_secret, tenant_a)
        .expect("register max");
    let max_token = format!("{max_prefix}.{max_secret}");
    assert_eq!(max_token.len(), 321);
    assert_eq!(
        resolver
            .resolve_bearer(&max_token)
            .await
            .expect("max valid"),
        tenant_a
    );

    // 322-byte token (exceeds 321) rejected.
    let too_long_token = format!("{max_prefix}.{max_secret}x");
    assert_eq!(too_long_token.len(), 322);
    assert!(matches!(
        resolver.resolve_bearer(&too_long_token).await,
        Err(AppError::Unauthorized(_))
    ));

    // Duplicate prefix rejected both same-tenant and cross-tenant.
    assert!(matches!(
        resolver.register_test_credential("pk_test_alpha1", "other_secret_123", tenant_a),
        Err(AppError::IdempotencyConflict)
    ));
    assert!(matches!(
        resolver.register_test_credential("pk_test_alpha1", "other_secret_123", tenant_b),
        Err(AppError::IdempotencyConflict)
    ));

    let dbg = format!("{resolver:?}");
    assert!(dbg.contains("[REDACTED]"));
    assert!(!dbg.contains("$argon2id$"));
    assert!(!dbg.contains("sec.with.dots"));

    assert_eq!(
        resolver
            .resolve_bearer("pk_test_alpha1.sec.with.dots")
            .await
            .expect("valid dotted"),
        tenant_a
    );
    // Trailing whitespace on bearer token is not trimmed away and must fail.
    assert!(matches!(
        resolver
            .resolve_bearer("pk_test_alpha1.sec.with.dots ")
            .await,
        Err(AppError::Unauthorized(_))
    ));
    assert!(matches!(
        resolver.resolve_bearer("pk_test_alpha1.wrong_secret").await,
        Err(AppError::Unauthorized(_))
    ));
    assert!(matches!(
        resolver.resolve_bearer("pk_test_other.sec.with.dots").await,
        Err(AppError::Unauthorized(_))
    ));
    assert!(matches!(
        resolver.resolve_bearer("malformed_no_dot").await,
        Err(AppError::Unauthorized(_))
    ));
}
