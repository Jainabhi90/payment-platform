//! Pure, read-only synthetic `Test`-mode reconciliation candidate evaluation (partial `REC-01` – `REC-04`).
//!
//! **Scope & Authority Notice:**
//! - Evaluates caller-supplied synthetic `Payment` records using explicit, caller-configured
//!   matching-key priorities, fee/tax tolerance, unconfigured-key handling, and timing SLA
//!   thresholds (no implicit production defaults).
//! - `ReconSourceProvenance` is a **caller-supplied synthetic classification only**, not
//!   cryptographic or database-verified evidence authority.
//! - All returned `ReconCandidateOutcome` values are **advisory candidate classifications only**:
//!   `auto_confirmed` is always `false`, never final, and never triggers settlement, ledger
//!   posting, or state transitions.
//! - Fails closed on `Live` mode, invalid config, missing/blank/whitespace-padded/oversized keys,
//!   ambiguous or conflicting configured keys, unverified provenance, scope mismatch, future
//!   timestamps, and unsupported record kinds (`Refund`, `Reversal`).

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    Currency, EnvironmentMode, MAX_MONEY_MINOR, Money, OperationId, TenantContext, TenantId, Uuid,
};

pub const MAX_RECON_CANDIDATES: usize = 10_000;
pub const MAX_RECON_KEY_BYTES: usize = 256;
pub const MAX_RECON_INPUT_BYTES: usize = 1_048_576;

/// Explicit matching key kinds ordered by caller-configured priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReconMatchKey {
    Utr,
    ProviderRef,
    OperationId,
    OrderRef,
}

impl ReconMatchKey {
    const ALL: [Self; 4] = [
        Self::Utr,
        Self::ProviderRef,
        Self::OperationId,
        Self::OrderRef,
    ];
}

/// PRD §3.5 reconciliation outcome vocabulary (advisory candidate labels only in this module).
///
/// Currently emitted by `evaluate_reconciliation_candidates`:
/// `CleanMatch`, `FeeTaxVariance`, `AmountVariance`, `TimingOpen`, `SettlementLate`,
/// and `MissingPayment`.
/// Reserved PRD §3.5 labels not emitted by this slice: `MissingSettlement`, `Duplicate`,
/// `RefundMismatch`, `DisputeUnposted`, `SettlementFailed`, `ReversalOverdue`, `SourceDataInvalid`.
/// Note: duplicate keys on either side intentionally fail closed with `ReconError::AmbiguousKey`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReconOutcome {
    CleanMatch,
    TimingOpen,
    SettlementLate,
    FeeTaxVariance,
    AmountVariance,
    MissingSettlement,
    MissingPayment,
    Duplicate,
    RefundMismatch,
    DisputeUnposted,
    SettlementFailed,
    ReversalOverdue,
    SourceDataInvalid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReconRecordKind {
    Payment,
    Refund,
    Reversal,
}

/// Caller-supplied synthetic provenance classification (not verified bank/DB authority).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReconSourceProvenance {
    VerifiedInternal,
    ValidatedSandboxImport,
    Unverified,
}

/// Explicit caller-supplied reconciliation policy (no implicit production defaults).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconPolicyConfig {
    pub key_priorities: Vec<ReconMatchKey>,
    pub fee_tax_tolerance_minor: i64,
    pub timing_open_sla_secs: u64,
    /// Explicit policy for keys present on a record outside `key_priorities`:
    /// `false` rejects unconfigured keys fail-closed; `true` explicitly ignores them.
    pub ignore_unconfigured_keys: bool,
}

impl ReconPolicyConfig {
    pub fn validate(&self) -> Result<(), ReconError> {
        if self.key_priorities.is_empty() {
            return Err(ReconError::InvalidConfig(
                "key_priorities must not be empty".to_owned(),
            ));
        }
        let mut seen = BTreeSet::new();
        for key in &self.key_priorities {
            if !seen.insert(*key) {
                return Err(ReconError::InvalidConfig(format!(
                    "duplicate key priority {key:?}"
                )));
            }
        }
        if self.fee_tax_tolerance_minor < 0 || self.fee_tax_tolerance_minor > MAX_MONEY_MINOR {
            return Err(ReconError::InvalidConfig(
                "fee_tax_tolerance_minor must be in 0..=MAX_MONEY_MINOR".to_owned(),
            ));
        }
        if self.timing_open_sla_secs == 0 {
            return Err(ReconError::InvalidConfig(
                "timing_open_sla_secs must be > 0".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconMatchKeys {
    pub utr: Option<String>,
    pub provider_ref: Option<String>,
    pub operation_id: Option<OperationId>,
    pub order_ref: Option<String>,
}

impl ReconMatchKeys {
    fn validate(
        &self,
        config: &ReconPolicyConfig,
        aggregate_bytes: &mut usize,
    ) -> Result<(), ReconError> {
        for (name, opt) in [
            ("utr", self.utr.as_deref()),
            ("provider_ref", self.provider_ref.as_deref()),
            ("order_ref", self.order_ref.as_deref()),
        ] {
            if let Some(val) = opt {
                if val.is_empty() || val != val.trim() {
                    return Err(ReconError::InvalidMatchKeys(format!(
                        "{name} must be non-empty without leading/trailing whitespace"
                    )));
                }
                if val.len() > MAX_RECON_KEY_BYTES {
                    return Err(ReconError::InvalidMatchKeys(format!(
                        "{name} exceeds {MAX_RECON_KEY_BYTES}-byte limit"
                    )));
                }
                *aggregate_bytes = aggregate_bytes
                    .checked_add(val.len())
                    .filter(|&n| n <= MAX_RECON_INPUT_BYTES)
                    .ok_or(ReconError::InputBytesExceeded {
                        max: MAX_RECON_INPUT_BYTES,
                    })?;
            }
        }
        if let Some(op_id) = self.operation_id {
            if op_id.as_uuid().is_nil() {
                return Err(ReconError::InvalidMatchKeys(
                    "operation_id must not be nil when present".to_owned(),
                ));
            }
            *aggregate_bytes = aggregate_bytes
                .checked_add(36)
                .filter(|&n| n <= MAX_RECON_INPUT_BYTES)
                .ok_or(ReconError::InputBytesExceeded {
                    max: MAX_RECON_INPUT_BYTES,
                })?;
        }

        let has_configured_key = config.key_priorities.iter().any(|k| self.has_key(*k));
        if !has_configured_key {
            return Err(ReconError::InvalidMatchKeys(
                "record must contain at least one key in configured key_priorities".to_owned(),
            ));
        }

        if !config.ignore_unconfigured_keys {
            for key in ReconMatchKey::ALL {
                if !config.key_priorities.contains(&key) && self.has_key(key) {
                    return Err(ReconError::InvalidMatchKeys(format!(
                        "unconfigured key {key:?} present while ignore_unconfigured_keys is false"
                    )));
                }
            }
        }
        Ok(())
    }

    const fn has_key(&self, key: ReconMatchKey) -> bool {
        match key {
            ReconMatchKey::Utr => self.utr.is_some(),
            ReconMatchKey::ProviderRef => self.provider_ref.is_some(),
            ReconMatchKey::OperationId => self.operation_id.is_some(),
            ReconMatchKey::OrderRef => self.order_ref.is_some(),
        }
    }

    fn key_string(&self, key: ReconMatchKey) -> Option<String> {
        match key {
            ReconMatchKey::Utr => self.utr.clone(),
            ReconMatchKey::ProviderRef => self.provider_ref.clone(),
            ReconMatchKey::OperationId => self.operation_id.map(|id| id.to_string()),
            ReconMatchKey::OrderRef => self.order_ref.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconExpectedRecord {
    pub id: Uuid,
    pub tenant_id: TenantId,
    pub mode: EnvironmentMode,
    pub kind: ReconRecordKind,
    pub provenance: ReconSourceProvenance,
    pub expected_amount: Money,
    pub occurred_at_epoch_secs: u64,
    pub keys: ReconMatchKeys,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconObservedRecord {
    pub id: Uuid,
    pub tenant_id: TenantId,
    pub mode: EnvironmentMode,
    pub kind: ReconRecordKind,
    pub provenance: ReconSourceProvenance,
    pub observed_amount: Money,
    pub reported_fee_tax: Option<Money>,
    pub occurred_at_epoch_secs: u64,
    pub keys: ReconMatchKeys,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconCandidateOutcome {
    pub expected_id: Option<Uuid>,
    pub observed_id: Option<Uuid>,
    /// Advisory classification only; never final.
    pub outcome: ReconOutcome,
    pub matched_by: Option<ReconMatchKey>,
    /// Signed `expected_amount - observed_amount` for matched pairs; `+expected_amount` for
    /// unmatched expected records (`TimingOpen`/`SettlementLate`); `+observed_amount` for
    /// unmatched observed records (`MissingPayment`, `expected_id: None`).
    pub variance_minor: i64,
    pub requires_manual_review: bool,
    /// Always `false` — pure candidate evaluation never auto-confirms finality.
    pub auto_confirmed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconEvaluationReport {
    pub tenant_id: TenantId,
    pub mode: EnvironmentMode,
    pub candidates: Vec<ReconCandidateOutcome>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconError {
    TestModeRequired,
    InvalidConfig(String),
    EmptyInputs,
    LimitExceeded {
        count: usize,
        max: usize,
    },
    InputBytesExceeded {
        max: usize,
    },
    ScopeMismatch,
    UnverifiedProvenance,
    UnsupportedRecordKind(ReconRecordKind),
    DuplicateRecordId(Uuid),
    InvalidAmount(String),
    InvalidTiming(String),
    InvalidMatchKeys(String),
    AmbiguousKey {
        key: ReconMatchKey,
        value: String,
    },
    ConflictingKeys {
        expected_id: Uuid,
        key: ReconMatchKey,
    },
}

/// Evaluates bounded synthetic `Test`-mode `Payment` reconciliation candidates against explicit config.
pub fn evaluate_reconciliation_candidates(
    ctx: &TenantContext,
    config: &ReconPolicyConfig,
    evaluation_now_epoch_secs: u64,
    expected: &[ReconExpectedRecord],
    observed: &[ReconObservedRecord],
) -> Result<ReconEvaluationReport, ReconError> {
    if ctx.mode() != EnvironmentMode::Test {
        return Err(ReconError::TestModeRequired);
    }
    config.validate()?;

    if expected.is_empty() && observed.is_empty() {
        return Err(ReconError::EmptyInputs);
    }
    if expected.len() > MAX_RECON_CANDIDATES {
        return Err(ReconError::LimitExceeded {
            count: expected.len(),
            max: MAX_RECON_CANDIDATES,
        });
    }
    if observed.len() > MAX_RECON_CANDIDATES {
        return Err(ReconError::LimitExceeded {
            count: observed.len(),
            max: MAX_RECON_CANDIDATES,
        });
    }

    let mut aggregate_bytes: usize = 0;
    let mut expected_ids = BTreeSet::new();
    for rec in expected {
        if rec.id.is_nil() {
            return Err(ReconError::InvalidMatchKeys(
                "expected record id must not be nil".to_owned(),
            ));
        }
        if !expected_ids.insert(rec.id) {
            return Err(ReconError::DuplicateRecordId(rec.id));
        }
        if rec.tenant_id != ctx.tenant_id() || rec.mode != EnvironmentMode::Test {
            return Err(ReconError::ScopeMismatch);
        }
        if rec.kind != ReconRecordKind::Payment {
            return Err(ReconError::UnsupportedRecordKind(rec.kind));
        }
        if rec.provenance == ReconSourceProvenance::Unverified {
            return Err(ReconError::UnverifiedProvenance);
        }
        if rec.expected_amount.currency() != Currency::Inr || rec.expected_amount.is_zero() {
            return Err(ReconError::InvalidAmount(
                "expected_amount must be strictly positive INR".to_owned(),
            ));
        }
        if rec.occurred_at_epoch_secs > evaluation_now_epoch_secs {
            return Err(ReconError::InvalidTiming(
                "expected occurred_at_epoch_secs exceeds evaluation_now_epoch_secs".to_owned(),
            ));
        }
        rec.keys.validate(config, &mut aggregate_bytes)?;
    }

    let mut observed_ids = BTreeSet::new();
    for rec in observed {
        if rec.id.is_nil() {
            return Err(ReconError::InvalidMatchKeys(
                "observed record id must not be nil".to_owned(),
            ));
        }
        if !observed_ids.insert(rec.id) {
            return Err(ReconError::DuplicateRecordId(rec.id));
        }
        if rec.tenant_id != ctx.tenant_id() || rec.mode != EnvironmentMode::Test {
            return Err(ReconError::ScopeMismatch);
        }
        if rec.kind != ReconRecordKind::Payment {
            return Err(ReconError::UnsupportedRecordKind(rec.kind));
        }
        if rec.provenance == ReconSourceProvenance::Unverified {
            return Err(ReconError::UnverifiedProvenance);
        }
        if rec.observed_amount.currency() != Currency::Inr || rec.observed_amount.is_zero() {
            return Err(ReconError::InvalidAmount(
                "observed_amount must be strictly positive INR".to_owned(),
            ));
        }
        if let Some(fee) = rec.reported_fee_tax
            && fee.currency() != Currency::Inr
        {
            return Err(ReconError::InvalidAmount(
                "reported_fee_tax must be INR".to_owned(),
            ));
        }
        if rec.occurred_at_epoch_secs > evaluation_now_epoch_secs {
            return Err(ReconError::InvalidTiming(
                "observed occurred_at_epoch_secs exceeds evaluation_now_epoch_secs".to_owned(),
            ));
        }
        rec.keys.validate(config, &mut aggregate_bytes)?;
    }

    // Build per-key indices for configured keys, failing closed on ambiguous duplicates.
    let mut obs_index: BTreeMap<(ReconMatchKey, String), usize> = BTreeMap::new();
    let mut exp_key_seen: BTreeSet<(ReconMatchKey, String)> = BTreeSet::new();

    for key in &config.key_priorities {
        for (idx, rec) in observed.iter().enumerate() {
            if let Some(val) = rec.keys.key_string(*key)
                && obs_index.insert((*key, val.clone()), idx).is_some()
            {
                return Err(ReconError::AmbiguousKey {
                    key: *key,
                    value: val,
                });
            }
        }
        for rec in expected {
            if let Some(val) = rec.keys.key_string(*key)
                && !exp_key_seen.insert((*key, val.clone()))
            {
                return Err(ReconError::AmbiguousKey {
                    key: *key,
                    value: val,
                });
            }
        }
    }

    let mut matched_obs = vec![false; observed.len()];
    let mut candidates = Vec::with_capacity(expected.len() + observed.len());

    for exp in expected {
        let mut chosen: Option<(ReconMatchKey, usize)> = None;
        for key in &config.key_priorities {
            if let Some(val) = exp.keys.key_string(*key)
                && let Some(&obs_idx) = obs_index.get(&(*key, val))
            {
                if let Some((_, first_idx)) = chosen {
                    if first_idx != obs_idx {
                        return Err(ReconError::ConflictingKeys {
                            expected_id: exp.id,
                            key: *key,
                        });
                    }
                } else {
                    chosen = Some((*key, obs_idx));
                }
            }
        }

        match chosen {
            Some((matched_key, obs_idx)) => {
                if matched_obs[obs_idx] {
                    return Err(ReconError::AmbiguousKey {
                        key: matched_key,
                        value: exp.keys.key_string(matched_key).unwrap_or_default(),
                    });
                }
                let obs = &observed[obs_idx];

                // Every configured secondary key present on BOTH sides must agree.
                for key in &config.key_priorities {
                    if let (Some(e_val), Some(o_val)) =
                        (exp.keys.key_string(*key), obs.keys.key_string(*key))
                        && e_val != o_val
                    {
                        return Err(ReconError::ConflictingKeys {
                            expected_id: exp.id,
                            key: *key,
                        });
                    }
                }

                matched_obs[obs_idx] = true;
                let delta = exp
                    .expected_amount
                    .amount_minor()
                    .checked_sub(obs.observed_amount.amount_minor())
                    .ok_or_else(|| ReconError::InvalidAmount("variance overflow".to_owned()))?;
                let (outcome, variance_minor, requires_manual_review) = if delta == 0 {
                    if obs.reported_fee_tax.is_some_and(|f| !f.is_zero()) {
                        (ReconOutcome::AmountVariance, 0, true)
                    } else {
                        (ReconOutcome::CleanMatch, 0, false)
                    }
                } else if let Some(fee) = obs.reported_fee_tax
                    && delta > 0
                    && fee.amount_minor() == delta
                    && delta <= config.fee_tax_tolerance_minor
                {
                    (ReconOutcome::FeeTaxVariance, delta, true)
                } else {
                    (ReconOutcome::AmountVariance, delta, true)
                };

                candidates.push(ReconCandidateOutcome {
                    expected_id: Some(exp.id),
                    observed_id: Some(obs.id),
                    outcome,
                    matched_by: Some(matched_key),
                    variance_minor,
                    requires_manual_review,
                    auto_confirmed: false,
                });
            }
            None => {
                let age = evaluation_now_epoch_secs - exp.occurred_at_epoch_secs;
                let outcome = if age <= config.timing_open_sla_secs {
                    ReconOutcome::TimingOpen
                } else {
                    ReconOutcome::SettlementLate
                };
                candidates.push(ReconCandidateOutcome {
                    expected_id: Some(exp.id),
                    observed_id: None,
                    outcome,
                    matched_by: None,
                    variance_minor: exp.expected_amount.amount_minor(),
                    requires_manual_review: outcome != ReconOutcome::TimingOpen,
                    auto_confirmed: false,
                });
            }
        }
    }

    for (obs_idx, obs) in observed.iter().enumerate() {
        if !matched_obs[obs_idx] {
            candidates.push(ReconCandidateOutcome {
                expected_id: None,
                observed_id: Some(obs.id),
                outcome: ReconOutcome::MissingPayment,
                matched_by: None,
                variance_minor: obs.observed_amount.amount_minor(),
                requires_manual_review: true,
                auto_confirmed: false,
            });
        }
    }

    Ok(ReconEvaluationReport {
        tenant_id: ctx.tenant_id(),
        mode: EnvironmentMode::Test,
        candidates,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_ctx() -> TenantContext {
        TenantContext::new(TenantId::from_bytes([0x11; 16]), EnvironmentMode::Test)
    }

    fn test_config() -> ReconPolicyConfig {
        ReconPolicyConfig {
            key_priorities: vec![
                ReconMatchKey::Utr,
                ReconMatchKey::ProviderRef,
                ReconMatchKey::OperationId,
                ReconMatchKey::OrderRef,
            ],
            fee_tax_tolerance_minor: 500,
            timing_open_sla_secs: 300,
            ignore_unconfigured_keys: false,
        }
    }

    fn exp_rec(
        ctx: &TenantContext,
        id_byte: u8,
        amount: i64,
        ts: u64,
        utr: Option<&str>,
        provider_ref: Option<&str>,
    ) -> ReconExpectedRecord {
        ReconExpectedRecord {
            id: Uuid::from_bytes([id_byte; 16]),
            tenant_id: ctx.tenant_id(),
            mode: ctx.mode(),
            kind: ReconRecordKind::Payment,
            provenance: ReconSourceProvenance::VerifiedInternal,
            expected_amount: Money::inr(amount).expect("inr"),
            occurred_at_epoch_secs: ts,
            keys: ReconMatchKeys {
                utr: utr.map(str::to_owned),
                provider_ref: provider_ref.map(str::to_owned),
                operation_id: None,
                order_ref: None,
            },
        }
    }

    fn obs_rec(
        ctx: &TenantContext,
        id_byte: u8,
        amount: i64,
        fee: Option<i64>,
        ts: u64,
        utr: Option<&str>,
        provider_ref: Option<&str>,
    ) -> ReconObservedRecord {
        ReconObservedRecord {
            id: Uuid::from_bytes([id_byte; 16]),
            tenant_id: ctx.tenant_id(),
            mode: ctx.mode(),
            kind: ReconRecordKind::Payment,
            provenance: ReconSourceProvenance::ValidatedSandboxImport,
            observed_amount: Money::inr(amount).expect("inr"),
            reported_fee_tax: fee.map(|f| Money::inr(f).expect("fee")),
            occurred_at_epoch_secs: ts,
            keys: ReconMatchKeys {
                utr: utr.map(str::to_owned),
                provider_ref: provider_ref.map(str::to_owned),
                operation_id: None,
                order_ref: None,
            },
        }
    }

    #[test]
    fn rejects_live_mode_invalid_config_scope_provenance_timing_and_unsupported_kinds() {
        let ctx = test_ctx();
        let live_ctx = TenantContext::new(ctx.tenant_id(), EnvironmentMode::Live);
        let cfg = test_config();
        let exp = [exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), None)];
        let obs = [obs_rec(&ctx, 2, 10_000, None, 100, Some("UTR1"), None)];

        assert_eq!(
            evaluate_reconciliation_candidates(&live_ctx, &cfg, 200, &exp, &obs),
            Err(ReconError::TestModeRequired)
        );
        assert_eq!(
            evaluate_reconciliation_candidates(
                &ctx,
                &ReconPolicyConfig {
                    key_priorities: vec![],
                    ..cfg.clone()
                },
                200,
                &exp,
                &obs
            ),
            Err(ReconError::InvalidConfig(
                "key_priorities must not be empty".to_owned()
            ))
        );

        let mut bad_prov = obs.clone();
        bad_prov[0].provenance = ReconSourceProvenance::Unverified;
        assert_eq!(
            evaluate_reconciliation_candidates(&ctx, &cfg, 200, &exp, &bad_prov),
            Err(ReconError::UnverifiedProvenance)
        );

        let mut other_tenant = obs.clone();
        other_tenant[0].tenant_id = TenantId::from_bytes([0x99; 16]);
        assert_eq!(
            evaluate_reconciliation_candidates(&ctx, &cfg, 200, &exp, &other_tenant),
            Err(ReconError::ScopeMismatch)
        );

        let future_obs = [obs_rec(&ctx, 2, 10_000, None, 201, Some("UTR1"), None)];
        assert!(matches!(
            evaluate_reconciliation_candidates(&ctx, &cfg, 200, &exp, &future_obs),
            Err(ReconError::InvalidTiming(_))
        ));

        let mut refund_exp = exp.clone();
        refund_exp[0].kind = ReconRecordKind::Refund;
        assert_eq!(
            evaluate_reconciliation_candidates(&ctx, &cfg, 200, &refund_exp, &obs),
            Err(ReconError::UnsupportedRecordKind(ReconRecordKind::Refund))
        );
    }

    #[test]
    fn enforces_precedence_tolerance_boundaries_timing_and_never_auto_confirms() {
        let ctx = test_ctx();
        let cfg = test_config();
        let exp = [
            exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), Some("PR1")),
            exp_rec(&ctx, 2, 10_000, 100, None, Some("PR2")),
            exp_rec(&ctx, 3, 10_000, 100, None, Some("PR3")),
            exp_rec(&ctx, 4, 10_000, 200, Some("UTR4"), None),
            exp_rec(&ctx, 5, 10_000, 199, Some("UTR5"), None),
        ];
        let obs = [
            obs_rec(&ctx, 11, 10_000, None, 105, Some("UTR1"), Some("PR1")),
            obs_rec(&ctx, 12, 9_500, Some(500), 105, None, Some("PR2")),
            obs_rec(&ctx, 13, 9_499, Some(501), 105, None, Some("PR3")),
            obs_rec(&ctx, 14, 7_000, None, 105, Some("UTR-ORPHAN"), None),
        ];

        let report = evaluate_reconciliation_candidates(&ctx, &cfg, 500, &exp, &obs).expect("ok");
        assert_eq!(report.candidates.len(), 6);
        assert!(report.candidates.iter().all(|c| !c.auto_confirmed));

        assert_eq!(report.candidates[0].outcome, ReconOutcome::CleanMatch);
        assert_eq!(report.candidates[0].matched_by, Some(ReconMatchKey::Utr));
        assert!(!report.candidates[0].requires_manual_review);

        assert_eq!(report.candidates[1].outcome, ReconOutcome::FeeTaxVariance);
        assert_eq!(report.candidates[1].variance_minor, 500);
        assert!(report.candidates[1].requires_manual_review);

        assert_eq!(report.candidates[2].outcome, ReconOutcome::AmountVariance);
        assert_eq!(report.candidates[2].variance_minor, 501);

        assert_eq!(report.candidates[3].outcome, ReconOutcome::TimingOpen);
        assert_eq!(report.candidates[4].outcome, ReconOutcome::SettlementLate);
        assert_eq!(report.candidates[5].outcome, ReconOutcome::MissingPayment);
    }

    #[test]
    fn fails_closed_on_ambiguous_or_conflicting_secondary_and_cross_row_keys() {
        let ctx = test_ctx();
        let cfg = test_config();

        // Ambiguous duplicate UTR on observed side
        let exp = [exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), None)];
        let dup_obs = [
            obs_rec(&ctx, 11, 10_000, None, 100, Some("UTR1"), None),
            obs_rec(&ctx, 12, 10_000, None, 100, Some("UTR1"), None),
        ];
        assert_eq!(
            evaluate_reconciliation_candidates(&ctx, &cfg, 200, &exp, &dup_obs),
            Err(ReconError::AmbiguousKey {
                key: ReconMatchKey::Utr,
                value: "UTR1".to_owned(),
            })
        );

        // Same-pair secondary key conflict: UTR matches, ProviderRef X != Y (even when Y is nowhere else)
        let sec_exp = [exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), Some("PR-X"))];
        let sec_obs = [obs_rec(
            &ctx,
            11,
            10_000,
            None,
            100,
            Some("UTR1"),
            Some("PR-Y"),
        )];
        assert_eq!(
            evaluate_reconciliation_candidates(&ctx, &cfg, 200, &sec_exp, &sec_obs),
            Err(ReconError::ConflictingKeys {
                expected_id: Uuid::from_bytes([1; 16]),
                key: ReconMatchKey::ProviderRef,
            })
        );

        // Reverse-priority secondary key conflict: ProviderRef matches, UTR A != B
        let rev_cfg = ReconPolicyConfig {
            key_priorities: vec![ReconMatchKey::ProviderRef, ReconMatchKey::Utr],
            ..cfg.clone()
        };
        let rev_exp = [exp_rec(&ctx, 1, 10_000, 100, Some("UTR-A"), Some("PR-1"))];
        let rev_obs = [obs_rec(
            &ctx,
            11,
            10_000,
            None,
            100,
            Some("UTR-B"),
            Some("PR-1"),
        )];
        assert_eq!(
            evaluate_reconciliation_candidates(&ctx, &rev_cfg, 200, &rev_exp, &rev_obs),
            Err(ReconError::ConflictingKeys {
                expected_id: Uuid::from_bytes([1; 16]),
                key: ReconMatchKey::Utr,
            })
        );

        // Cross-row conflict: expected UTR1 -> obs 11, ProviderRef PR2 -> obs 12
        let conf_exp = [exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), Some("PR2"))];
        let conf_obs = [
            obs_rec(&ctx, 11, 10_000, None, 100, Some("UTR1"), None),
            obs_rec(&ctx, 12, 10_000, None, 100, None, Some("PR2")),
        ];
        assert_eq!(
            evaluate_reconciliation_candidates(&ctx, &cfg, 200, &conf_exp, &conf_obs),
            Err(ReconError::ConflictingKeys {
                expected_id: Uuid::from_bytes([1; 16]),
                key: ReconMatchKey::ProviderRef,
            })
        );
    }

    #[test]
    fn enforces_configured_key_presence_unconfigured_policy_whitespace_and_byte_bounds() {
        let ctx = test_ctx();
        let utr_only_strict = ReconPolicyConfig {
            key_priorities: vec![ReconMatchKey::Utr],
            fee_tax_tolerance_minor: 500,
            timing_open_sla_secs: 300,
            ignore_unconfigured_keys: false,
        };

        // Record containing only unconfigured ProviderRef fails closed (not TimingOpen)
        let exp_unconfigured_only = [exp_rec(&ctx, 1, 10_000, 100, None, Some("PR1"))];
        let obs_ok = [obs_rec(&ctx, 2, 10_000, None, 100, Some("UTR1"), None)];
        assert!(matches!(
            evaluate_reconciliation_candidates(
                &ctx,
                &utr_only_strict,
                200,
                &exp_unconfigured_only,
                &obs_ok
            ),
            Err(ReconError::InvalidMatchKeys(_))
        ));

        // Record with UTR + unconfigured ProviderRef rejected when ignore_unconfigured_keys = false,
        // allowed when ignore_unconfigured_keys = true
        let exp_both = [exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), Some("PR1"))];
        assert!(matches!(
            evaluate_reconciliation_candidates(&ctx, &utr_only_strict, 200, &exp_both, &obs_ok),
            Err(ReconError::InvalidMatchKeys(_))
        ));
        let utr_only_ignore = ReconPolicyConfig {
            ignore_unconfigured_keys: true,
            ..utr_only_strict
        };
        assert!(
            evaluate_reconciliation_candidates(&ctx, &utr_only_ignore, 200, &exp_both, &obs_ok)
                .is_ok()
        );

        // Whitespace-padded key rejected (no hidden trim collision)
        let ws_exp = [exp_rec(&ctx, 1, 10_000, 100, Some("UTR1 "), None)];
        assert!(matches!(
            evaluate_reconciliation_candidates(&ctx, &test_config(), 200, &ws_exp, &obs_ok),
            Err(ReconError::InvalidMatchKeys(_))
        ));

        // Exact 256-byte key passes; 257-byte key fails
        let key_256 = "u".repeat(MAX_RECON_KEY_BYTES);
        let key_257 = "u".repeat(MAX_RECON_KEY_BYTES + 1);
        let exp_256 = [exp_rec(&ctx, 1, 10_000, 100, Some(&key_256), None)];
        let obs_256 = [obs_rec(&ctx, 2, 10_000, None, 100, Some(&key_256), None)];
        assert!(
            evaluate_reconciliation_candidates(&ctx, &test_config(), 200, &exp_256, &obs_256)
                .is_ok()
        );

        let exp_257 = [exp_rec(&ctx, 1, 10_000, 100, Some(&key_257), None)];
        assert!(matches!(
            evaluate_reconciliation_candidates(&ctx, &test_config(), 200, &exp_257, &obs_256),
            Err(ReconError::InvalidMatchKeys(_))
        ));

        // Aggregate key bytes > 1 MiB (4,100 * 256 = 1,049,600 > 1,048,576) fails closed
        let large_exp: Vec<ReconExpectedRecord> = (0..4100_u32)
            .map(|i| {
                let mut id_bytes = [0_u8; 16];
                id_bytes[..4].copy_from_slice(&i.to_le_bytes());
                id_bytes[15] = 1;
                let k = format!("u-{i:04}-{}", "x".repeat(249));
                ReconExpectedRecord {
                    id: Uuid::from_bytes(id_bytes),
                    tenant_id: ctx.tenant_id(),
                    mode: ctx.mode(),
                    kind: ReconRecordKind::Payment,
                    provenance: ReconSourceProvenance::VerifiedInternal,
                    expected_amount: Money::inr(100).expect("inr"),
                    occurred_at_epoch_secs: 100,
                    keys: ReconMatchKeys {
                        utr: Some(k),
                        provider_ref: None,
                        operation_id: None,
                        order_ref: None,
                    },
                }
            })
            .collect();
        assert_eq!(
            evaluate_reconciliation_candidates(&ctx, &test_config(), 200, &large_exp, &[]),
            Err(ReconError::InputBytesExceeded {
                max: MAX_RECON_INPUT_BYTES
            })
        );
    }

    #[test]
    fn handles_operation_id_keys_and_zero_delta_with_nonzero_fee_tax() {
        let ctx = test_ctx();
        let op1 = OperationId::from_bytes([0xaa; 16]);
        let op2 = OperationId::from_bytes([0xbb; 16]);

        // OperationId-only configured matching succeeds
        let op_only_cfg = ReconPolicyConfig {
            key_priorities: vec![ReconMatchKey::OperationId],
            fee_tax_tolerance_minor: 500,
            timing_open_sla_secs: 300,
            ignore_unconfigured_keys: false,
        };
        let mut op_exp = exp_rec(&ctx, 1, 10_000, 100, None, None);
        op_exp.keys.operation_id = Some(op1);
        let mut op_obs = obs_rec(&ctx, 2, 10_000, None, 100, None, None);
        op_obs.keys.operation_id = Some(op1);

        let report =
            evaluate_reconciliation_candidates(&ctx, &op_only_cfg, 200, &[op_exp], &[op_obs])
                .expect("OperationId-only match should succeed");
        assert_eq!(report.candidates[0].outcome, ReconOutcome::CleanMatch);
        assert_eq!(
            report.candidates[0].matched_by,
            Some(ReconMatchKey::OperationId)
        );

        // Strict unconfigured OperationId is rejected when ignore_unconfigured_keys = false,
        // and allowed when ignore_unconfigured_keys = true
        let utr_strict = ReconPolicyConfig {
            key_priorities: vec![ReconMatchKey::Utr],
            fee_tax_tolerance_minor: 500,
            timing_open_sla_secs: 300,
            ignore_unconfigured_keys: false,
        };
        let mut unconf_exp = exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), None);
        unconf_exp.keys.operation_id = Some(op1);
        let ok_obs = [obs_rec(&ctx, 2, 10_000, None, 100, Some("UTR1"), None)];
        assert!(matches!(
            evaluate_reconciliation_candidates(
                &ctx,
                &utr_strict,
                200,
                std::slice::from_ref(&unconf_exp),
                &ok_obs
            ),
            Err(ReconError::InvalidMatchKeys(_))
        ));
        let utr_ignore = ReconPolicyConfig {
            ignore_unconfigured_keys: true,
            ..utr_strict
        };
        assert!(
            evaluate_reconciliation_candidates(&ctx, &utr_ignore, 200, &[unconf_exp], &ok_obs)
                .is_ok()
        );

        // Configured secondary conflicting OperationId fails closed
        let mut sec_exp = exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), None);
        sec_exp.keys.operation_id = Some(op1);
        let mut sec_obs = obs_rec(&ctx, 2, 10_000, None, 100, Some("UTR1"), None);
        sec_obs.keys.operation_id = Some(op2);
        assert_eq!(
            evaluate_reconciliation_candidates(&ctx, &test_config(), 200, &[sec_exp], &[sec_obs]),
            Err(ReconError::ConflictingKeys {
                expected_id: Uuid::from_bytes([1; 16]),
                key: ReconMatchKey::OperationId,
            })
        );

        // delta == 0 with nonzero reported_fee_tax requires manual review (not CleanMatch)
        let fee_exp = [exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), None)];
        let fee_obs = [obs_rec(&ctx, 2, 10_000, Some(100), 100, Some("UTR1"), None)];
        let fee_report =
            evaluate_reconciliation_candidates(&ctx, &test_config(), 200, &fee_exp, &fee_obs)
                .expect("zero delta with nonzero fee returns advisory review-required outcome");
        assert_eq!(
            fee_report.candidates[0].outcome,
            ReconOutcome::AmountVariance
        );
        assert_eq!(fee_report.candidates[0].variance_minor, 0);
        assert!(fee_report.candidates[0].requires_manual_review);
        assert!(!fee_report.candidates[0].auto_confirmed);
    }
}
