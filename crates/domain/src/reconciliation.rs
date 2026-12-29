//! Pure, read-only synthetic `Test`-mode reconciliation candidate evaluation (`REC-01` – `REC-04`).
//!
//! **Scope Notice:** Evaluates caller-supplied validated synthetic records using explicit,
//! caller-configured matching-key priorities, tolerances, and timing thresholds (no implicit
//! production defaults). Produces transparent candidate outcomes (`auto_confirmed = false`)
//! and fails closed on missing/conflicting/ambiguous keys, invalid config, unverified
//! provenance, scope mismatch, or invalid timing. Never auto-confirms matches, triggers
//! settlement, posts ledger entries, or asserts finality.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    Currency, EnvironmentMode, MAX_MONEY_MINOR, Money, OperationId, TenantContext, TenantId, Uuid,
};

pub const MAX_RECON_CANDIDATES: usize = 10_000;

/// Explicit matching key kinds ordered by caller-configured priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReconMatchKey {
    Utr,
    ProviderRef,
    OperationId,
    OrderRef,
}

/// All 13 PRD §3.5 reconciliation outcomes.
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
    fn validate(&self) -> Result<(), ReconError> {
        for (name, opt) in [
            ("utr", self.utr.as_deref()),
            ("provider_ref", self.provider_ref.as_deref()),
            ("order_ref", self.order_ref.as_deref()),
        ] {
            if let Some(val) = opt
                && val.trim().is_empty()
            {
                return Err(ReconError::InvalidMatchKeys(format!(
                    "{name} must not be blank when present"
                )));
            }
        }
        if let Some(op_id) = self.operation_id
            && op_id.as_uuid().is_nil()
        {
            return Err(ReconError::InvalidMatchKeys(
                "operation_id must not be nil when present".to_owned(),
            ));
        }
        if self.utr.is_none()
            && self.provider_ref.is_none()
            && self.operation_id.is_none()
            && self.order_ref.is_none()
        {
            return Err(ReconError::InvalidMatchKeys(
                "at least one reconciliation match key must be present".to_owned(),
            ));
        }
        Ok(())
    }

    fn key_value(&self, key: ReconMatchKey) -> Option<String> {
        match key {
            ReconMatchKey::Utr => self.utr.as_deref().map(|s| s.trim().to_owned()),
            ReconMatchKey::ProviderRef => self.provider_ref.as_deref().map(|s| s.trim().to_owned()),
            ReconMatchKey::OperationId => self.operation_id.map(|id| id.to_string()),
            ReconMatchKey::OrderRef => self.order_ref.as_deref().map(|s| s.trim().to_owned()),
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
    pub outcome: ReconOutcome,
    pub matched_by: Option<ReconMatchKey>,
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
    ScopeMismatch,
    UnverifiedProvenance,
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

/// Evaluates bounded synthetic `Test`-mode reconciliation candidates against explicit config.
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
        rec.keys.validate()?;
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
        rec.keys.validate()?;
    }

    // Build per-key indices for both expected and observed, failing closed on ambiguous duplicate keys.
    let mut obs_index: BTreeMap<(ReconMatchKey, String), usize> = BTreeMap::new();
    let mut exp_key_seen: BTreeSet<(ReconMatchKey, String)> = BTreeSet::new();

    for key in &config.key_priorities {
        for (idx, rec) in observed.iter().enumerate() {
            if let Some(val) = rec.keys.key_value(*key)
                && obs_index.insert((*key, val.clone()), idx).is_some()
            {
                return Err(ReconError::AmbiguousKey {
                    key: *key,
                    value: val,
                });
            }
        }
        for rec in expected {
            if let Some(val) = rec.keys.key_value(*key)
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
            if let Some(val) = exp.keys.key_value(*key)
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
                        value: exp.keys.key_value(matched_key).unwrap_or_default(),
                    });
                }
                matched_obs[obs_idx] = true;
                let obs = &observed[obs_idx];

                let (outcome, variance_minor, requires_manual_review) = if exp.kind != obs.kind {
                    let delta = exp
                        .expected_amount
                        .amount_minor()
                        .checked_sub(obs.observed_amount.amount_minor())
                        .ok_or_else(|| ReconError::InvalidAmount("variance overflow".to_owned()))?;
                    (ReconOutcome::RefundMismatch, delta, true)
                } else {
                    let delta = exp
                        .expected_amount
                        .amount_minor()
                        .checked_sub(obs.observed_amount.amount_minor())
                        .ok_or_else(|| ReconError::InvalidAmount("variance overflow".to_owned()))?;
                    if delta == 0 {
                        (ReconOutcome::CleanMatch, 0, false)
                    } else if let Some(fee) = obs.reported_fee_tax
                        && delta > 0
                        && fee.amount_minor() == delta
                        && delta <= config.fee_tax_tolerance_minor
                    {
                        (ReconOutcome::FeeTaxVariance, delta, true)
                    } else {
                        (ReconOutcome::AmountVariance, delta, true)
                    }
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
                    match exp.kind {
                        ReconRecordKind::Payment => ReconOutcome::SettlementLate,
                        ReconRecordKind::Refund | ReconRecordKind::Reversal => {
                            ReconOutcome::ReversalOverdue
                        }
                    }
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
    fn rejects_live_mode_invalid_config_scope_provenance_and_future_timing() {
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
    }

    #[test]
    fn enforces_precedence_tolerance_boundaries_timing_and_never_auto_confirms() {
        let ctx = test_ctx();
        let cfg = test_config();
        let exp = [
            // 1. Clean match by Utr (higher priority than ProviderRef)
            exp_rec(&ctx, 1, 10_000, 100, Some("UTR1"), Some("PR1")),
            // 2. FeeTaxVariance right at tolerance boundary (500 == 500)
            exp_rec(&ctx, 2, 10_000, 100, None, Some("PR2")),
            // 3. AmountVariance just above tolerance boundary (501 > 500)
            exp_rec(&ctx, 3, 10_000, 100, None, Some("PR3")),
            // 4. TimingOpen right at SLA boundary (500 - 200 == 300)
            exp_rec(&ctx, 4, 10_000, 200, Some("UTR4"), None),
            // 5. SettlementLate just past SLA boundary (500 - 199 == 301)
            exp_rec(&ctx, 5, 10_000, 199, Some("UTR5"), None),
        ];
        let obs = [
            obs_rec(&ctx, 11, 10_000, None, 105, Some("UTR1"), Some("PR1")),
            obs_rec(&ctx, 12, 9_500, Some(500), 105, None, Some("PR2")),
            obs_rec(&ctx, 13, 9_499, Some(501), 105, None, Some("PR3")),
            // Unmatched observation -> MissingPayment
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
    fn fails_closed_on_ambiguous_or_conflicting_keys() {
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

        // Conflicting keys: expected UTR1 -> obs 11, ProviderRef PR2 -> obs 12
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
}
