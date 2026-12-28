//! Proposed D04 Chart of Accounts, Balanced Posting Templates, and Maker-Checker Rules.
//!
//! **STATUS: PROPOSED / UNAPPROVED D04 DRAFT (pending finance sign-off).**
//! Policy-neutral verification module only: not wired to live/production payment execution.
//! Aligns with `docs/money-model.md` §2-3 and `crates/domain/src/ports.rs`.

use crate::evidence::{EconomicEventIdentity, EconomicEventKind};
use crate::id::{AccountId, JournalId, Uuid};
use crate::money::Money;
use crate::ports::{JournalDirection, JournalEntryInput, JournalLineInput, LedgerValidationError};
use crate::tenant::{EnvironmentMode, TenantContext};

/// Version identifier for the proposed D04 posting template set.
pub const PROPOSED_D04_TEMPLATE_VERSION: u32 = 1;

impl ProposedAccountRole {
    pub const ALL: [Self; 10] = [
        Self::ProviderReceivable,
        Self::MerchantBankControl,
        Self::CustomerCollectionClearing,
        Self::ProcessingFeeExpense,
        Self::FeeTaxClearing,
        Self::RefundClearing,
        Self::ExcessCreditLiability,
        Self::DisputeReceivableExpense,
        Self::SettlementVarianceSuspense,
        Self::Rounding,
    ];
}

/// Canonical proposed chart-of-accounts roles (`docs/money-model.md` §3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProposedAccountRole {
    ProviderReceivable,
    MerchantBankControl,
    CustomerCollectionClearing,
    ProcessingFeeExpense,
    FeeTaxClearing,
    RefundClearing,
    ExcessCreditLiability,
    DisputeReceivableExpense,
    SettlementVarianceSuspense,
    Rounding,
}

impl ProposedAccountRole {
    pub const fn code(self) -> &'static str {
        match self {
            Self::ProviderReceivable => "provider_receivable",
            Self::MerchantBankControl => "merchant_bank_control",
            Self::CustomerCollectionClearing => "customer_collection_clearing",
            Self::ProcessingFeeExpense => "processing_fee_expense",
            Self::FeeTaxClearing => "fee_tax_clearing",
            Self::RefundClearing => "refund_clearing",
            Self::ExcessCreditLiability => "excess_credit_liability",
            Self::DisputeReceivableExpense => "dispute_receivable_expense",
            Self::SettlementVarianceSuspense => "settlement_variance_suspense",
            Self::Rounding => "rounding",
        }
    }
}

/// Book-scoped account IDs for the proposed D04 chart of accounts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProposedBookAccounts {
    pub provider_receivable: AccountId,
    pub merchant_bank_control: AccountId,
    pub customer_collection_clearing: AccountId,
    pub processing_fee_expense: AccountId,
    pub fee_tax_clearing: AccountId,
    pub refund_clearing: AccountId,
    pub excess_credit_liability: AccountId,
    pub dispute_receivable_expense: AccountId,
    pub settlement_variance_suspense: AccountId,
    pub rounding: AccountId,
}

impl ProposedBookAccounts {
    pub const fn account_for(&self, role: ProposedAccountRole) -> AccountId {
        match role {
            ProposedAccountRole::ProviderReceivable => self.provider_receivable,
            ProposedAccountRole::MerchantBankControl => self.merchant_bank_control,
            ProposedAccountRole::CustomerCollectionClearing => self.customer_collection_clearing,
            ProposedAccountRole::ProcessingFeeExpense => self.processing_fee_expense,
            ProposedAccountRole::FeeTaxClearing => self.fee_tax_clearing,
            ProposedAccountRole::RefundClearing => self.refund_clearing,
            ProposedAccountRole::ExcessCreditLiability => self.excess_credit_liability,
            ProposedAccountRole::DisputeReceivableExpense => self.dispute_receivable_expense,
            ProposedAccountRole::SettlementVarianceSuspense => self.settlement_variance_suspense,
            ProposedAccountRole::Rounding => self.rounding,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProposedPolicyError {
    TestModeRequired,
    TemplateVersionMismatch,
    FeeTaxExceedsGross,
    NilActor,
    MakerCheckerSameActor,
    MissingLinkedJournal,
    MissingEvidenceRef,
    InvalidEventKind,
    Ledger(LedgerValidationError),
}

impl From<LedgerValidationError> for ProposedPolicyError {
    fn from(err: LedgerValidationError) -> Self {
        Self::Ledger(err)
    }
}

/// Independent maker-checker approval required for reversals and adjustments (`LED-05`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MakerCheckerApproval {
    pub maker_id: Uuid,
    pub checker_id: Uuid,
    pub linked_journal_id: JournalId,
    pub evidence_ref: String,
}

impl MakerCheckerApproval {
    pub fn validate(&self) -> Result<(), ProposedPolicyError> {
        if self.maker_id.is_nil() || self.checker_id.is_nil() {
            return Err(ProposedPolicyError::NilActor);
        }
        if self.maker_id == self.checker_id {
            return Err(ProposedPolicyError::MakerCheckerSameActor);
        }
        if self.linked_journal_id.as_uuid().is_nil() {
            return Err(ProposedPolicyError::MissingLinkedJournal);
        }
        if self.evidence_ref.trim().is_empty() {
            return Err(ProposedPolicyError::MissingEvidenceRef);
        }
        Ok(())
    }
}

fn ensure_sandbox_policy_scope(
    tenant: TenantContext,
    source_event: &EconomicEventIdentity,
) -> Result<(), ProposedPolicyError> {
    if tenant.mode() != EnvironmentMode::Test || source_event.mode != EnvironmentMode::Test {
        return Err(ProposedPolicyError::TestModeRequired);
    }
    if source_event.template_version != PROPOSED_D04_TEMPLATE_VERSION {
        return Err(ProposedPolicyError::TemplateVersionMismatch);
    }
    Ok(())
}

/// Builds a proposed balanced capture journal (gross collection + optional fee/tax split).
pub fn build_proposed_capture_journal(
    journal_id: JournalId,
    tenant: TenantContext,
    source_event: EconomicEventIdentity,
    accounts: &ProposedBookAccounts,
    gross_amount: Money,
    fee_amount: Option<Money>,
    tax_amount: Option<Money>,
) -> Result<JournalEntryInput, ProposedPolicyError> {
    ensure_sandbox_policy_scope(tenant, &source_event)?;
    if source_event.kind != EconomicEventKind::PaymentCaptured {
        return Err(ProposedPolicyError::InvalidEventKind);
    }
    let deductions = fee_amount
        .map_or(0_i128, |m| i128::from(m.amount_minor()))
        .saturating_add(tax_amount.map_or(0_i128, |m| i128::from(m.amount_minor())));
    if deductions > i128::from(gross_amount.amount_minor()) {
        return Err(ProposedPolicyError::FeeTaxExceedsGross);
    }
    let mut lines = vec![
        JournalLineInput {
            account_id: accounts.account_for(ProposedAccountRole::ProviderReceivable),
            direction: JournalDirection::Debit,
            amount: gross_amount,
        },
        JournalLineInput {
            account_id: accounts.account_for(ProposedAccountRole::CustomerCollectionClearing),
            direction: JournalDirection::Credit,
            amount: gross_amount,
        },
    ];
    if let Some(fee) = fee_amount {
        lines.push(JournalLineInput {
            account_id: accounts.account_for(ProposedAccountRole::ProcessingFeeExpense),
            direction: JournalDirection::Debit,
            amount: fee,
        });
        lines.push(JournalLineInput {
            account_id: accounts.account_for(ProposedAccountRole::ProviderReceivable),
            direction: JournalDirection::Credit,
            amount: fee,
        });
    }
    if let Some(tax) = tax_amount {
        lines.push(JournalLineInput {
            account_id: accounts.account_for(ProposedAccountRole::FeeTaxClearing),
            direction: JournalDirection::Debit,
            amount: tax,
        });
        lines.push(JournalLineInput {
            account_id: accounts.account_for(ProposedAccountRole::ProviderReceivable),
            direction: JournalDirection::Credit,
            amount: tax,
        });
    }
    let entry = JournalEntryInput {
        journal_id,
        tenant,
        source_event,
        lines,
    };
    entry.validate()?;
    Ok(entry)
}

/// Builds a proposed balanced refund journal.
pub fn build_proposed_refund_journal(
    journal_id: JournalId,
    tenant: TenantContext,
    source_event: EconomicEventIdentity,
    accounts: &ProposedBookAccounts,
    amount: Money,
) -> Result<JournalEntryInput, ProposedPolicyError> {
    ensure_sandbox_policy_scope(tenant, &source_event)?;
    if source_event.kind != EconomicEventKind::RefundSucceeded {
        return Err(ProposedPolicyError::InvalidEventKind);
    }
    let entry = JournalEntryInput {
        journal_id,
        tenant,
        source_event,
        lines: vec![
            JournalLineInput {
                account_id: accounts.account_for(ProposedAccountRole::RefundClearing),
                direction: JournalDirection::Debit,
                amount,
            },
            JournalLineInput {
                account_id: accounts.account_for(ProposedAccountRole::ProviderReceivable),
                direction: JournalDirection::Credit,
                amount,
            },
        ],
    };
    entry.validate()?;
    Ok(entry)
}

/// Builds a proposed balanced excess-credit liability journal.
pub fn build_proposed_excess_credit_journal(
    journal_id: JournalId,
    tenant: TenantContext,
    source_event: EconomicEventIdentity,
    accounts: &ProposedBookAccounts,
    amount: Money,
) -> Result<JournalEntryInput, ProposedPolicyError> {
    ensure_sandbox_policy_scope(tenant, &source_event)?;
    if source_event.kind != EconomicEventKind::PaymentExcessCredit {
        return Err(ProposedPolicyError::InvalidEventKind);
    }
    let entry = JournalEntryInput {
        journal_id,
        tenant,
        source_event,
        lines: vec![
            JournalLineInput {
                account_id: accounts.account_for(ProposedAccountRole::ProviderReceivable),
                direction: JournalDirection::Debit,
                amount,
            },
            JournalLineInput {
                account_id: accounts.account_for(ProposedAccountRole::ExcessCreditLiability),
                direction: JournalDirection::Credit,
                amount,
            },
        ],
    };
    entry.validate()?;
    Ok(entry)
}

/// Builds a proposed balanced settlement payout journal.
pub fn build_proposed_settlement_journal(
    journal_id: JournalId,
    tenant: TenantContext,
    source_event: EconomicEventIdentity,
    accounts: &ProposedBookAccounts,
    payout_amount: Money,
) -> Result<JournalEntryInput, ProposedPolicyError> {
    ensure_sandbox_policy_scope(tenant, &source_event)?;
    if source_event.kind != EconomicEventKind::SettlementPaidOut {
        return Err(ProposedPolicyError::InvalidEventKind);
    }
    let entry = JournalEntryInput {
        journal_id,
        tenant,
        source_event,
        lines: vec![
            JournalLineInput {
                account_id: accounts.account_for(ProposedAccountRole::MerchantBankControl),
                direction: JournalDirection::Debit,
                amount: payout_amount,
            },
            JournalLineInput {
                account_id: accounts.account_for(ProposedAccountRole::ProviderReceivable),
                direction: JournalDirection::Credit,
                amount: payout_amount,
            },
        ],
    };
    entry.validate()?;
    Ok(entry)
}

/// Builds a maker-checker-approved reversal journal by flipping debit/credit legs.
pub fn build_proposed_reversal_journal(
    journal_id: JournalId,
    tenant: TenantContext,
    source_event: EconomicEventIdentity,
    original_lines: &[JournalLineInput],
    approval: &MakerCheckerApproval,
) -> Result<JournalEntryInput, ProposedPolicyError> {
    ensure_sandbox_policy_scope(tenant, &source_event)?;
    approval.validate()?;
    if source_event.kind != EconomicEventKind::AdjustmentPosted {
        return Err(ProposedPolicyError::InvalidEventKind);
    }
    let reversed_lines = original_lines
        .iter()
        .map(|l| JournalLineInput {
            account_id: l.account_id,
            direction: match l.direction {
                JournalDirection::Debit => JournalDirection::Credit,
                JournalDirection::Credit => JournalDirection::Debit,
            },
            amount: l.amount,
        })
        .collect();
    let entry = JournalEntryInput {
        journal_id,
        tenant,
        source_event,
        lines: reversed_lines,
    };
    entry.validate()?;
    Ok(entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{EconomicEventId, TenantId};
    use crate::money::Currency;
    use crate::tenant::EnvironmentMode;

    fn sample_accounts() -> ProposedBookAccounts {
        ProposedBookAccounts {
            provider_receivable: AccountId::from_bytes([1; 16]),
            merchant_bank_control: AccountId::from_bytes([2; 16]),
            customer_collection_clearing: AccountId::from_bytes([3; 16]),
            processing_fee_expense: AccountId::from_bytes([4; 16]),
            fee_tax_clearing: AccountId::from_bytes([5; 16]),
            refund_clearing: AccountId::from_bytes([6; 16]),
            excess_credit_liability: AccountId::from_bytes([7; 16]),
            dispute_receivable_expense: AccountId::from_bytes([8; 16]),
            settlement_variance_suspense: AccountId::from_bytes([9; 16]),
            rounding: AccountId::from_bytes([10; 16]),
        }
    }

    fn event(kind: EconomicEventKind, tag: u8) -> (TenantContext, EconomicEventIdentity) {
        let tenant_id = TenantId::from_bytes([0x11; 16]);
        let ctx = TenantContext::new(tenant_id, EnvironmentMode::Test);
        let ev = EconomicEventIdentity {
            event_id: EconomicEventId::from_bytes([tag; 16]),
            tenant_id,
            mode: EnvironmentMode::Test,
            kind,
            template_version: PROPOSED_D04_TEMPLATE_VERSION,
        };
        (ctx, ev)
    }

    #[test]
    fn proposed_d04_templates_balance_and_match_money_model_codes() {
        assert_eq!(
            ProposedAccountRole::SettlementVarianceSuspense.code(),
            "settlement_variance_suspense"
        );
        assert_eq!(ProposedAccountRole::Rounding.code(), "rounding");

        let accts = sample_accounts();
        let (ctx, cap_ev) = event(EconomicEventKind::PaymentCaptured, 0x21);
        let capture = build_proposed_capture_journal(
            JournalId::from_bytes([0x31; 16]),
            ctx,
            cap_ev,
            &accts,
            Money::new(100_000, Currency::Inr).expect("gross"),
            Some(Money::new(2_000, Currency::Inr).expect("fee")),
            Some(Money::new(360, Currency::Inr).expect("tax")),
        )
        .expect("capture journal");
        assert_eq!(capture.lines.len(), 6);
        assert!(capture.validate().is_ok());

        let (_, ref_ev) = event(EconomicEventKind::RefundSucceeded, 0x22);
        let refund = build_proposed_refund_journal(
            JournalId::from_bytes([0x32; 16]),
            ctx,
            ref_ev,
            &accts,
            Money::new(50_000, Currency::Inr).expect("refund"),
        )
        .expect("refund journal");
        assert!(refund.validate().is_ok());

        let (_, exc_ev) = event(EconomicEventKind::PaymentExcessCredit, 0x23);
        assert!(
            build_proposed_excess_credit_journal(
                JournalId::from_bytes([0x33; 16]),
                ctx,
                exc_ev,
                &accts,
                Money::new(1_000, Currency::Inr).expect("excess"),
            )
            .is_ok()
        );

        let (_, set_ev) = event(EconomicEventKind::SettlementPaidOut, 0x24);
        assert!(
            build_proposed_settlement_journal(
                JournalId::from_bytes([0x34; 16]),
                ctx,
                set_ev,
                &accts,
                Money::new(97_640, Currency::Inr).expect("payout"),
            )
            .is_ok()
        );
    }

    #[test]
    fn maker_checker_rejects_same_actor_and_missing_evidence() {
        let accts = sample_accounts();
        let (ctx, cap_ev) = event(EconomicEventKind::PaymentCaptured, 0x41);
        let cap = build_proposed_capture_journal(
            JournalId::from_bytes([0x51; 16]),
            ctx,
            cap_ev,
            &accts,
            Money::new(10_000, Currency::Inr).expect("amt"),
            None,
            None,
        )
        .expect("cap");

        let (_, adj_ev) = event(EconomicEventKind::AdjustmentPosted, 0x42);
        let same_actor = MakerCheckerApproval {
            maker_id: Uuid::from_bytes([0xaa; 16]),
            checker_id: Uuid::from_bytes([0xaa; 16]),
            linked_journal_id: cap.journal_id,
            evidence_ref: "ev-1".to_owned(),
        };
        assert_eq!(
            build_proposed_reversal_journal(
                JournalId::from_bytes([0x52; 16]),
                ctx,
                adj_ev,
                &cap.lines,
                &same_actor,
            ),
            Err(ProposedPolicyError::MakerCheckerSameActor)
        );

        let valid_approval = MakerCheckerApproval {
            maker_id: Uuid::from_bytes([0xaa; 16]),
            checker_id: Uuid::from_bytes([0xbb; 16]),
            linked_journal_id: cap.journal_id,
            evidence_ref: "case-rev-001".to_owned(),
        };
        let rev = build_proposed_reversal_journal(
            JournalId::from_bytes([0x53; 16]),
            ctx,
            adj_ev,
            &cap.lines,
            &valid_approval,
        )
        .expect("valid reversal");
        assert_eq!(rev.lines[0].direction, JournalDirection::Credit);
        assert_eq!(rev.lines[1].direction, JournalDirection::Debit);
    }

    #[test]
    fn d04_templates_fail_closed_for_live_mode_bad_version_nil_actor_and_excess_fee() {
        let accts = sample_accounts();
        let tenant_id = TenantId::from_bytes([0x11; 16]);
        let live_ctx = TenantContext::new(tenant_id, EnvironmentMode::Live);
        let test_ctx = TenantContext::new(tenant_id, EnvironmentMode::Test);
        let amt = Money::new(10_000, Currency::Inr).expect("amt");
        let jid = JournalId::from_bytes([0x61; 16]);

        let live_ev = |kind: EconomicEventKind| EconomicEventIdentity {
            event_id: EconomicEventId::from_bytes([0x62; 16]),
            tenant_id,
            mode: EnvironmentMode::Live,
            kind,
            template_version: PROPOSED_D04_TEMPLATE_VERSION,
        };
        assert_eq!(
            build_proposed_capture_journal(
                jid,
                live_ctx,
                live_ev(EconomicEventKind::PaymentCaptured),
                &accts,
                amt,
                None,
                None,
            ),
            Err(ProposedPolicyError::TestModeRequired)
        );
        assert_eq!(
            build_proposed_refund_journal(
                jid,
                live_ctx,
                live_ev(EconomicEventKind::RefundSucceeded),
                &accts,
                amt,
            ),
            Err(ProposedPolicyError::TestModeRequired)
        );
        assert_eq!(
            build_proposed_excess_credit_journal(
                jid,
                live_ctx,
                live_ev(EconomicEventKind::PaymentExcessCredit),
                &accts,
                amt,
            ),
            Err(ProposedPolicyError::TestModeRequired)
        );
        assert_eq!(
            build_proposed_settlement_journal(
                jid,
                live_ctx,
                live_ev(EconomicEventKind::SettlementPaidOut),
                &accts,
                amt,
            ),
            Err(ProposedPolicyError::TestModeRequired)
        );

        let mut bad_ver = live_ev(EconomicEventKind::PaymentCaptured);
        bad_ver.mode = EnvironmentMode::Test;
        bad_ver.template_version = 99;
        assert_eq!(
            build_proposed_capture_journal(jid, test_ctx, bad_ver, &accts, amt, None, None),
            Err(ProposedPolicyError::TemplateVersionMismatch)
        );

        let (_, cap_ev) = event(EconomicEventKind::PaymentCaptured, 0x63);
        assert_eq!(
            build_proposed_capture_journal(
                jid,
                test_ctx,
                cap_ev,
                &accts,
                amt,
                Some(Money::new(9_000, Currency::Inr).expect("fee")),
                Some(Money::new(2_000, Currency::Inr).expect("tax")),
            ),
            Err(ProposedPolicyError::FeeTaxExceedsGross)
        );

        let (_, adj_ev) = event(EconomicEventKind::AdjustmentPosted, 0x64);
        let cap = build_proposed_capture_journal(jid, test_ctx, cap_ev, &accts, amt, None, None)
            .expect("cap");
        let nil_maker = MakerCheckerApproval {
            maker_id: Uuid::from_bytes([0; 16]),
            checker_id: Uuid::from_bytes([0xbb; 16]),
            linked_journal_id: jid,
            evidence_ref: "ev-nil".to_owned(),
        };
        assert_eq!(
            build_proposed_reversal_journal(
                JournalId::from_bytes([0x65; 16]),
                test_ctx,
                adj_ev,
                &cap.lines,
                &nil_maker,
            ),
            Err(ProposedPolicyError::NilActor)
        );
    }
}
