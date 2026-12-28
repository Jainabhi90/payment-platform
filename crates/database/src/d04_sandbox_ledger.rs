//! Sandbox-only (`EnvironmentMode::Test`) D04 ledger template adapter (`LED-01`..`LED-05`).
//!
//! Uses `domain::ledger_policy` proposed templates and `SqlxLedgerRepository` inside the
//! caller-owned transaction. Fails closed on non-`Test` mode, unverified/non-final evidence,
//! ambiguous outcomes, or missing maker-checker approval.

use std::collections::BTreeMap;

use domain::ledger_policy::{
    MakerCheckerApproval, PROPOSED_D04_TEMPLATE_VERSION, ProposedAccountRole, ProposedBookAccounts,
    build_proposed_capture_journal, build_proposed_refund_journal, build_proposed_reversal_journal,
    build_proposed_settlement_journal,
};
use domain::{
    AccountId, Currency, EconomicEventId, EconomicEventIdentity, EconomicEventKind,
    EnvironmentMode, JournalId, JournalLineInput, Money, NormalizedEvidence, NormalizedOutcome,
    PortError, TenantContext,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Row, Transaction};

use crate::{SqlxLedgerRepository, SqlxLedgerTxPort};

#[derive(Debug, Clone, Default)]
pub struct D04SandboxLedgerService {
    ledger: SqlxLedgerRepository,
}

impl D04SandboxLedgerService {
    pub fn new() -> Self {
        Self::default()
    }

    /// Idempotently provisions one sandbox ledger book and all 10 proposed D04 accounts
    /// inside the caller's `Test`-mode transaction.
    pub async fn provision_sandbox_book_accounts_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        book_code: &str,
        currency: Currency,
    ) -> Result<(Uuid, ProposedBookAccounts), PortError> {
        ensure_test_ctx(ctx)?;
        let code = book_code.trim();
        if code.is_empty() {
            return Err(PortError::Validation(
                "ledger book_code must not be blank".to_owned(),
            ));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let currency_str = currency.to_string();

        sqlx::query(
            "INSERT INTO app.ledger_books (tenant_id, mode, currency, code)
             VALUES ($1, 'test', $2, $3)
             ON CONFLICT (tenant_id, mode, currency, code) DO NOTHING",
        )
        .bind(tenant_uuid)
        .bind(&currency_str)
        .bind(code)
        .execute(&mut **tx)
        .await
        .map_err(|e| PortError::Internal(e.to_string()))?;

        let book_id: Uuid = sqlx::query_scalar(
            "SELECT id FROM app.ledger_books
             WHERE tenant_id = $1 AND mode = 'test' AND currency = $2 AND code = $3",
        )
        .bind(tenant_uuid)
        .bind(&currency_str)
        .bind(code)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| PortError::Internal(e.to_string()))?;

        for role in ProposedAccountRole::ALL {
            sqlx::query(
                "INSERT INTO app.ledger_accounts (tenant_id, mode, book_id, currency, code, account_kind)
                 VALUES ($1, 'test', $2, $3, $4, $5)
                 ON CONFLICT (tenant_id, mode, book_id, code) DO NOTHING",
            )
            .bind(tenant_uuid)
            .bind(book_id)
            .bind(&currency_str)
            .bind(role.code())
            .bind(role.code())
            .execute(&mut **tx)
            .await
            .map_err(|e| PortError::Internal(e.to_string()))?;
        }

        let rows = sqlx::query(
            "SELECT id, code FROM app.ledger_accounts
             WHERE tenant_id = $1 AND mode = 'test' AND book_id = $2",
        )
        .bind(tenant_uuid)
        .bind(book_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| PortError::Internal(e.to_string()))?;

        let mut by_code: BTreeMap<String, AccountId> = BTreeMap::new();
        for row in rows {
            let id: Uuid = row.get("id");
            let acct_code: String = row.get("code");
            by_code.insert(acct_code, AccountId::from_bytes(*id.as_bytes()));
        }

        let get_acct = |role: ProposedAccountRole| -> Result<AccountId, PortError> {
            by_code.get(role.code()).copied().ok_or_else(|| {
                PortError::Internal(format!("missing provisioned account '{}'", role.code()))
            })
        };

        Ok((
            book_id,
            ProposedBookAccounts {
                provider_receivable: get_acct(ProposedAccountRole::ProviderReceivable)?,
                merchant_bank_control: get_acct(ProposedAccountRole::MerchantBankControl)?,
                customer_collection_clearing: get_acct(
                    ProposedAccountRole::CustomerCollectionClearing,
                )?,
                processing_fee_expense: get_acct(ProposedAccountRole::ProcessingFeeExpense)?,
                fee_tax_clearing: get_acct(ProposedAccountRole::FeeTaxClearing)?,
                refund_clearing: get_acct(ProposedAccountRole::RefundClearing)?,
                excess_credit_liability: get_acct(ProposedAccountRole::ExcessCreditLiability)?,
                dispute_receivable_expense: get_acct(
                    ProposedAccountRole::DisputeReceivableExpense,
                )?,
                settlement_variance_suspense: get_acct(
                    ProposedAccountRole::SettlementVarianceSuspense,
                )?,
                rounding: get_acct(ProposedAccountRole::Rounding)?,
            },
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn post_verified_capture_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        evidence: &NormalizedEvidence,
        accounts: &ProposedBookAccounts,
        journal_id: JournalId,
        event_id: EconomicEventId,
        fee_amount: Option<Money>,
        tax_amount: Option<Money>,
    ) -> Result<JournalId, PortError> {
        ensure_verified_test_evidence(ctx, evidence)?;
        let source_event = EconomicEventIdentity {
            event_id,
            tenant_id: ctx.tenant_id(),
            mode: EnvironmentMode::Test,
            kind: EconomicEventKind::PaymentCaptured,
            template_version: PROPOSED_D04_TEMPLATE_VERSION,
        };
        let entry = build_proposed_capture_journal(
            journal_id,
            *ctx,
            source_event,
            accounts,
            evidence.amount,
            fee_amount,
            tax_amount,
        )
        .map_err(|e| PortError::Validation(format!("d04 capture policy rejected: {e:?}")))?;
        self.ledger.post_journal_in_tx(tx, entry).await
    }

    pub async fn post_verified_refund_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        evidence: &NormalizedEvidence,
        accounts: &ProposedBookAccounts,
        journal_id: JournalId,
        event_id: EconomicEventId,
    ) -> Result<JournalId, PortError> {
        ensure_verified_test_evidence(ctx, evidence)?;
        let source_event = EconomicEventIdentity {
            event_id,
            tenant_id: ctx.tenant_id(),
            mode: EnvironmentMode::Test,
            kind: EconomicEventKind::RefundSucceeded,
            template_version: PROPOSED_D04_TEMPLATE_VERSION,
        };
        let entry = build_proposed_refund_journal(
            journal_id,
            *ctx,
            source_event,
            accounts,
            evidence.amount,
        )
        .map_err(|e| PortError::Validation(format!("d04 refund policy rejected: {e:?}")))?;
        self.ledger.post_journal_in_tx(tx, entry).await
    }

    pub async fn post_verified_settlement_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        evidence: &NormalizedEvidence,
        accounts: &ProposedBookAccounts,
        journal_id: JournalId,
        event_id: EconomicEventId,
    ) -> Result<JournalId, PortError> {
        ensure_verified_test_evidence(ctx, evidence)?;
        let source_event = EconomicEventIdentity {
            event_id,
            tenant_id: ctx.tenant_id(),
            mode: EnvironmentMode::Test,
            kind: EconomicEventKind::SettlementPaidOut,
            template_version: PROPOSED_D04_TEMPLATE_VERSION,
        };
        let entry = build_proposed_settlement_journal(
            journal_id,
            *ctx,
            source_event,
            accounts,
            evidence.amount,
        )
        .map_err(|e| PortError::Validation(format!("d04 settlement policy rejected: {e:?}")))?;
        self.ledger.post_journal_in_tx(tx, entry).await
    }

    pub async fn post_approved_reversal_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        original_lines: &[JournalLineInput],
        approval: &MakerCheckerApproval,
        journal_id: JournalId,
        event_id: EconomicEventId,
    ) -> Result<JournalId, PortError> {
        ensure_test_ctx(ctx)?;
        let source_event = EconomicEventIdentity {
            event_id,
            tenant_id: ctx.tenant_id(),
            mode: EnvironmentMode::Test,
            kind: EconomicEventKind::AdjustmentPosted,
            template_version: PROPOSED_D04_TEMPLATE_VERSION,
        };
        let entry = build_proposed_reversal_journal(
            journal_id,
            *ctx,
            source_event,
            original_lines,
            approval,
        )
        .map_err(|e| PortError::Validation(format!("d04 reversal policy rejected: {e:?}")))?;
        self.ledger.post_journal_in_tx(tx, entry).await
    }
}

fn ensure_test_ctx(ctx: &TenantContext) -> Result<(), PortError> {
    if ctx.mode() != EnvironmentMode::Test {
        return Err(PortError::Validation(
            "d04 sandbox ledger service permits EnvironmentMode::Test only".to_owned(),
        ));
    }
    Ok(())
}

fn ensure_verified_test_evidence(
    ctx: &TenantContext,
    evidence: &NormalizedEvidence,
) -> Result<(), PortError> {
    ensure_test_ctx(ctx)?;
    if evidence.namespace.mode != EnvironmentMode::Test {
        return Err(PortError::Validation(
            "d04 sandbox ledger rejects non-test evidence namespace".to_owned(),
        ));
    }
    if !evidence.is_final || evidence.outcome != NormalizedOutcome::Succeeded {
        return Err(PortError::Validation(
            "d04 sandbox ledger requires final Succeeded evidence".to_owned(),
        ));
    }
    Ok(())
}
