//! Synthetic `Test`-mode D04 ledger template foundation adapter (`LED-01`..`LED-04`).
//!
//! **Scope Notice:** This adapter is a synthetic/template persistence foundation only.
//! Caller-supplied synthetic `NormalizedEvidence` and `source_event` do NOT provide
//! durable provider-evidence authentication or cross-event economic deduplication
//! (authoritative evidence verification belongs to `domain::payment::evidence::verify_inquiry`).
//! Reversal persistence (`post_sandbox_reversal_in_tx`) is deferred until `app.ledger_journals`
//! has a unique `linked_journal_id` constraint preventing repeated reversals across distinct
//! `event_id`s; `domain::ledger_policy::build_proposed_reversal_journal` remains as pure contract.

use std::collections::BTreeMap;

use domain::ledger_policy::{
    PROPOSED_D04_TEMPLATE_VERSION, ProposedAccountRole, ProposedBookAccounts,
    build_proposed_capture_journal, build_proposed_refund_journal,
    build_proposed_settlement_journal,
};
use domain::{
    AccountId, Currency, EconomicEventIdentity, EconomicEventKind, EnvironmentMode, JournalId,
    Money, NormalizedEvidence, NormalizedOutcome, PortError, TenantContext,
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
    /// inside the caller's `Test`-mode transaction, verifying currency/account_kind parity.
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
            "SELECT id, code, account_kind, currency FROM app.ledger_accounts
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
            let acct_kind: String = row.get("account_kind");
            let acct_currency: String = row.get("currency");
            if acct_currency != currency_str {
                return Err(PortError::Validation(format!(
                    "existing account '{acct_code}' currency mismatch"
                )));
            }
            if ProposedAccountRole::ALL
                .iter()
                .any(|r| r.code() == acct_code)
                && acct_kind != acct_code
            {
                return Err(PortError::Validation(format!(
                    "existing account '{acct_code}' has unexpected account_kind '{acct_kind}'"
                )));
            }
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

    /// Posts a synthetic `Test`-mode capture template journal for caller-supplied final evidence.
    #[allow(clippy::too_many_arguments)]
    pub async fn post_sandbox_capture_template_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        evidence: &NormalizedEvidence,
        accounts: &ProposedBookAccounts,
        journal_id: JournalId,
        source_event: EconomicEventIdentity,
        fee_amount: Option<Money>,
        tax_amount: Option<Money>,
    ) -> Result<JournalId, PortError> {
        ensure_sandbox_template_inputs(
            ctx,
            evidence,
            &source_event,
            EconomicEventKind::PaymentCaptured,
        )?;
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

    /// Posts a synthetic `Test`-mode refund template journal for caller-supplied final evidence.
    pub async fn post_sandbox_refund_template_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        evidence: &NormalizedEvidence,
        accounts: &ProposedBookAccounts,
        journal_id: JournalId,
        source_event: EconomicEventIdentity,
    ) -> Result<JournalId, PortError> {
        ensure_sandbox_template_inputs(
            ctx,
            evidence,
            &source_event,
            EconomicEventKind::RefundSucceeded,
        )?;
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

    /// Posts a synthetic `Test`-mode settlement template journal for caller-supplied final evidence.
    pub async fn post_sandbox_settlement_template_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        evidence: &NormalizedEvidence,
        accounts: &ProposedBookAccounts,
        journal_id: JournalId,
        source_event: EconomicEventIdentity,
    ) -> Result<JournalId, PortError> {
        ensure_sandbox_template_inputs(
            ctx,
            evidence,
            &source_event,
            EconomicEventKind::SettlementPaidOut,
        )?;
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
}

fn ensure_test_ctx(ctx: &TenantContext) -> Result<(), PortError> {
    if ctx.mode() != EnvironmentMode::Test {
        return Err(PortError::Validation(
            "d04 sandbox ledger service permits EnvironmentMode::Test only".to_owned(),
        ));
    }
    Ok(())
}

fn ensure_sandbox_template_inputs(
    ctx: &TenantContext,
    evidence: &NormalizedEvidence,
    source_event: &EconomicEventIdentity,
    expected_kind: EconomicEventKind,
) -> Result<(), PortError> {
    ensure_test_ctx(ctx)?;
    if source_event.tenant_id != ctx.tenant_id()
        || source_event.mode != EnvironmentMode::Test
        || source_event.kind != expected_kind
        || source_event.template_version != PROPOSED_D04_TEMPLATE_VERSION
    {
        return Err(PortError::Validation(
            "d04 sandbox template source_event scope, kind, or version mismatch".to_owned(),
        ));
    }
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
