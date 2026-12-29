//! Synthetic `Test`-mode D04 ledger template foundation adapter (`LED-01`..`LED-05`).
//!
//! **Scope Notice:** This adapter is a synthetic/template persistence foundation only.
//! Caller-supplied synthetic `NormalizedEvidence`, `source_event`, and `MakerCheckerApproval`
//! do NOT provide durable provider-evidence authentication, real maker-checker identity
//! authority, or cross-event economic deduplication (authoritative evidence verification
//! belongs to `domain::payment::evidence::verify_inquiry`).
//! `post_sandbox_reversal_in_tx` reads persisted original lines directly from `app.ledger_lines`
//! and enforces `Test`-mode-only one-full-reversal-per-original-journal linkage via `0203`.

use std::collections::BTreeMap;

use domain::ledger_policy::{
    MakerCheckerApproval, PROPOSED_D04_TEMPLATE_VERSION, ProposedAccountRole, ProposedBookAccounts,
    build_proposed_capture_journal, build_proposed_refund_journal, build_proposed_reversal_journal,
    build_proposed_settlement_journal,
};
use domain::{
    AccountId, Currency, EconomicEventIdentity, EconomicEventKind, EnvironmentMode,
    JournalDirection, JournalId, JournalLineInput, Money, NormalizedEvidence, NormalizedOutcome,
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

    /// Posts a synthetic `Test`-mode full reversal journal for an existing persisted journal
    /// referenced by `approval.linked_journal_id`, reading original lines directly from
    /// `app.ledger_lines` inside the caller's transaction (no caller-supplied original lines).
    pub async fn post_sandbox_reversal_in_tx(
        &self,
        tx: &mut Transaction<'static, Postgres>,
        ctx: &TenantContext,
        source_event: EconomicEventIdentity,
        journal_id: JournalId,
        approval: &MakerCheckerApproval,
    ) -> Result<JournalId, PortError> {
        ensure_test_ctx(ctx)?;
        if source_event.tenant_id != ctx.tenant_id()
            || source_event.mode != EnvironmentMode::Test
            || source_event.kind != EconomicEventKind::AdjustmentPosted
            || source_event.template_version != PROPOSED_D04_TEMPLATE_VERSION
        {
            return Err(PortError::Validation(
                "d04 sandbox reversal source_event scope, kind, or version mismatch".to_owned(),
            ));
        }
        approval
            .validate()
            .map_err(|e| PortError::Validation(format!("d04 reversal approval rejected: {e:?}")))?;
        if approval.evidence_ref.len() > 256 {
            return Err(PortError::Validation(
                "d04 reversal evidence_ref exceeds 256 bytes".to_owned(),
            ));
        }
        let evidence_ref = approval.evidence_ref.trim();
        if journal_id == approval.linked_journal_id {
            return Err(PortError::Validation(
                "d04 reversal journal_id cannot equal linked_journal_id".to_owned(),
            ));
        }

        let tenant_uuid = Uuid::from_bytes(*ctx.tenant_id().as_uuid().as_bytes());
        let linked_uuid = Uuid::from_bytes(*approval.linked_journal_id.as_uuid().as_bytes());
        let event_uuid = Uuid::from_bytes(*source_event.event_id.as_uuid().as_bytes());
        let maker_uuid = Uuid::from_bytes(*approval.maker_id.as_bytes());
        let checker_uuid = Uuid::from_bytes(*approval.checker_id.as_bytes());

        let orig_row = sqlx::query(
            "SELECT book_id, currency, reversal_of_journal_id,
                    (created_txid = pg_current_xact_id()) AS is_same_tx
             FROM app.ledger_journals
             WHERE tenant_id = $1 AND mode = 'test' AND id = $2",
        )
        .bind(tenant_uuid)
        .bind(linked_uuid)
        .fetch_optional(&mut **tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| {
            PortError::Validation("original journal not found in tenant/test scope".to_owned())
        })?;

        let is_same_tx: bool = orig_row.get("is_same_tx");
        if is_same_tx {
            return Err(PortError::Validation(
                "cannot reverse an uncommitted journal in its creation transaction".to_owned(),
            ));
        }
        let orig_rev: Option<Uuid> = orig_row.get("reversal_of_journal_id");
        if orig_rev.is_some() {
            return Err(PortError::Validation(
                "cannot reverse a reversal journal".to_owned(),
            ));
        }
        let book_id: Uuid = orig_row.get("book_id");
        let currency_str: String = orig_row.get("currency");
        let currency = match currency_str.as_str() {
            "INR" => Currency::Inr,
            other => {
                return Err(PortError::Validation(format!(
                    "unsupported ledger currency '{other}'"
                )));
            }
        };

        let line_rows = sqlx::query(
            "SELECT account_id, direction, amount_minor
             FROM app.ledger_lines
             WHERE tenant_id = $1 AND mode = 'test' AND journal_id = $2
             ORDER BY id",
        )
        .bind(tenant_uuid)
        .bind(linked_uuid)
        .fetch_all(&mut **tx)
        .await
        .map_err(map_sqlx_err)?;

        let mut original_lines = Vec::with_capacity(line_rows.len());
        for row in line_rows {
            let acct_uuid: Uuid = row.get("account_id");
            let dir_str: String = row.get("direction");
            let amount_minor: i64 = row.get("amount_minor");
            let direction = match dir_str.as_str() {
                "DEBIT" => JournalDirection::Debit,
                "CREDIT" => JournalDirection::Credit,
                other => {
                    return Err(PortError::Internal(format!(
                        "unexpected ledger line direction '{other}'"
                    )));
                }
            };
            let amount = Money::new(amount_minor, currency)
                .map_err(|e| PortError::Internal(format!("invalid persisted line amount: {e}")))?;
            original_lines.push(JournalLineInput {
                account_id: AccountId::from_bytes(*acct_uuid.as_bytes()),
                direction,
                amount,
            });
        }

        let entry = build_proposed_reversal_journal(
            journal_id,
            *ctx,
            source_event,
            &original_lines,
            approval,
        )
        .map_err(|e| PortError::Validation(format!("d04 reversal policy rejected: {e:?}")))?;

        let mut canonical_fingerprint = format!(
            "{}:test:adjustment_posted:{}:{book_id}:{currency_str}:rev:{linked_uuid}:{maker_uuid}:{checker_uuid}:{evidence_ref}",
            tenant_uuid, PROPOSED_D04_TEMPLATE_VERSION
        );
        for line in &entry.lines {
            let acct_uuid = Uuid::from_bytes(*line.account_id.as_uuid().as_bytes());
            let dir = match line.direction {
                JournalDirection::Debit => "DEBIT",
                JournalDirection::Credit => "CREDIT",
            };
            canonical_fingerprint.push_str(&format!(
                "|{acct_uuid}:{dir}:{}",
                line.amount.amount_minor()
            ));
        }

        let inserted_journal_id: Option<Uuid> = sqlx::query_scalar(
            "INSERT INTO app.ledger_journals
               (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version,
                canonical_fingerprint, reversal_of_journal_id, reversal_maker_id,
                reversal_checker_id, reversal_evidence_ref)
             VALUES ($1, $2, 'test', $3, $4, $5, 'adjustment_posted', $6, $7, $8, $9, $10, $11)
             ON CONFLICT DO NOTHING
             RETURNING id",
        )
        .bind(Uuid::from_bytes(*entry.journal_id.as_uuid().as_bytes()))
        .bind(tenant_uuid)
        .bind(book_id)
        .bind(&currency_str)
        .bind(event_uuid)
        .bind(i32::try_from(PROPOSED_D04_TEMPLATE_VERSION).expect("template version fits i32"))
        .bind(&canonical_fingerprint)
        .bind(linked_uuid)
        .bind(maker_uuid)
        .bind(checker_uuid)
        .bind(evidence_ref)
        .fetch_optional(&mut **tx)
        .await
        .map_err(map_sqlx_err)?;

        if let Some(jid) = inserted_journal_id {
            for line in &entry.lines {
                let dir = match line.direction {
                    JournalDirection::Debit => "DEBIT",
                    JournalDirection::Credit => "CREDIT",
                };
                sqlx::query(
                    "INSERT INTO app.ledger_lines
                       (journal_id, tenant_id, mode, book_id, currency, account_id, direction, amount_minor)
                     VALUES ($1, $2, 'test', $3, $4, $5, $6, $7)",
                )
                .bind(jid)
                .bind(tenant_uuid)
                .bind(book_id)
                .bind(&currency_str)
                .bind(Uuid::from_bytes(*line.account_id.as_uuid().as_bytes()))
                .bind(dir)
                .bind(line.amount.amount_minor())
                .execute(&mut **tx)
                .await
                .map_err(map_sqlx_err)?;
            }
            return Ok(JournalId::from_bytes(*jid.as_bytes()));
        }

        let existing = sqlx::query(
            "SELECT id, canonical_fingerprint, reversal_of_journal_id
             FROM app.ledger_journals
             WHERE tenant_id = $1
               AND mode = 'test'
               AND event_id = $2
               AND event_kind = 'adjustment_posted'
               AND template_version = $3",
        )
        .bind(tenant_uuid)
        .bind(event_uuid)
        .bind(i32::try_from(PROPOSED_D04_TEMPLATE_VERSION).expect("template version fits i32"))
        .fetch_optional(&mut **tx)
        .await
        .map_err(map_sqlx_err)?
        .ok_or_else(|| {
            PortError::Conflict(
                "reversal journal conflicts with an existing reversal or journal_id".to_owned(),
            )
        })?;

        let existing_id: Uuid = existing.get("id");
        let existing_fp: String = existing.get("canonical_fingerprint");
        let existing_rev: Option<Uuid> = existing.get("reversal_of_journal_id");
        if existing_fp != canonical_fingerprint || existing_rev != Some(linked_uuid) {
            return Err(PortError::Conflict(
                "conflicting reversal replay for same EconomicEventIdentity".to_owned(),
            ));
        }

        Ok(JournalId::from_bytes(*existing_id.as_bytes()))
    }
}

fn map_sqlx_err(err: sqlx::Error) -> PortError {
    if let sqlx::Error::Database(db_err) = &err
        && let Some(code) = db_err.code()
    {
        if code == "23505" {
            return PortError::Conflict(db_err.message().to_owned());
        }
        if code == "23514" || code == "23503" || code == "22P02" {
            return PortError::Validation(db_err.message().to_owned());
        }
    }
    PortError::Internal(err.to_string())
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
