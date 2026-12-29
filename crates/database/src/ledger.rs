use std::collections::{BTreeMap, BTreeSet};

use domain::{
    EconomicEventKind, EnvironmentMode, JournalDirection, JournalEntryInput, JournalId, PortError,
};
use sqlx::types::Uuid;
use sqlx::{Postgres, Row, Transaction};

use crate::SqlxLedgerTxPort;

/// Policy-neutral PostgreSQL implementation of `SqlxLedgerTxPort`.
///
/// Persists balanced journals and lines in `app.ledger_journals` and `app.ledger_lines`
/// using the caller-owned transaction (`&mut Transaction<'static, Postgres>`).
#[derive(Debug, Clone, Default)]
pub struct SqlxLedgerRepository;

impl SqlxLedgerRepository {
    pub fn new() -> Self {
        Self
    }
}

fn event_kind_str(kind: EconomicEventKind) -> &'static str {
    match kind {
        EconomicEventKind::PaymentCaptured => "payment_captured",
        EconomicEventKind::PaymentExcessCredit => "payment_excess_credit",
        EconomicEventKind::RefundSucceeded => "refund_succeeded",
        EconomicEventKind::SettlementPaidOut => "settlement_paid_out",
        EconomicEventKind::AdjustmentPosted => "adjustment_posted",
    }
}

fn direction_str(dir: JournalDirection) -> &'static str {
    match dir {
        JournalDirection::Debit => "DEBIT",
        JournalDirection::Credit => "CREDIT",
    }
}

fn map_sqlx_err(err: sqlx::Error) -> PortError {
    if let Some(db_err) = err.as_database_error()
        && let Some(code) = db_err.code()
    {
        if code.as_ref() == "23514" || code.as_ref() == "23503" || code.as_ref() == "22023" {
            return PortError::Validation(db_err.message().to_owned());
        }
        if code.as_ref() == "23505" || code.as_ref() == "42501" {
            return PortError::Conflict(db_err.message().to_owned());
        }
    }
    PortError::Internal(err.to_string())
}

impl SqlxLedgerTxPort for SqlxLedgerRepository {
    async fn post_journal_in_tx<'a>(
        &'a self,
        tx: &'a mut Transaction<'static, Postgres>,
        entry: JournalEntryInput,
    ) -> Result<JournalId, PortError> {
        entry
            .validate()
            .map_err(|e| PortError::Validation(e.to_string()))?;

        let tenant_uuid = Uuid::from_bytes(*entry.tenant.tenant_id().as_uuid().as_bytes());
        let mode_str = entry.tenant.mode().as_str();
        let event_uuid = Uuid::from_bytes(*entry.source_event.event_id.as_uuid().as_bytes());
        let event_kind = event_kind_str(entry.source_event.kind);
        let template_version = i32::try_from(entry.source_event.template_version)
            .map_err(|_| PortError::Validation("template_version exceeds i32 range".to_owned()))?;
        if template_version < 1 {
            return Err(PortError::Validation(
                "template_version must be >= 1".to_owned(),
            ));
        }
        let currency_str = entry.lines[0].amount.currency().to_string();

        let distinct_account_ids: Vec<Uuid> = entry
            .lines
            .iter()
            .map(|l| Uuid::from_bytes(*l.account_id.as_uuid().as_bytes()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        let acct_rows = sqlx::query(
            "SELECT id, book_id, currency
             FROM app.ledger_accounts
             WHERE tenant_id = $1 AND mode = $2 AND id = ANY($3)",
        )
        .bind(tenant_uuid)
        .bind(mode_str)
        .bind(&distinct_account_ids)
        .fetch_all(&mut **tx)
        .await
        .map_err(map_sqlx_err)?;

        let mut account_books: BTreeMap<Uuid, (Uuid, String)> = BTreeMap::new();
        for row in acct_rows {
            let id: Uuid = row.get("id");
            let book_id: Uuid = row.get("book_id");
            let acct_currency: String = row.get("currency");
            account_books.insert(id, (book_id, acct_currency));
        }

        if account_books.len() != distinct_account_ids.len() {
            return Err(PortError::Validation(
                "one or more ledger accounts do not exist in tenant/mode scope".to_owned(),
            ));
        }

        let mut expected_book_id: Option<Uuid> = None;
        let mut canonical_fingerprint = format!(
            "{}:{}:{}:{}",
            tenant_uuid, mode_str, event_kind, template_version
        );

        for line in &entry.lines {
            let acct_uuid = Uuid::from_bytes(*line.account_id.as_uuid().as_bytes());
            let (book_id, acct_currency) = account_books.get(&acct_uuid).ok_or_else(|| {
                PortError::Validation("ledger account missing from resolved book map".to_owned())
            })?;
            if acct_currency != &currency_str {
                return Err(PortError::Validation(
                    "ledger account currency does not match journal line currency".to_owned(),
                ));
            }
            match expected_book_id {
                Some(prev) if prev != *book_id => {
                    return Err(PortError::Validation(
                        "all journal lines must belong to the same ledger book".to_owned(),
                    ));
                }
                None => {
                    expected_book_id = Some(*book_id);
                    canonical_fingerprint.push_str(&format!(":{book_id}:{currency_str}"));
                }
                _ => {}
            }
            canonical_fingerprint.push_str(&format!(
                "|{}:{}:{}",
                acct_uuid,
                direction_str(line.direction),
                line.amount.amount_minor()
            ));
        }

        let book_id = expected_book_id.ok_or_else(|| {
            PortError::Validation("journal must have at least one line".to_owned())
        })?;

        let insert_sql = if entry.tenant.mode() == EnvironmentMode::Test {
            "INSERT INTO app.ledger_journals
               (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version, canonical_fingerprint)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT DO NOTHING
             RETURNING id"
        } else {
            "INSERT INTO app.ledger_journals
               (id, tenant_id, mode, book_id, currency, event_id, event_kind, template_version, canonical_fingerprint)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (tenant_id, mode, event_id, event_kind, template_version) DO NOTHING
             RETURNING id"
        };

        let inserted_journal_id: Option<Uuid> = sqlx::query_scalar(insert_sql)
            .bind(Uuid::from_bytes(*entry.journal_id.as_uuid().as_bytes()))
            .bind(tenant_uuid)
            .bind(mode_str)
            .bind(book_id)
            .bind(&currency_str)
            .bind(event_uuid)
            .bind(event_kind)
            .bind(template_version)
            .bind(&canonical_fingerprint)
            .fetch_optional(&mut **tx)
            .await
            .map_err(map_sqlx_err)?;

        if let Some(journal_id) = inserted_journal_id {
            for line in &entry.lines {
                sqlx::query(
                    "INSERT INTO app.ledger_lines
                       (journal_id, tenant_id, mode, book_id, currency, account_id, direction, amount_minor)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                )
                .bind(journal_id)
                .bind(tenant_uuid)
                .bind(mode_str)
                .bind(book_id)
                .bind(&currency_str)
                .bind(Uuid::from_bytes(*line.account_id.as_uuid().as_bytes()))
                .bind(direction_str(line.direction))
                .bind(line.amount.amount_minor())
                .execute(&mut **tx)
                .await
                .map_err(map_sqlx_err)?;
            }
            return Ok(JournalId::from_bytes(*journal_id.as_bytes()));
        }

        let existing = if entry.tenant.mode() == EnvironmentMode::Test {
            sqlx::query(
                "SELECT id, canonical_fingerprint
                 FROM app.ledger_journals
                 WHERE tenant_id = $1
                   AND mode = $2
                   AND event_id = $3
                   AND event_kind = $4
                   AND template_version = $5",
            )
            .bind(tenant_uuid)
            .bind(mode_str)
            .bind(event_uuid)
            .bind(event_kind)
            .bind(template_version)
            .fetch_optional(&mut **tx)
            .await
            .map_err(map_sqlx_err)?
            .ok_or_else(|| {
                PortError::Conflict(
                    "ledger journal_id conflicts with an existing journal outside this EconomicEventIdentity"
                        .to_owned(),
                )
            })?
        } else {
            sqlx::query(
                "SELECT id, canonical_fingerprint
                 FROM app.ledger_journals
                 WHERE tenant_id = $1
                   AND mode = $2
                   AND event_id = $3
                   AND event_kind = $4
                   AND template_version = $5",
            )
            .bind(tenant_uuid)
            .bind(mode_str)
            .bind(event_uuid)
            .bind(event_kind)
            .bind(template_version)
            .fetch_one(&mut **tx)
            .await
            .map_err(map_sqlx_err)?
        };

        let existing_id: Uuid = existing.get("id");
        let existing_fp: String = existing.get("canonical_fingerprint");
        if existing_fp != canonical_fingerprint {
            return Err(PortError::Conflict(
                "conflicting ledger journal replay for same EconomicEventIdentity".to_owned(),
            ));
        }

        Ok(JournalId::from_bytes(*existing_id.as_bytes()))
    }
}
