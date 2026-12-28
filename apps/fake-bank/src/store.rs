use std::future::Future;

use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::http::Scope;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Transfer {
    pub operation_id: Uuid,
    pub attempt_id: Uuid,
    pub order_id: Uuid,
    pub order_reference: String,
    pub amount_minor: i64,
}

#[derive(Debug)]
pub(crate) struct Committed {
    pub transfer: Transfer,
    pub credit_id: Uuid,
}

#[derive(Debug)]
pub(crate) enum StoreError {
    Conflict,
    InsufficientFunds,
    Unavailable,
}

pub(crate) trait Store: Clone + Send + Sync + 'static {
    fn initiate(
        &self,
        scope: &Scope,
        debit: Uuid,
        transfer: &Transfer,
    ) -> impl Future<Output = Result<(), StoreError>> + Send;

    fn inquire(
        &self,
        scope: &Scope,
        debit: Uuid,
        operation: Uuid,
    ) -> impl Future<Output = Result<Option<Committed>, StoreError>> + Send;
}

impl Store for PgPool {
    async fn initiate(
        &self,
        scope: &Scope,
        debit: Uuid,
        transfer: &Transfer,
    ) -> Result<(), StoreError> {
        sqlx::query("SELECT public.bank_initiate_http_transfer($1,$2,$3,$4,$5,$6,$7,$8,$9)")
            .bind(scope.tenant_id)
            .bind(&scope.provider)
            .bind(scope.account_id)
            .bind(transfer.operation_id)
            .bind(debit)
            .bind(transfer.attempt_id)
            .bind(transfer.order_id)
            .bind(&transfer.order_reference)
            .bind(transfer.amount_minor)
            .execute(self)
            .await
            .map_err(|error| {
                if let Some(db_err) = error.as_database_error() {
                    if db_err.code().as_deref() == Some("23505") {
                        return StoreError::Conflict;
                    }
                    if db_err.code().as_deref() == Some("23514")
                        && db_err.constraint() == Some("bank_virtual_balance_sufficient")
                    {
                        return StoreError::InsufficientFunds;
                    }
                }
                StoreError::Unavailable
            })?;
        Ok(())
    }

    async fn inquire(
        &self,
        scope: &Scope,
        debit: Uuid,
        operation: Uuid,
    ) -> Result<Option<Committed>, StoreError> {
        let row = sqlx::query(
            "SELECT op.attempt_id, op.order_id, op.order_reference, movement.amount_minor, op.transfer_id
             FROM public.bank_http_operations op
             JOIN public.bank_transfers movement ON movement.operation_id = op.transfer_id
                AND movement.debit_account_id = op.debit_account_id
                AND movement.credit_account_id = op.account_id AND movement.amount_minor = op.amount_minor
             WHERE op.tenant_id = $1 AND op.provider = $2 AND op.account_id = $3
                AND op.operation_id = $4 AND op.debit_account_id = $5",
        )
        .bind(scope.tenant_id).bind(&scope.provider).bind(scope.account_id).bind(operation)
        .bind(debit).fetch_optional(self).await.map_err(|_| StoreError::Unavailable)?;
        row.map(|row| {
            Ok(Committed {
                transfer: Transfer {
                    operation_id: operation,
                    attempt_id: row.try_get("attempt_id")?,
                    order_id: row.try_get("order_id")?,
                    order_reference: row.try_get("order_reference")?,
                    amount_minor: row.try_get("amount_minor")?,
                },
                credit_id: row.try_get("transfer_id")?,
            })
        })
        .transpose()
        .map_err(|_: sqlx::Error| StoreError::Unavailable)
    }
}
