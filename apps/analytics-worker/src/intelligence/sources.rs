use std::{collections::BTreeMap, time::Duration};

use arrow::{
    array::{Array, Decimal128Array, StringArray, TimestampMicrosecondArray},
    record_batch::RecordBatch,
};
use bytes::Bytes;
use domain::{AttemptStatus, IntentStatus, TenantContext, Uuid};
use tokio::time::Instant;

use crate::{AnalyticsError as E, Dataset, Limits, SnapshotManifest, query::visit_query};

use super::{Cohort, finance::FinanceFacts};

pub(super) struct Intent {
    pub id: Uuid,
    pub order: Uuid,
    pub status: IntentStatus,
    pub amount: i128,
    pub refunded: i128,
    pub reserved: i128,
    pub at: i64,
}

pub(super) struct Attempt {
    pub id: Uuid,
    pub intent: Uuid,
    pub operation: Uuid,
    pub cohort: Cohort,
    pub status: AttemptStatus,
    pub at: i64,
}

pub(super) struct Claim {
    pub intent: Uuid,
    pub payment_claim: bool,
    pub amount: i128,
    pub at: i64,
}

pub(super) struct Refund {
    pub intent: Uuid,
    pub succeeded: bool,
    pub amount: i128,
    pub at: i64,
}

pub(super) struct Settlement {
    pub id: Uuid,
    pub provider: String,
    pub expected: i128,
    pub terminal: bool,
    pub failed: bool,
    pub paid: bool,
    pub at: i64,
}

#[derive(Default)]
pub(super) struct Facts {
    pub intents: Option<Vec<Intent>>,
    pub attempts: Option<Vec<Attempt>>,
    pub claims: Option<Vec<Claim>>,
    pub refunds: Option<Vec<Refund>>,
    pub settlements: Option<Vec<Settlement>>,
    pub finance: FinanceFacts,
}

pub(super) async fn read(
    scope: TenantContext,
    query_id: Uuid,
    manifest: &SnapshotManifest,
    parts: &BTreeMap<[u8; 32], Bytes>,
    limits: Limits,
    deadline: Instant,
) -> Result<Facts, E> {
    let mut reader = SourceReader {
        scope,
        query_id,
        manifest,
        parts,
        limits,
        deadline,
        retained: parts.values().try_fold(0usize, |sum, part| {
            sum.checked_add(part.len()).ok_or(E::MemoryLimit)
        })?,
        rows_left: limits.result_rows,
        bytes_left: limits.result_bytes,
    };
    let intents = reader
        .project(
            Dataset::PaymentIntents,
            "SELECT intent_id, order_id, status, amount_minor, refunded_minor, reserved_refund_minor, \
             updated_at FROM fact_payment_intent",
            |row| {
                let status = match row.text(2)? {
                    "UNPAID" => IntentStatus::Unpaid,
                    "PROCESSING" => IntentStatus::Processing,
                    "ACTION_REQUIRED" => IntentStatus::ActionRequired,
                    "FAILED" => IntentStatus::Failed,
                    "PAID" => IntentStatus::Paid,
                    _ => return Err(E::Data),
                };
                Ok(Intent {
                    id: row.id(0)?,
                    order: row.id(1)?,
                    status,
                    amount: row.money(3)?,
                    refunded: row.money(4)?,
                    reserved: row.money(5)?,
                    at: row.time(6)?,
                })
            },
        )
        .await?;
    let attempts = reader
        .project(
            Dataset::PaymentAttempts,
            "SELECT attempt_id, intent_id, operation_id, rail, provider_key, account_ref, status, \
             updated_at FROM fact_payment_attempt",
            |row| {
                let status = match row.text(6)? {
                    "CREATED" => AttemptStatus::Created,
                    "DISPATCHED" => AttemptStatus::Dispatched,
                    "PENDING" => AttemptStatus::Pending,
                    "UNKNOWN" => AttemptStatus::Unknown,
                    "FAILED" => AttemptStatus::Failed,
                    "SUCCEEDED" => AttemptStatus::Succeeded,
                    _ => return Err(E::Data),
                };
                Ok(Attempt {
                    id: row.id(0)?,
                    intent: row.id(1)?,
                    operation: row.id(2)?,
                    cohort: Cohort {
                        rail: row.text(3)?.into(),
                        provider: row.text(4)?.into(),
                        account: row.text(5)?.into(),
                    },
                    status,
                    at: row.time(7)?,
                })
            },
        )
        .await?;
    let claims = reader
        .project(
            Dataset::MoneyEvents,
            "SELECT intent_id, amount_minor, claimed_at, kind FROM fact_money_event",
            |row| {
                Ok(Claim {
                    intent: row.id(0)?,
                    amount: row.money(1)?,
                    at: row.time(2)?,
                    payment_claim: row.text(3)? == "PAYMENT_CAPTURE_CONFIRMED",
                })
            },
        )
        .await?;
    let refunds = reader
        .project(
            Dataset::Refunds,
            "SELECT intent_id, status, amount_minor, updated_at FROM fact_refund",
            |row| {
                let succeeded = match row.text(1)? {
                    "SUCCEEDED" => true,
                    "REQUESTED" | "SUBMITTING" | "PENDING" | "UNKNOWN" | "FAILED" | "REJECTED" => {
                        false
                    }
                    _ => return Err(E::Data),
                };
                Ok(Refund {
                    intent: row.id(0)?,
                    succeeded,
                    amount: row.money(2)?,
                    at: row.time(3)?,
                })
            },
        )
        .await?;
    let settlements = reader
        .project(
            Dataset::Settlements,
            "SELECT status, created_at, settlement_id, provider_key, amount_minor FROM fact_settlement",
            |row| {
                let status = row.text(0)?;
                let terminal = match status {
                    "FAILED" | "PAID_OUT" => true,
                    "EXPECTED" | "SCHEDULED" | "PROCESSING" => false,
                    _ => return Err(E::Data),
                };
                Ok(Settlement {
                    id: row.id(2)?,
                    provider: row.text(3)?.into(),
                    expected: row.money(4)?,
                    terminal,
                    failed: status == "FAILED",
                    paid: status == "PAID_OUT",
                    at: row.time(1)?,
                })
            },
        )
        .await?;
    Ok(Facts {
        intents,
        attempts,
        claims,
        refunds,
        settlements,
        finance: FinanceFacts::read(&mut reader).await?,
    })
}

pub(super) struct SourceReader<'a> {
    scope: TenantContext,
    query_id: Uuid,
    manifest: &'a SnapshotManifest,
    parts: &'a BTreeMap<[u8; 32], Bytes>,
    limits: Limits,
    deadline: Instant,
    retained: usize,
    rows_left: usize,
    bytes_left: usize,
}

impl SourceReader<'_> {
    pub(super) async fn project<T>(
        &mut self,
        dataset: Dataset,
        sql: &'static str,
        convert: impl Fn(Row<'_>) -> Result<T, E>,
    ) -> Result<Option<Vec<T>>, E> {
        let Some(table) = self
            .manifest
            .datasets
            .iter()
            .find(|table| table.dataset == dataset)
        else {
            return Ok(None);
        };
        let manifest = SnapshotManifest {
            datasets: vec![table.clone()],
            ..self.manifest.clone()
        };
        let parts = table
            .parts
            .iter()
            .map(|part| {
                Ok((
                    part.sha256,
                    self.parts.get(&part.sha256).ok_or(E::Manifest)?.clone(),
                ))
            })
            .collect::<Result<_, E>>()?;
        let count = table.parts.iter().try_fold(0usize, |count, part| {
            count.checked_add(part.row_count).ok_or(E::RowLimit)
        })?;
        if count > self.rows_left {
            return Err(E::RowLimit);
        }
        // The projection keeps its input cardinality. Reserve the vector and a bounded allowance
        // for the largest analytical indexes before opening this scan.
        let fixed = count
            .checked_mul(std::mem::size_of::<T>() + 160)
            .ok_or(E::MemoryLimit)?;
        let memory = self
            .limits
            .memory_bytes
            .checked_sub(self.retained)
            .and_then(|remaining| remaining.checked_sub(fixed))
            .ok_or(E::MemoryLimit)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(count).map_err(|_| E::MemoryLimit)?;
        let limits = Limits {
            timeout: remaining(self.deadline)?,
            memory_bytes: memory,
            result_rows: count,
            result_bytes: self.bytes_left,
            ..self.limits
        };
        let (read, bytes) = visit_query(
            self.scope,
            self.query_id,
            sql,
            &manifest,
            &parts,
            limits,
            |batch| {
                for index in 0..batch.num_rows() {
                    rows.push(convert(Row { batch, index })?);
                }
                Ok(())
            },
        )
        .await?;
        if read != count {
            return Err(E::Manifest);
        }
        self.rows_left -= read;
        self.bytes_left -= bytes;
        self.retained = self
            .retained
            .checked_add(fixed)
            .and_then(|retained| retained.checked_add(bytes))
            .ok_or(E::MemoryLimit)?;
        Ok(Some(rows))
    }
}

pub(super) fn remaining(deadline: Instant) -> Result<Duration, E> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|duration| !duration.is_zero())
        .ok_or(E::Timeout)
}

pub(super) struct Row<'a> {
    batch: &'a RecordBatch,
    index: usize,
}

impl Row<'_> {
    pub(super) fn optional<T>(
        &self,
        col: usize,
        read: impl FnOnce(&Self, usize) -> Result<T, E>,
    ) -> Result<Option<T>, E> {
        let array = self.batch.columns().get(col).ok_or(E::Schema)?;
        if array.is_null(self.index) {
            Ok(None)
        } else {
            read(self, col).map(Some)
        }
    }
    fn column<T: Array + 'static>(&self, col: usize) -> Result<&T, E> {
        self.batch
            .columns()
            .get(col)
            .filter(|array| array.is_valid(self.index))
            .and_then(|array| array.as_any().downcast_ref::<T>())
            .ok_or(E::Schema)
    }
    pub(super) fn id(&self, col: usize) -> Result<Uuid, E> {
        self.text(col)?.parse().map_err(|_| E::Data)
    }
    pub(super) fn text(&self, col: usize) -> Result<&str, E> {
        Ok(self.column::<StringArray>(col)?.value(self.index))
    }
    pub(super) fn money(&self, col: usize) -> Result<i128, E> {
        Ok(self.column::<Decimal128Array>(col)?.value(self.index))
    }
    pub(super) fn time(&self, col: usize) -> Result<i64, E> {
        Ok(self
            .column::<TimestampMicrosecondArray>(col)?
            .value(self.index))
    }
}
