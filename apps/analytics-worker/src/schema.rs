use std::{collections::BTreeMap, sync::Arc};

use arrow::{
    array::{Array, Decimal128Array, Int64Array, StringArray},
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
    record_batch::RecordBatch,
};
use domain::{MAX_MONEY_MINOR, TenantContext, Uuid};

use crate::AnalyticsError as E;

pub const SCHEMA_VERSION: u32 = 1;
pub(crate) const MONEY: DataType = DataType::Decimal128(28, 0);
const ID: DataType = DataType::Utf8;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Dataset {
    PaymentIntents,
    PaymentAttempts,
    MoneyEvents,
    Refunds,
    Settlements,
    ReconCases,
    ProviderPolicies,
    Merchants,
    ExportBatches,
    ReconComparisons,
    ProcessingCosts,
    SettlementObservations,
}

impl Dataset {
    pub(crate) const fn synthetic_only(self) -> bool {
        matches!(
            self,
            Self::ReconComparisons | Self::ProcessingCosts | Self::SettlementObservations
        )
    }

    pub(crate) const fn watermark_column(self) -> &'static str {
        match self {
            Self::PaymentIntents | Self::PaymentAttempts | Self::Refunds => "updated_at",
            Self::MoneyEvents => "claimed_at",
            Self::Settlements | Self::Merchants => "created_at",
            Self::ReconCases => "opened_at",
            Self::ReconComparisons | Self::ProcessingCosts | Self::SettlementObservations => {
                "recorded_at"
            }
            Self::ProviderPolicies => "effective_at",
            Self::ExportBatches => "watermark_at",
        }
    }

    pub(crate) const fn identity(self) -> Option<&'static str> {
        match self {
            Self::PaymentIntents => Some("intent_id"),
            Self::PaymentAttempts => Some("attempt_id"),
            Self::MoneyEvents => Some("event_id"),
            Self::Refunds => Some("refund_id"),
            Self::Settlements => Some("settlement_id"),
            Self::ReconCases => Some("case_id"),
            Self::Merchants => Some("merchant_id"),
            Self::ExportBatches => Some("batch_id"),
            Self::ProviderPolicies => None,
            Self::ReconComparisons | Self::SettlementObservations => Some("observation_id"),
            Self::ProcessingCosts => Some("cost_id"),
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::PaymentIntents => "fact_payment_intent",
            Self::PaymentAttempts => "fact_payment_attempt",
            Self::MoneyEvents => "fact_money_event",
            Self::Refunds => "fact_refund",
            Self::Settlements => "fact_settlement",
            Self::ReconCases => "fact_recon_case",
            Self::ProviderPolicies => "dim_provider_policy",
            Self::Merchants => "dim_merchant",
            Self::ExportBatches => "export_batches",
            Self::ReconComparisons => "fact_recon_comparison",
            Self::ProcessingCosts => "fact_processing_cost",
            Self::SettlementObservations => "fact_settlement_observation",
        }
    }
}

pub fn schema(dataset: Dataset) -> SchemaRef {
    let id = |name: &'static str| Field::new(name, ID, false);
    let text = id;
    let version = || Field::new("version", DataType::Int64, false);
    let money = |name, nullable| Field::new(name, MONEY, nullable);
    let timestamp = |name: &'static str, nullable| {
        Field::new(
            name,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            nullable,
        )
    };
    let utc = |name| timestamp(name, false);
    let mut fields = vec![text("tenant_id"), text("mode")];
    fields.extend(match dataset {
        Dataset::PaymentIntents => vec![
            id("intent_id"),
            id("order_id"),
            text("status"),
            money("amount_minor", false),
            text("currency"),
            money("refunded_minor", false),
            money("reserved_refund_minor", false),
            version(),
            utc("updated_at"),
        ],
        Dataset::PaymentAttempts => vec![
            id("attempt_id"),
            id("intent_id"),
            id("operation_id"),
            text("rail"),
            text("provider_key"),
            text("account_ref"),
            text("status"),
            version(),
            utc("updated_at"),
        ],
        Dataset::MoneyEvents => vec![
            id("event_id"),
            text("kind"),
            id("intent_id"),
            id("operation_id"),
            text("provider_key"),
            text("account_ref"),
            money("amount_minor", false),
            text("currency"),
            utc("claimed_at"),
        ],
        Dataset::Refunds => vec![
            id("refund_id"),
            id("intent_id"),
            id("attempt_id"),
            id("operation_id"),
            text("provider_key"),
            text("account_ref"),
            money("amount_minor", false),
            text("currency"),
            text("status"),
            version(),
            utc("updated_at"),
        ],
        Dataset::Settlements => vec![
            id("settlement_id"),
            text("provider_key"),
            text("status"),
            money("amount_minor", false),
            text("currency"),
            utc("created_at"),
        ],
        Dataset::ReconCases => vec![
            id("case_id"),
            text("status"),
            text("outcome"),
            money("expected_minor", false),
            money("observed_minor", true),
            text("currency"),
            utc("opened_at"),
        ],
        Dataset::ReconComparisons => vec![
            id("observation_id"),
            text("leg"),
            text("provider_key"),
            text("account_ref"),
            id("comparison_id"),
            Field::new("observed_ref", ID, true),
            money("expected_minor", true),
            money("observed_minor", true),
            text("currency"),
            timestamp("due_at", true),
            timestamp("observed_at", true),
            utc("recorded_at"),
        ],
        Dataset::ProcessingCosts => vec![
            id("cost_id"),
            id("operation_id"),
            text("rail"),
            text("provider_key"),
            text("account_ref"),
            text("fee_schedule_version"),
            money("processed_minor", false),
            money("fee_minor", false),
            money("tax_minor", false),
            text("currency"),
            utc("recorded_at"),
        ],
        Dataset::SettlementObservations => vec![
            id("observation_id"),
            id("settlement_id"),
            text("bank_account_ref"),
            Field::new("credit_ref", ID, true),
            money("provider_reported_minor", true),
            money("bank_credit_minor", true),
            money("gross_minor", true),
            money("fee_minor", true),
            money("tax_minor", true),
            text("currency"),
            timestamp("due_at", true),
            timestamp("credited_at", true),
            utc("recorded_at"),
        ],
        Dataset::ProviderPolicies => vec![
            text("provider_key"),
            text("policy_version"),
            utc("effective_at"),
        ],
        Dataset::Merchants => vec![id("merchant_id"), text("status"), utc("created_at")],
        Dataset::ExportBatches => vec![
            id("batch_id"),
            Field::new("row_count", DataType::UInt64, false),
            utc("watermark_at"),
        ],
    });
    Arc::new(Schema::new_with_metadata(
        fields,
        [
            ("analytics.dataset".into(), dataset.name().into()),
            (
                "analytics.schema_version".into(),
                SCHEMA_VERSION.to_string(),
            ),
        ]
        .into(),
    ))
}

pub(crate) type Totals = BTreeMap<String, i128>;

pub(crate) fn empty_totals(dataset: Dataset) -> Totals {
    schema(dataset)
        .fields()
        .iter()
        .filter(|field| {
            field.data_type() == &MONEY
                && !matches!(
                    field.name().as_str(),
                    "refunded_minor" | "reserved_refund_minor"
                )
        })
        .map(|field| (field.name().clone(), 0))
        .collect()
}

/// Exact signed minor-unit sums per amount column. V1 committed money is INR only.
pub fn validate_batch(
    scope: TenantContext,
    dataset: Dataset,
    batch: &RecordBatch,
) -> Result<Totals, E> {
    if dataset.synthetic_only() && !scope.is_test() {
        return Err(E::Scope);
    }
    if batch.schema() != schema(dataset) {
        return Err(E::Schema);
    }
    let tenant = scope.tenant_id().to_string();
    let mode = scope.mode().as_str();
    let mut totals = empty_totals(dataset);
    for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        if !field.is_nullable() && array.null_count() != 0 {
            return Err(E::Data);
        }
        match field.data_type() {
            DataType::Utf8 => {
                let values = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or(E::Schema)?;
                for value in values.iter().flatten() {
                    match field.name().as_str() {
                        "tenant_id" if value != tenant => return Err(E::Scope),
                        "mode" if value != mode => return Err(E::Scope),
                        "currency" if value != "INR" => return Err(E::Data),
                        "tenant_id" | "mode" | "currency" => {}
                        name if name.ends_with("_id") => {
                            let id = value.parse::<Uuid>().map_err(|_| E::Data)?;
                            if id.is_nil() || id.to_string() != value {
                                return Err(E::Data);
                            }
                        }
                        _ if value.is_empty() || value.len() > 128 || value != value.trim() => {
                            return Err(E::Data);
                        }
                        _ => {}
                    }
                }
            }
            DataType::Decimal128(_, _) => {
                let values = array
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .ok_or(E::Schema)?;
                let mut total = totals.get_mut(field.name());
                let bound = i128::from(MAX_MONEY_MINOR);
                let minimum = if dataset == Dataset::MoneyEvents {
                    -bound
                } else {
                    0
                };
                for amount in values.iter().flatten() {
                    if !(minimum..=bound).contains(&amount) {
                        return Err(E::Data);
                    }
                    if let Some(total) = total.as_deref_mut() {
                        *total = total.checked_add(amount).ok_or(E::Data)?;
                    }
                }
            }
            DataType::Int64 if field.name() == "version" => {
                let versions = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or(E::Schema)?;
                if versions.values().iter().any(|version| *version <= 0) {
                    return Err(E::Data);
                }
            }
            _ => {}
        }
    }
    if dataset == Dataset::PaymentIntents {
        let money = |name| {
            batch
                .column_by_name(name)
                .and_then(|column| column.as_any().downcast_ref::<Decimal128Array>())
                .map(|array| array.values())
                .ok_or(E::Schema)
        };
        let committed = money("refunded_minor")?
            .iter()
            .zip(money("reserved_refund_minor")?.iter());
        if money("amount_minor")?
            .iter()
            .zip(committed)
            .any(|(amount, (refunded, reserved))| refunded + reserved > *amount)
        {
            return Err(E::Data);
        }
    }
    Ok(totals)
}

pub(crate) fn add_totals(left: &mut Totals, right: Totals) -> Result<(), E> {
    for (column, amount) in right {
        let sum = left.get_mut(&column).ok_or(E::Schema)?;
        *sum = sum.checked_add(amount).ok_or(E::Data)?;
    }
    Ok(())
}
