use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventType {
    #[serde(rename = "payment.processing")]
    PaymentProcessing,
    #[serde(rename = "payment.paid")]
    PaymentPaid,
    #[serde(rename = "payment.failed")]
    PaymentFailed,
    #[serde(rename = "payment.review_opened")]
    PaymentReviewOpened,
    #[serde(rename = "refund.updated")]
    RefundUpdated,
    #[serde(rename = "settlement.updated")]
    SettlementUpdated,
    #[serde(rename = "recon.case_updated")]
    ReconCaseUpdated,
}

impl From<domain::payment::orchestration::PaymentNotice> for EventType {
    fn from(notice: domain::payment::orchestration::PaymentNotice) -> Self {
        use domain::payment::orchestration::PaymentNotice;
        match notice {
            PaymentNotice::Processing => Self::PaymentProcessing,
            PaymentNotice::Paid => Self::PaymentPaid,
            PaymentNotice::Failed => Self::PaymentFailed,
            PaymentNotice::ReviewOpened => Self::PaymentReviewOpened,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModeDto {
    Test,
    Live,
}

impl From<domain::EnvironmentMode> for ModeDto {
    fn from(mode: domain::EnvironmentMode) -> Self {
        match mode {
            domain::EnvironmentMode::Test => Self::Test,
            domain::EnvironmentMode::Live => Self::Live,
        }
    }
}

/// Canonical outbox/webhook event envelope (`docs/event-contracts.md`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventEnvelope<T> {
    pub id: String,
    #[serde(rename = "type")]
    pub event_type: EventType,
    pub schema_version: String,
    pub mode: ModeDto,
    pub tenant_id: String,
    pub occurred_at: String,
    pub aggregate_id: String,
    pub aggregate_version: u64,
    pub data: T,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PaymentEventData {
    pub order_id: String,
    pub amount_minor: String,
    pub currency: String,
    pub status: String,
    pub settlement_status: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefundEventData {
    pub refund_id: String,
    pub intent_id: String,
    pub operation_id: String,
    pub provider_key: String,
    pub amount_minor: String,
    pub currency: String,
    pub status: String,
}

pub fn serialize_refund_event_json(d: &RefundEventData) -> String {
    use crate::api::json_escape;
    format!(
        "{{\"refund_id\":{},\"intent_id\":{},\"operation_id\":{},\"provider_key\":{},\"amount_minor\":{},\"currency\":{},\"status\":{}}}",
        json_escape(&d.refund_id),
        json_escape(&d.intent_id),
        json_escape(&d.operation_id),
        json_escape(&d.provider_key),
        json_escape(&d.amount_minor),
        json_escape(&d.currency),
        json_escape(&d.status),
    )
}

fn event_type_str(t: EventType) -> &'static str {
    match t {
        EventType::PaymentProcessing => "payment.processing",
        EventType::PaymentPaid => "payment.paid",
        EventType::PaymentFailed => "payment.failed",
        EventType::PaymentReviewOpened => "payment.review_opened",
        EventType::RefundUpdated => "refund.updated",
        EventType::SettlementUpdated => "settlement.updated",
        EventType::ReconCaseUpdated => "recon.case_updated",
    }
}

fn mode_dto_str(m: ModeDto) -> &'static str {
    match m {
        ModeDto::Test => "test",
        ModeDto::Live => "live",
    }
}

/// Formats a UTC UNIX timestamp in seconds as `YYYY-MM-DDTHH:MM:SSZ` (RFC3339).
pub fn format_unix_secs_rfc3339(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3_600;
    let min = (rem % 3_600) / 60;
    let sec = rem % 60;

    // Howard Hinnant civil-from-days algorithm (proleptic Gregorian).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };

    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}Z")
}

fn serialize_envelope_with_raw_data_json<T>(e: &EventEnvelope<T>, raw_data_json: &str) -> String {
    use crate::api::json_escape;
    format!(
        "{{\"id\":{},\"type\":{},\"schema_version\":{},\"mode\":{},\"tenant_id\":{},\"occurred_at\":{},\"aggregate_id\":{},\"aggregate_version\":{},\"data\":{}}}",
        json_escape(&e.id),
        json_escape(event_type_str(e.event_type)),
        json_escape(&e.schema_version),
        json_escape(mode_dto_str(e.mode)),
        json_escape(&e.tenant_id),
        json_escape(&e.occurred_at),
        json_escape(&e.aggregate_id),
        e.aggregate_version,
        raw_data_json,
    )
}

pub fn serialize_payment_event_envelope_json(e: &EventEnvelope<PaymentEventData>) -> String {
    use crate::api::json_escape;
    let data = format!(
        "{{\"order_id\":{},\"amount_minor\":{},\"currency\":{},\"status\":{},\"settlement_status\":{}}}",
        json_escape(&e.data.order_id),
        json_escape(&e.data.amount_minor),
        json_escape(&e.data.currency),
        json_escape(&e.data.status),
        json_escape(&e.data.settlement_status),
    );
    serialize_envelope_with_raw_data_json(e, &data)
}

pub fn serialize_refund_event_envelope_json(e: &EventEnvelope<RefundEventData>) -> String {
    let data = serialize_refund_event_json(&e.data);
    serialize_envelope_with_raw_data_json(e, &data)
}

/// Export manifest contract DTO for committed fact exports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportManifestDto {
    pub manifest_id: String,
    pub tenant_id: String,
    pub mode: ModeDto,
    pub schema_version: String,
    pub exported_at: String,
    pub row_count: u64,
    pub sha256: String,
}
