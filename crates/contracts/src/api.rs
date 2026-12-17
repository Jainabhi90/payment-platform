use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PaymentRail {
    UpiIntent,
    UpiQr,
}

impl PaymentRail {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UpiIntent => "upi_intent",
            Self::UpiQr => "upi_qr",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateOrderRequest {
    pub merchant_reference: String,
    pub amount_minor: String,
    pub currency: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderResponse {
    pub id: String,
    pub intent_id: String,
    pub tenant_id: String,
    pub mode: String,
    pub merchant_reference: String,
    pub amount_minor: String,
    pub currency: String,
    pub status: String,
    pub intent_status: String,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateAttemptRequest {
    pub rail: PaymentRail,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptResponse {
    pub id: String,
    pub intent_id: String,
    pub operation_id: String,
    pub mode: String,
    pub status: String,
    pub created_at: String,
}

pub(crate) fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

pub fn serialize_order_json(o: &OrderResponse) -> String {
    format!(
        "{{\"id\":{},\"intent_id\":{},\"tenant_id\":{},\"mode\":{},\"merchant_reference\":{},\"amount_minor\":{},\"currency\":{},\"status\":{},\"intent_status\":{},\"created_at\":{}}}",
        json_escape(&o.id),
        json_escape(&o.intent_id),
        json_escape(&o.tenant_id),
        json_escape(&o.mode),
        json_escape(&o.merchant_reference),
        json_escape(&o.amount_minor),
        json_escape(&o.currency),
        json_escape(&o.status),
        json_escape(&o.intent_status),
        json_escape(&o.created_at),
    )
}

pub fn serialize_attempt_json(a: &AttemptResponse) -> String {
    format!(
        "{{\"id\":{},\"intent_id\":{},\"operation_id\":{},\"mode\":{},\"status\":{},\"created_at\":{}}}",
        json_escape(&a.id),
        json_escape(&a.intent_id),
        json_escape(&a.operation_id),
        json_escape(&a.mode),
        json_escape(&a.status),
        json_escape(&a.created_at),
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateRefundRequest {
    pub amount_minor: String,
    pub currency: String,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefundResponse {
    pub id: String,
    pub intent_id: String,
    pub attempt_id: String,
    pub operation_id: String,
    pub tenant_id: String,
    pub mode: String,
    pub provider_key: String,
    pub amount_minor: String,
    pub currency: String,
    pub status: String,
    pub reason: String,
    pub created_at: String,
}

pub fn serialize_refund_json(r: &RefundResponse) -> String {
    format!(
        "{{\"id\":{},\"intent_id\":{},\"attempt_id\":{},\"operation_id\":{},\"tenant_id\":{},\"mode\":{},\"provider_key\":{},\"amount_minor\":{},\"currency\":{},\"status\":{},\"reason\":{},\"created_at\":{}}}",
        json_escape(&r.id),
        json_escape(&r.intent_id),
        json_escape(&r.attempt_id),
        json_escape(&r.operation_id),
        json_escape(&r.tenant_id),
        json_escape(&r.mode),
        json_escape(&r.provider_key),
        json_escape(&r.amount_minor),
        json_escape(&r.currency),
        json_escape(&r.status),
        json_escape(&r.reason),
        json_escape(&r.created_at),
    )
}
