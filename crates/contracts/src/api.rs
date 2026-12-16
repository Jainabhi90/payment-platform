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
