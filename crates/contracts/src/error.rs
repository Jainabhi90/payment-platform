use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    ValidationError,
    InvalidCredential,
    Forbidden,
    ResourceNotFound,
    IdempotencyConflict,
    OperationInProgress,
    CapabilityUnsupported,
    RateLimited,
    TemporarilyUnavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldError {
    pub field: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: ErrorCode,
    pub message: String,
    pub request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    #[serde(default)]
    pub field_errors: Vec<FieldError>,
}

/// Canonical `/v1` API error envelope (`docs/api-contracts.md`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorEnvelope {
    pub error: ErrorBody,
}

impl ErrorEnvelope {
    pub fn new(
        code: ErrorCode,
        message: impl Into<String>,
        request_id: impl Into<String>,
        operation_id: Option<String>,
    ) -> Self {
        Self {
            error: ErrorBody {
                code,
                message: message.into(),
                request_id: request_id.into(),
                operation_id,
                field_errors: Vec::new(),
            },
        }
    }
}
