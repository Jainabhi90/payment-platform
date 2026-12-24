pub mod api;
pub mod error;
pub mod events;
pub mod money;

pub use api::{
    AttemptResponse, CreateAttemptRequest, CreateOrderRequest, CreateRefundRequest, OrderResponse,
    PaymentRail, RefundResponse, serialize_attempt_json, serialize_order_json,
    serialize_refund_json,
};
pub use error::{ErrorBody, ErrorCode, ErrorEnvelope, FieldError};
pub use events::{
    EventEnvelope, EventType, ExportManifestDto, ModeDto, PaymentEventData, RefundEventData,
    serialize_payment_event_envelope_json, serialize_refund_event_json,
};
pub use money::{MoneyDto, MoneyDtoError};

#[cfg(test)]
mod tests {
    use super::*;
    use domain::{Currency, EnvironmentMode, Money};

    #[test]
    fn contracts_roundtrip_and_envelopes_work() {
        let amt = Money::new(299_900, Currency::Inr).expect("valid money");
        let dto = MoneyDto::from(amt);
        assert_eq!(dto.amount_minor, "299900");
        assert_eq!(dto.currency, "INR");

        let parsed = Money::try_from(&dto).expect("valid dto");
        assert_eq!(parsed, amt);

        let err = ErrorEnvelope::new(
            ErrorCode::IdempotencyConflict,
            "Idempotency key reused with different payload",
            "req_01",
            Some("op_01".to_owned()),
        );
        assert_eq!(err.error.code, ErrorCode::IdempotencyConflict);

        let evt = EventEnvelope {
            id: "77777777-7777-4777-8777-777777777777".to_owned(),
            event_type: EventType::PaymentPaid,
            schema_version: "1".to_owned(),
            mode: ModeDto::from(EnvironmentMode::Test),
            tenant_id: "11111111-1111-4111-8111-111111111111".to_owned(),
            occurred_at: "2026-12-16T10:00:00Z".to_owned(),
            aggregate_id: "33333333-3333-4333-8333-333333333333".to_owned(),
            aggregate_version: 4,
            data: PaymentEventData {
                order_id: "22222222-2222-4222-8222-222222222222".to_owned(),
                amount_minor: dto.amount_minor,
                currency: dto.currency,
                status: "PAID".to_owned(),
                settlement_status: "EXPECTED".to_owned(),
            },
        };
        assert_eq!(evt.aggregate_version, 4);
    }
}
