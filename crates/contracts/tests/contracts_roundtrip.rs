use contracts::{
    ErrorCode, ErrorEnvelope, EventEnvelope, EventType, ExportManifestDto, ModeDto, MoneyDto,
    PaymentEventData,
};
use domain::{EnvironmentMode, Money};

#[test]
fn money_dto_roundtrips_with_domain_money() {
    let money = Money::inr(299_900).expect("valid money");
    let dto = MoneyDto::from(money);
    assert_eq!(dto.amount_minor, "299900");
    assert_eq!(dto.currency, "INR");

    let back = Money::try_from(&dto).expect("valid dto");
    assert_eq!(back, money);

    let invalid = MoneyDto {
        amount_minor: "0299900".to_string(),
        currency: "INR".to_string(),
    };
    assert!(Money::try_from(&invalid).is_err());
}

#[test]
fn error_envelope_and_event_envelope_construct_cleanly() {
    let err = ErrorEnvelope::new(
        ErrorCode::IdempotencyConflict,
        "Idempotency key reused with a different request payload.",
        "req_01",
        Some("op_01".to_string()),
    );
    assert_eq!(err.error.code, ErrorCode::IdempotencyConflict);
    assert_eq!(err.error.operation_id.as_deref(), Some("op_01"));

    let evt = EventEnvelope {
        id: "evt_01".to_string(),
        event_type: EventType::PaymentPaid,
        schema_version: "1".to_string(),
        mode: ModeDto::from(EnvironmentMode::Test),
        tenant_id: "33333333-3333-4333-8333-333333333333".to_string(),
        occurred_at: "2026-12-16T10:00:00Z".to_string(),
        aggregate_id: "pi_01".to_string(),
        aggregate_version: 4,
        data: PaymentEventData {
            order_id: "ord_01".to_string(),
            amount_minor: "299900".to_string(),
            currency: "INR".to_string(),
            status: "PAID".to_string(),
            settlement_status: "EXPECTED".to_string(),
        },
    };
    assert_eq!(evt.aggregate_version, 4);
    assert_eq!(evt.mode, ModeDto::Test);

    let manifest = ExportManifestDto {
        manifest_id: "00000000-0000-4000-8000-000000000010".to_string(),
        tenant_id: "33333333-3333-4333-8333-333333333333".to_string(),
        mode: ModeDto::Test,
        schema_version: "1".to_string(),
        exported_at: "2026-12-16T10:00:00Z".to_string(),
        row_count: 1,
        sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_string(),
    };
    assert_eq!(manifest.row_count, 1);
}

#[test]
fn payment_orchestration_notices_keep_the_v1_wire_names() {
    use domain::payment::orchestration::PaymentNotice;
    use serde::{
        Deserialize,
        de::value::{Error, StrDeserializer},
    };

    for (notice, wire_name) in [
        (PaymentNotice::Processing, "payment.processing"),
        (PaymentNotice::Paid, "payment.paid"),
        (PaymentNotice::Failed, "payment.failed"),
        (PaymentNotice::ReviewOpened, "payment.review_opened"),
    ] {
        let wire = StrDeserializer::<Error>::new(wire_name);
        assert_eq!(
            EventType::deserialize(wire).unwrap(),
            EventType::from(notice)
        );
    }
}
