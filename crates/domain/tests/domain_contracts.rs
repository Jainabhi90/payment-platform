use domain::{
    AccountId, AttemptId, AttemptStatus, Currency, EconomicEventId, EconomicEventIdentity,
    EconomicEventKind, EnvironmentMode, EvidenceId, IntentId, IntentStatus, JournalDirection,
    JournalEntryInput, JournalId, JournalLineInput, LedgerValidationError, MAX_MONEY_MINOR, Money,
    MoneyError, OperationId, OrderId, TenantContext, TenantId, Uuid,
};

#[test]
fn money_inr_bounds_and_checked_arithmetic() {
    let zero = Money::inr(0).expect("zero INR is valid");
    assert!(zero.is_zero());
    assert_eq!(zero.to_digit_string(), "0");

    assert_eq!(Money::inr(-1), Err(MoneyError::NegativeAmount));
    assert_eq!(
        Money::inr(MAX_MONEY_MINOR + 1),
        Err(MoneyError::OutOfBounds)
    );

    let a = Money::inr(299_900).expect("valid amount");
    let b = Money::inr(100).expect("valid amount");
    assert_eq!(a.checked_add(b).expect("add").amount_minor(), 300_000);
    assert_eq!(a.checked_sub(b).expect("sub").amount_minor(), 299_800);
    assert_eq!(b.checked_sub(a), Err(MoneyError::Underflow));

    let max = Money::inr(MAX_MONEY_MINOR).expect("max valid");
    assert_eq!(max.checked_add(b), Err(MoneyError::OutOfBounds));
    assert_eq!(max.checked_mul_i64(2), Err(MoneyError::OutOfBounds));
    assert_eq!(a.checked_mul_i64(-1), Err(MoneyError::NegativeAmount));
}

#[test]
fn money_digit_string_parsing_is_strict() {
    assert_eq!(
        Money::from_digit_str("0", Currency::Inr)
            .expect("zero")
            .amount_minor(),
        0
    );
    assert_eq!(
        Money::from_digit_str("299900", Currency::Inr)
            .expect("2999.00 INR")
            .amount_minor(),
        299_900
    );

    for bad in ["", "00", "01", "-1", "+10", "10.00", "100 ", "abc"] {
        assert_eq!(
            Money::from_digit_str(bad, Currency::Inr),
            Err(MoneyError::InvalidDigitString),
            "expected '{bad}' to be rejected"
        );
    }
    assert!("USD".parse::<Currency>().is_err());
}

#[test]
fn typed_uuids_roundtrip_and_reject_invalid_inputs() {
    let raw = "33333333-3333-4333-8333-333333333333";
    let parsed: Uuid = raw.parse().expect("valid uuid");
    assert_eq!(parsed.to_string(), raw);
    assert!(!parsed.is_nil());

    let order_id = OrderId::new(parsed);
    let intent_id: IntentId = raw.parse().expect("intent id");
    let attempt_id: AttemptId = raw.parse().expect("attempt id");
    let op_id: OperationId = raw.parse().expect("operation id");
    let ev_id: EvidenceId = raw.parse().expect("evidence id");
    let econ_id: EconomicEventId = raw.parse().expect("economic event id");

    assert_eq!(order_id.as_uuid(), intent_id.as_uuid());
    assert_eq!(attempt_id.to_string(), raw);
    assert_eq!(op_id.to_string(), raw);
    assert_eq!(ev_id.to_string(), raw);
    assert_eq!(econ_id.to_string(), raw);

    assert!("not-a-uuid".parse::<Uuid>().is_err());
    assert!("33333333333343338333333333333333".parse::<Uuid>().is_err());
    assert!(
        "33333333-3333-4333-8333-33333333333z"
            .parse::<Uuid>()
            .is_err()
    );
}

#[test]
fn tenant_context_and_state_transition_guards() {
    let tenant_id: TenantId = "33333333-3333-4333-8333-333333333333"
        .parse()
        .expect("tenant id");
    let ctx = TenantContext::new(tenant_id, "test".parse::<EnvironmentMode>().expect("mode"));
    assert!(ctx.is_test());
    assert!(!ctx.is_live());
    assert!("staging".parse::<EnvironmentMode>().is_err());

    assert!(AttemptStatus::Unknown.blocks_provider_fallback());
    assert!(AttemptStatus::Pending.blocks_provider_fallback());
    assert!(AttemptStatus::Dispatched.blocks_provider_fallback());
    assert!(!AttemptStatus::Failed.blocks_provider_fallback());

    assert!(AttemptStatus::Unknown.can_transition_to(AttemptStatus::Succeeded));
    assert!(AttemptStatus::Unknown.can_transition_to(AttemptStatus::Failed));
    assert!(!AttemptStatus::Created.can_transition_to(AttemptStatus::Succeeded));

    assert!(IntentStatus::Paid.is_terminal_collection());
    assert!(!IntentStatus::Paid.can_transition_to(IntentStatus::Failed));
    assert!(IntentStatus::Failed.can_transition_to(IntentStatus::Processing));
}

#[test]
fn journal_validation_enforces_balance_lines_and_scope() {
    let tenant_id: TenantId = "33333333-3333-4333-8333-333333333333"
        .parse()
        .expect("tenant");
    let other_tenant: TenantId = "44444444-4444-4444-8444-444444444444"
        .parse()
        .expect("other tenant");
    let journal_id: JournalId = "11111111-1111-4111-8111-111111111111"
        .parse()
        .expect("journal");
    let event_id: EconomicEventId = "22222222-2222-4222-8222-222222222222"
        .parse()
        .expect("event");
    let acct_a: AccountId = "aaaa1111-1111-4111-8111-111111111111"
        .parse()
        .expect("acct a");
    let acct_b: AccountId = "bbbb1111-1111-4111-8111-111111111111"
        .parse()
        .expect("acct b");

    let tenant = TenantContext::new(tenant_id, EnvironmentMode::Test);
    let source_event = EconomicEventIdentity {
        event_id,
        tenant_id,
        mode: EnvironmentMode::Test,
        kind: EconomicEventKind::PaymentCaptured,
        template_version: 1,
    };

    let balanced = JournalEntryInput {
        journal_id,
        tenant,
        source_event,
        lines: vec![
            JournalLineInput {
                account_id: acct_a,
                direction: JournalDirection::Debit,
                amount: Money::inr(299_900).expect("amount"),
            },
            JournalLineInput {
                account_id: acct_b,
                direction: JournalDirection::Credit,
                amount: Money::inr(299_900).expect("amount"),
            },
        ],
    };
    assert_eq!(balanced.validate(), Ok(()));

    let unbalanced = JournalEntryInput {
        lines: vec![
            JournalLineInput {
                account_id: acct_a,
                direction: JournalDirection::Debit,
                amount: Money::inr(299_900).expect("amount"),
            },
            JournalLineInput {
                account_id: acct_b,
                direction: JournalDirection::Credit,
                amount: Money::inr(299_800).expect("amount"),
            },
        ],
        ..balanced.clone()
    };
    assert_eq!(
        unbalanced.validate(),
        Err(LedgerValidationError::UnbalancedJournal {
            debits: 299_900,
            credits: 299_800
        })
    );

    let too_few = JournalEntryInput {
        lines: vec![balanced.lines[0]],
        ..balanced.clone()
    };
    assert_eq!(too_few.validate(), Err(LedgerValidationError::TooFewLines));

    let zero_line = JournalEntryInput {
        lines: vec![
            JournalLineInput {
                account_id: acct_a,
                direction: JournalDirection::Debit,
                amount: Money::inr(0).expect("zero"),
            },
            JournalLineInput {
                account_id: acct_b,
                direction: JournalDirection::Credit,
                amount: Money::inr(0).expect("zero"),
            },
        ],
        ..balanced.clone()
    };
    assert_eq!(
        zero_line.validate(),
        Err(LedgerValidationError::ZeroAmountLine)
    );

    let scope_mismatch = JournalEntryInput {
        source_event: EconomicEventIdentity {
            tenant_id: other_tenant,
            ..source_event
        },
        ..balanced
    };
    assert_eq!(
        scope_mismatch.validate(),
        Err(LedgerValidationError::ScopeMismatch)
    );
}
