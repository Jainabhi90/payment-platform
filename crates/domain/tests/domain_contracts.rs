use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

use domain::{
    AccountId, AttemptId, AttemptStatus, Currency, EconomicEventId, EconomicEventIdentity,
    EconomicEventKind, EnvironmentMode, EvidenceId, EvidenceNamespace, InitiatePaymentCmd,
    InitiateRefundCmd, InquirePaymentQuery, InquireRefundQuery, IntentId, IntentStatus,
    JournalDirection, JournalEntryInput, JournalId, JournalLineInput, LedgerTxPort,
    LedgerValidationError, MAX_MONEY_MINOR, Money, MoneyError, NormalizedEvidence,
    NormalizedOutcome, NormalizedProviderResponse, OperationId, OrderId, PortError,
    ProviderCapabilities, ProviderPort, RefundId, TenantContext, TenantId, Uuid,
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
    assert_eq!(max.checked_mul_i64(1_000_000), Err(MoneyError::Overflow));
    assert_eq!(a.checked_mul_i64(-1), Err(MoneyError::NegativeAmount));
    assert_eq!(
        Money::from_digit_str("9223372036854775807", Currency::Inr),
        Err(MoneyError::OutOfBounds)
    );
    assert_eq!(
        Money::from_digit_str("99999999999999999999999999", Currency::Inr),
        Err(MoneyError::OutOfBounds)
    );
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

    let mut invalid = balanced.clone();
    invalid.journal_id = JournalId::from_bytes([0; 16]);
    assert_eq!(invalid.validate(), Err(LedgerValidationError::NilJournalId));

    let mut invalid = balanced.clone();
    invalid.source_event.event_id = EconomicEventId::from_bytes([0; 16]);
    assert_eq!(
        invalid.validate(),
        Err(LedgerValidationError::NilEconomicEventId)
    );

    let mut invalid = balanced.clone();
    invalid.lines[1].account_id = AccountId::from_bytes([0; 16]);
    assert_eq!(invalid.validate(), Err(LedgerValidationError::NilAccountId));

    let mut invalid = balanced.clone();
    for version in [0, u32::try_from(i32::MAX).unwrap() + 1] {
        invalid.source_event.template_version = version;
        assert_eq!(
            invalid.validate(),
            Err(LedgerValidationError::InvalidTemplateVersion)
        );
    }
    invalid.source_event.template_version = u32::try_from(i32::MAX).unwrap();
    assert_eq!(invalid.validate(), Ok(()));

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

fn block_on_ready<F: Future + Send>(fut: F) -> F::Output {
    fn noop_raw_waker() -> RawWaker {
        fn clone(_: *const ()) -> RawWaker {
            noop_raw_waker()
        }
        fn noop(_: *const ()) {}
        const VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
        RawWaker::new(core::ptr::null(), &VTABLE)
    }

    // SAFETY: vtable functions are no-ops and do not dereference the null data pointer.
    let waker = unsafe { Waker::from_raw(noop_raw_waker()) };
    let mut cx = Context::from_waker(&waker);
    let mut pinned = Box::pin(fut);
    match Pin::as_mut(&mut pinned).poll(&mut cx) {
        Poll::Ready(val) => val,
        Poll::Pending => panic!("test future unexpectedly returned Poll::Pending"),
    }
}

struct MockProvider;

impl ProviderPort for MockProvider {
    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            provider_key: "fake_bank_a".to_string(),
            supported_currencies: vec![Currency::Inr],
            min_amount: Money::inr(100).expect("min"),
            max_amount: Money::inr(10_000_000).expect("max"),
            supports_authenticated_inquiry: true,
            supports_idempotent_initiation: true,
            supports_refunds: true,
            supports_payouts: false,
        }
    }

    async fn initiate_payment(
        &self,
        cmd: InitiatePaymentCmd,
    ) -> Result<NormalizedProviderResponse, PortError> {
        Ok(NormalizedProviderResponse {
            outcome: NormalizedOutcome::Pending,
            is_final: false,
            provider_ref: Some(format!("ref_{}", cmd.operation_id)),
            raw_code: Some("PENDING".to_string()),
            mode: cmd.tenant.mode(),
            observed_at_rfc3339: "2026-12-16T10:00:00Z".to_string(),
            provider_timestamp_rfc3339: None,
            raw_sha256: [0u8; 32],
        })
    }

    async fn inquire_payment(
        &self,
        query: InquirePaymentQuery,
    ) -> Result<NormalizedEvidence, PortError> {
        let evidence_id: EvidenceId = "55555555-5555-4555-8555-555555555555"
            .parse()
            .expect("evidence id");
        Ok(NormalizedEvidence {
            evidence_id,
            provider_credit_id: query
                .provider_ref
                .unwrap_or_else(|| "utr_example".to_string()),
            namespace: EvidenceNamespace {
                provider: "fake_bank_a".to_string(),
                account_ref: "acct_01".to_string(),
                mode: query.tenant.mode(),
            },
            outcome: NormalizedOutcome::Succeeded,
            is_final: true,
            amount: Money::inr(299_900).expect("amount"),
            raw_sha256: [1u8; 32],
            raw_code: Some("00".to_string()),
            provider_timestamp_rfc3339: Some("2026-12-16T10:00:01Z".to_string()),
            observed_at_rfc3339: "2026-12-16T10:00:02Z".to_string(),
        })
    }

    async fn initiate_refund(
        &self,
        cmd: InitiateRefundCmd,
    ) -> Result<NormalizedProviderResponse, PortError> {
        Ok(NormalizedProviderResponse {
            outcome: NormalizedOutcome::Pending,
            is_final: false,
            provider_ref: Some(format!("rref_{}", cmd.operation_id)),
            raw_code: None,
            mode: cmd.tenant.mode(),
            observed_at_rfc3339: "2026-12-16T10:00:03Z".to_string(),
            provider_timestamp_rfc3339: None,
            raw_sha256: [2u8; 32],
        })
    }

    async fn inquire_refund(
        &self,
        query: InquireRefundQuery,
    ) -> Result<NormalizedEvidence, PortError> {
        let evidence_id: EvidenceId = "66666666-6666-4666-8666-666666666666"
            .parse()
            .expect("evidence id");
        Ok(NormalizedEvidence {
            evidence_id,
            provider_credit_id: query
                .provider_refund_ref
                .unwrap_or_else(|| "r_utr_example".to_string()),
            namespace: EvidenceNamespace {
                provider: "fake_bank_a".to_string(),
                account_ref: "acct_01".to_string(),
                mode: query.tenant.mode(),
            },
            outcome: NormalizedOutcome::Succeeded,
            is_final: true,
            amount: Money::inr(299_900).expect("amount"),
            raw_sha256: [3u8; 32],
            raw_code: Some("00".to_string()),
            provider_timestamp_rfc3339: Some("2026-12-16T10:00:04Z".to_string()),
            observed_at_rfc3339: "2026-12-16T10:00:05Z".to_string(),
        })
    }
}

struct MockLedgerTx {
    posted: Vec<JournalId>,
}

impl LedgerTxPort for MockLedgerTx {
    async fn post_journal(&mut self, entry: JournalEntryInput) -> Result<JournalId, PortError> {
        entry
            .validate()
            .map_err(|err| PortError::Validation(err.to_string()))?;
        self.posted.push(entry.journal_id);
        Ok(entry.journal_id)
    }
}

#[test]
fn provider_and_ledger_ports_satisfy_send_and_ergonomics() {
    let tenant_id: TenantId = "33333333-3333-4333-8333-333333333333"
        .parse()
        .expect("tenant");
    let order_id: OrderId = "11111111-1111-4111-8111-111111111111"
        .parse()
        .expect("order");
    let attempt_id: AttemptId = "22222222-2222-4222-8222-222222222222"
        .parse()
        .expect("attempt");
    let operation_id: OperationId = "44444444-4444-4444-8444-444444444444".parse().expect("op");
    let refund_id: RefundId = "77777777-7777-4777-8777-777777777777"
        .parse()
        .expect("refund");
    let journal_id: JournalId = "88888888-8888-4888-8888-888888888888"
        .parse()
        .expect("journal");
    let event_id: EconomicEventId = "99999999-9999-4999-8999-999999999999"
        .parse()
        .expect("event");
    let acct_a: AccountId = "aaaa1111-1111-4111-8111-111111111111"
        .parse()
        .expect("acct a");
    let acct_b: AccountId = "bbbb1111-1111-4111-8111-111111111111"
        .parse()
        .expect("acct b");

    let tenant = TenantContext::new(tenant_id, EnvironmentMode::Test);
    let provider = MockProvider;
    assert!(provider.capabilities().supports_authenticated_inquiry);

    let init = block_on_ready(provider.initiate_payment(InitiatePaymentCmd {
        tenant,
        order_id,
        attempt_id,
        operation_id,
        idempotency_key: "idem_01".to_string(),
        amount: Money::inr(299_900).expect("amt"),
        order_ref: "ord_ref_01".to_string(),
        timeout_ms: 5_000,
    }))
    .expect("initiate_payment");
    assert_eq!(init.outcome, NormalizedOutcome::Pending);
    assert!(!init.is_final);

    let ev = block_on_ready(provider.inquire_payment(InquirePaymentQuery {
        tenant,
        attempt_id,
        operation_id,
        provider_ref: init.provider_ref,
    }))
    .expect("inquire_payment");
    assert_eq!(ev.outcome, NormalizedOutcome::Succeeded);
    assert!(ev.is_final);

    let refund_init = block_on_ready(provider.initiate_refund(InitiateRefundCmd {
        tenant,
        refund_id,
        operation_id,
        idempotency_key: "idem_ref_01".to_string(),
        amount: Money::inr(299_900).expect("amt"),
        provider_payment_ref: "utr_01".to_string(),
    }))
    .expect("initiate_refund");
    assert_eq!(refund_init.outcome, NormalizedOutcome::Pending);

    let refund_ev = block_on_ready(provider.inquire_refund(InquireRefundQuery {
        tenant,
        refund_id,
        operation_id,
        provider_refund_ref: refund_init.provider_ref,
    }))
    .expect("inquire_refund");
    assert_eq!(refund_ev.outcome, NormalizedOutcome::Succeeded);

    let mut ledger = MockLedgerTx { posted: Vec::new() };
    let posted_id = block_on_ready(ledger.post_journal(JournalEntryInput {
        journal_id,
        tenant,
        source_event: EconomicEventIdentity {
            event_id,
            tenant_id,
            mode: EnvironmentMode::Test,
            kind: EconomicEventKind::PaymentCaptured,
            template_version: 1,
        },
        lines: vec![
            JournalLineInput {
                account_id: acct_a,
                direction: JournalDirection::Debit,
                amount: Money::inr(299_900).expect("amt"),
            },
            JournalLineInput {
                account_id: acct_b,
                direction: JournalDirection::Credit,
                amount: Money::inr(299_900).expect("amt"),
            },
        ],
    }))
    .expect("post_journal");
    assert_eq!(posted_id, journal_id);
    assert_eq!(ledger.posted, vec![journal_id]);
}
