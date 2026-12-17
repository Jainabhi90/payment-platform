use super::*;
use crate::payment::evidence::{AuthenticationFailed, InquiryTimePolicy, PaymentIdentity};
use crate::payment::orchestration::CreditKey;
use crate::{
    AccountId, AttemptId, Currency, EnvironmentMode, EvidenceId, JournalDirection, JournalId,
    JournalLineInput, MAX_MONEY_MINOR, NormalizedEvidence, OrderId, TenantId,
};

fn money(value: i64) -> Money {
    Money::inr(value).unwrap()
}

fn capture(total: i64) -> RefundCapture {
    let tenant = TenantContext::new(TenantId::from_bytes([1; 16]), EnvironmentMode::Test);
    let claim = CreditClaim {
        namespace: EvidenceNamespace {
            provider: "bank-a".into(),
            account_ref: "merchant-processor-a".into(),
            mode: tenant.mode(),
        },
        provider_credit_id: "provider-capture-1".into(),
        payment: PaymentIdentity {
            tenant,
            operation_id: OperationId::from_bytes([2; 16]),
            attempt_id: AttemptId::from_bytes([3; 16]),
            order_id: OrderId::from_bytes([4; 16]),
            order_reference: "fees".into(),
            beneficiary: "merchant".into(),
        },
        amount: money(total),
    };
    let binding = CreditBinding {
        key: CreditKey {
            namespace: &claim.namespace,
            provider_credit_id: &claim.provider_credit_id,
        },
        event: EconomicEventIdentity {
            event_id: EconomicEventId::from_bytes([5; 16]),
            tenant_id: tenant.tenant_id(),
            mode: tenant.mode(),
            kind: EconomicEventKind::PaymentCaptured,
            template_version: 1,
        },
    };
    RefundCapture::from_committed(&claim, binding, "provider-payment-1".into()).unwrap()
}

fn caps(provider: &str) -> ProviderCapabilities {
    ProviderCapabilities {
        provider_key: provider.into(),
        supported_currencies: vec![Currency::Inr],
        min_amount: money(10),
        max_amount: money(MAX_MONEY_MINOR),
        supports_authenticated_inquiry: true,
        supports_idempotent_initiation: true,
        supports_refunds: true,
        supports_payouts: false,
    }
}

fn refund_provider<'a>(
    capture: &'a RefundCapture,
    caps: &'a ProviderCapabilities,
) -> RefundProvider<'a> {
    RefundProvider {
        tenant: capture.claim.payment.tenant,
        namespace: &capture.claim.namespace,
        capabilities: caps,
        inquiry_source: "signed-bank-inquiry",
        inquiry_key_id: "refund-key",
    }
}

fn request(capture: &RefundCapture, serial: u8, amount: i64) -> RefundRequest {
    RefundRequest {
        tenant: capture.claim.payment.tenant,
        capture_event_id: capture.event.event_id,
        refund_id: RefundId::from_bytes([serial; 16]),
        operation_id: OperationId::from_bytes([serial + 100; 16]),
        amount: money(amount),
        template_version: 3,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Book {
    capture: RefundCapture,
    balance: RefundBalance,
    version: u64,
    held: bool,
}

impl Book {
    fn new(amount: i64) -> Self {
        Self {
            capture: capture(amount),
            balance: RefundBalance::new(money(amount), money(0), money(0)).unwrap(),
            version: 0,
            held: false,
        }
    }

    fn snapshot(&self) -> CaptureRefunds<'_> {
        CaptureRefunds {
            capture: &self.capture,
            payment_status: IntentStatus::Paid,
            balance: self.balance,
            version: self.version,
            held: self.held,
        }
    }

    fn reserve(&self, serial: u8, amount: i64) -> Result<RefundReservation, RefundError> {
        reserve_refund(
            self.snapshot(),
            request(&self.capture, serial, amount),
            refund_provider(&self.capture, &caps("bank-a")),
        )
    }

    fn commit_reservation(&mut self, res: RefundReservation) -> Result<Row, RefundError> {
        res.validate_against(self.snapshot())?;
        let job = lease(res.job(), 1, 1);
        self.balance = res.balance();
        self.version = res.capture_version().next;
        let held = res.operation.submission().amount;
        let notice = res.outbox();
        let version = res.refund_version();
        Ok(Row {
            op: res.operation,
            status: S::Requested,
            version,
            held,
            finality_held: false,
            job: Some(job),
            progress: InquiryProgress::default(),
            claim: None,
            journals: vec![],
            notices: vec![notice],
            reviews: vec![],
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    op: RefundOperation,
    status: S,
    version: u64,
    held: Money,
    finality_held: bool,
    job: Option<RefundLease>,
    progress: InquiryProgress,
    claim: Option<RefundClaim>,
    journals: Vec<JournalEntryInput>,
    notices: Vec<RefundNotice>,
    reviews: Vec<RefundReview>,
}

impl Row {
    fn view<'a>(&'a self, book: &'a Book) -> RefundView<'a> {
        RefundView {
            operation: &self.op,
            status: self.status,
            version: self.version,
            reservation: self.held,
            finality_held: self.finality_held,
            inquiry: self.progress,
            capture: book.snapshot(),
        }
    }
    fn lease(&self) -> RefundLease {
        self.job.unwrap()
    }

    fn review_job(&mut self, id: u8) {
        self.job = Some(lease(self.op.job(RefundJobKind::ReviewInquiry), id, 1));
        self.progress = InquiryProgress::default();
    }

    fn commit(
        &mut self,
        book: &mut Book,
        cmd: &RefundCommit,
        now: u64,
        fail: Option<Fault>,
    ) -> Result<(), RefundError> {
        cmd.validate_against(self.view(book), self.lease(), now)?;
        let mut row = self.clone();
        let mut ledger = book.clone();
        ledger.balance = cmd.balance();
        ledger.version = cmd.capture_version().next;
        ledger.held |= cmd.hold_refunds();
        row.status = cmd.status();
        row.version = cmd.refund_version().next;
        row.held = cmd.reservation();
        row.finality_held |= cmd.hold_refunds();
        if fail == Some(Fault::Balance) {
            return Err(RefundError::InvalidBalance);
        }
        if let Some(claim) = cmd.claim() {
            assert!(row.claim.is_none() && cmd.evidence().is_some() && cmd.outbox().is_some());
            row.claim = Some(claim.clone());
            if fail == Some(Fault::Claim) {
                return Err(RefundError::MissingClaimLookup);
            }
            let posting = journal(cmd.operation());
            cmd.validate_journal(&posting)?;
            row.journals.push(posting);
            if fail == Some(Fault::Journal) {
                return Err(RefundError::InvalidJournal);
            }
        }
        row.notices.extend(cmd.outbox());
        if fail == Some(Fault::Outbox) {
            return Err(RefundError::StaleVersion);
        }
        row.reviews.extend(cmd.review());
        if let Some(progress) = cmd.inquiry() {
            row.progress = progress;
        }
        match cmd.job() {
            RefundJobUpdate::RecordSend(marker) => {
                row.job.as_mut().unwrap().send_marker = RefundSendMarker::Recorded(marker)
            }
            RefundJobUpdate::Finish => row.job = None,
            RefundJobUpdate::EnqueueInquiry(job) => row.job = Some(lease(job, 2, 1)),
            RefundJobUpdate::DeferUntil(_) => {
                let fence = &mut row.job.as_mut().unwrap().fence;
                fence.generation = fence.generation.checked_add(1).unwrap();
            }
        }
        *self = row;
        *book = ledger;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    Balance,
    Claim,
    Journal,
    Outbox,
}

fn lease(job: RefundJob, row: u8, generation: u64) -> RefundLease {
    RefundLease {
        fence: RefundFence {
            job,
            row_id: Uuid::from_bytes([row; 16]),
            generation: NonZeroU64::new(generation).unwrap(),
        },
        expires_at: 500,
        send_marker: RefundSendMarker::Unsent,
    }
}

fn journal(op: &RefundOperation) -> JournalEntryInput {
    let amount = op.submit.amount;
    JournalEntryInput {
        journal_id: JournalId::from_bytes([90; 16]),
        tenant: op.submit.tenant,
        source_event: op.economic_event(),
        lines: vec![
            JournalLineInput {
                account_id: AccountId::from_bytes([91; 16]),
                direction: JournalDirection::Debit,
                amount,
            },
            JournalLineInput {
                account_id: AccountId::from_bytes([92; 16]),
                direction: JournalDirection::Credit,
                amount,
            },
        ],
    }
}

fn prepare(book: &mut Book, serial: u8, amount: i64) -> Row {
    let res = book.reserve(serial, amount).unwrap();
    book.commit_reservation(res).unwrap()
}

fn submit(book: &mut Book, row: &mut Row, now: u64) -> RefundSendReceipt {
    let lease = row.lease();
    let RefundSubmission::Send {
        before_send,
        permit,
    } = begin_refund_submission(
        row.view(book),
        lease.fence,
        lease,
        now,
        Uuid::from_bytes([80; 16]),
    )
    .unwrap()
    else {
        panic!("expected send");
    };
    row.commit(book, &before_send, now, None).unwrap();
    let (cmd, receipt) = permit.authorize(row.view(book), row.lease(), now).unwrap();
    assert_eq!(&cmd, row.op.submission());
    receipt
}

fn lose_response(book: &mut Book, row: &mut Row, now: u64) {
    let receipt = submit(book, row, now);
    let plan =
        finish_refund_submission(row.view(book), receipt, row.lease(), now + 1, None).unwrap();
    row.commit(book, &plan, now + 1, None).unwrap();
}

fn backoff() -> InquiryBackoff {
    InquiryBackoff::new(5, 20, 3).unwrap()
}

fn inquiry(book: &Book, row: &Row, now: u64) -> RefundInquiryCall {
    let lease = row.lease();
    let RefundInquiryPlan::Call(call) =
        begin_refund_inquiry(row.view(book), lease.fence, lease, backoff(), now).unwrap()
    else {
        panic!("expected inquiry");
    };
    assert_eq!(call.query().operation_id, row.op.submit.operation_id);
    assert_eq!(call.query().refund_id, row.op.submit.refund_id);
    *call
}

struct Authenticator(RefundInquiryClaims);

impl RefundAuthenticator for Authenticator {
    fn authenticate_refund(
        &self,
        _: &RefundOperation,
        response: &[u8],
    ) -> Result<RefundInquiryClaims, AuthenticationFailed> {
        if response == b"fixture-signed-refund" {
            Ok(self.0.clone())
        } else {
            Err(AuthenticationFailed)
        }
    }
}

fn claims(
    op: &RefundOperation,
    outcome: NormalizedOutcome,
    key: &str,
    at: u64,
    serial: u8,
) -> RefundInquiryClaims {
    RefundInquiryClaims {
        tenant: op.submit.tenant,
        refund_id: op.submit.refund_id,
        operation_id: op.submit.operation_id,
        original_payment_ref: op.submit.provider_payment_ref.clone(),
        source: op.inquiry_source.clone(),
        key_id: op.inquiry_key_id.clone(),
        currency_code: "INR".into(),
        signed_at: at,
        definitive_no_refund: outcome == NormalizedOutcome::Failed,
        evidence: NormalizedEvidence {
            evidence_id: EvidenceId::from_bytes([serial; 16]),
            provider_credit_id: key.into(),
            namespace: op.capture.claim.namespace.clone(),
            outcome,
            is_final: matches!(
                outcome,
                NormalizedOutcome::Failed | NormalizedOutcome::Succeeded
            ),
            amount: op.submit.amount,
            raw_sha256: [serial; 32],
            observed_at_rfc3339: String::new(),
            raw_code: None,
            provider_timestamp_rfc3339: None,
        },
    }
}

fn verify(
    op: &RefundOperation,
    payload: RefundInquiryClaims,
    now: u64,
) -> Result<RefundInquiryObservation, RefundEvidenceError> {
    verify_refund_inquiry(
        &Authenticator(payload),
        op,
        InquiryTimePolicy {
            now,
            max_age: 8,
            max_future_skew: 1,
        },
        b"fixture-signed-refund",
    )
}

fn final_plan(
    book: &Book,
    row: &Row,
    now: u64,
    payload: RefundInquiryClaims,
    lookup: RefundClaimLookup<'_>,
) -> RefundCommit {
    finish_refund_inquiry(
        row.view(book),
        inquiry(book, row, now),
        row.lease(),
        backoff(),
        now,
        RefundInquiryResult::Response(verify(&row.op, payload, now)),
        lookup,
    )
    .unwrap()
}

#[test]
fn all_refund_state_edges_are_explicit() {
    for status in [
        S::Requested,
        S::Submitting,
        S::Pending,
        S::Unknown,
        S::Succeeded,
        S::Failed,
        S::Rejected,
    ] {
        for (event, allowed, to) in [
            (Event::Submit, &[S::Requested][..], S::Submitting),
            (Event::RejectUnsent, &[S::Requested][..], S::Rejected),
            (Event::Pending, &[S::Submitting][..], S::Pending),
            (
                Event::Uncertain,
                &[S::Submitting, S::Pending][..],
                S::Unknown,
            ),
            (
                Event::VerifiedSuccess,
                &[S::Submitting, S::Pending, S::Unknown][..],
                S::Succeeded,
            ),
            (
                Event::VerifiedNoRefund,
                &[S::Submitting, S::Pending, S::Unknown][..],
                S::Failed,
            ),
        ] {
            assert_eq!(
                next_status(status, event),
                if allowed.contains(&status) {
                    Ok(to)
                } else {
                    Err(RefundError::InvalidTransition)
                }
            );
        }
    }
}

#[test]
fn bounded_balances_exhaustively_conserve_every_minor_unit() {
    for captured in 1..=8 {
        for refunded in 0..=captured + 1 {
            for reserved in 0..=captured + 1 {
                let result = RefundBalance::new(money(captured), money(refunded), money(reserved));
                if refunded + reserved > captured {
                    assert_eq!(result, Err(RefundError::InvalidBalance));
                    continue;
                }
                let balance = result.unwrap();
                assert_eq!(
                    balance.available().amount_minor() + refunded + reserved,
                    captured
                );
                for amount in 1..=captured + 1 {
                    let reserve = balance.reserve(money(amount));
                    if amount > captured - refunded - reserved {
                        assert_eq!(reserve, Err(RefundError::InsufficientBalance));
                        continue;
                    }
                    let reserved = reserve.unwrap();
                    assert_eq!(reserved.release(money(amount), false).unwrap(), balance);
                    let applied = reserved.release(money(amount), true).unwrap();
                    assert_eq!(applied.refunded().amount_minor(), refunded + amount);
                    assert_eq!(applied.available(), reserved.available());
                }
            }
        }
    }
    let max = RefundBalance::new(money(MAX_MONEY_MINOR), money(0), money(0)).unwrap();
    assert_eq!(
        max.reserve(money(MAX_MONEY_MINOR))
            .unwrap()
            .release(money(MAX_MONEY_MINOR), true)
            .unwrap()
            .status(),
        RefundedStatus::Full
    );
}

#[test]
fn concurrent_reservations_and_completions_use_the_capture_cas_without_losing_either_partial() {
    let mut book = Book::new(1000);
    let first = book.reserve(11, 600).unwrap();
    let competing = book.reserve(12, 600).unwrap();
    let mut a = book.commit_reservation(first).unwrap();
    assert_eq!(
        book.commit_reservation(competing),
        Err(RefundError::StaleVersion)
    );
    assert_eq!(book.reserve(12, 600), Err(RefundError::InsufficientBalance));

    let mut b = prepare(&mut book, 12, 400);
    lose_response(&mut book, &mut a, 100);
    lose_response(&mut book, &mut b, 100);
    let command_a = final_plan(
        &book,
        &a,
        102,
        claims(&a.op, NormalizedOutcome::Succeeded, "ra", 102, 1),
        RefundClaimLookup::Unclaimed,
    );
    let command_b = final_plan(
        &book,
        &b,
        102,
        claims(&b.op, NormalizedOutcome::Succeeded, "rb", 102, 2),
        RefundClaimLookup::Unclaimed,
    );
    a.commit(&mut book, &command_a, 102, None).unwrap();
    assert_eq!(book.balance.status(), RefundedStatus::Partial);
    assert_eq!(
        b.commit(&mut book, &command_b, 102, None),
        Err(RefundError::StaleVersion)
    );
    let new_b = final_plan(
        &book,
        &b,
        103,
        claims(&b.op, NormalizedOutcome::Succeeded, "rb", 103, 3),
        RefundClaimLookup::Unclaimed,
    );
    b.commit(&mut book, &new_b, 103, None).unwrap();
    assert_eq!(book.balance.status(), RefundedStatus::Full);
    assert_eq!(book.balance.reserved(), money(0));
    assert_eq!(book.balance.refunded(), money(1000));
    assert_eq!(book.snapshot().payment_status, IntentStatus::Paid);
    assert_ne!(a.op.economic_event(), b.op.economic_event());
}

#[test]
fn unknown_never_releases_and_verified_failure_releases_only_its_own_reservation() {
    let mut book = Book::new(1000);
    let mut a = prepare(&mut book, 11, 300);
    let mut b = prepare(&mut book, 12, 700);
    let rejection = reject_unsent_refund(b.view(&book), b.lease().fence, b.lease(), 99).unwrap();
    b.commit(&mut book, &rejection, 99, None).unwrap();
    assert_eq!(book.balance.reserved(), money(300));
    let mut c = prepare(&mut book, 13, 700);
    lose_response(&mut book, &mut a, 100);
    assert_eq!(book.reserve(14, 1), Err(RefundError::InsufficientBalance));
    let due = [102, 107, 117];
    for (index, now) in due.into_iter().enumerate() {
        let cmd = finish_refund_inquiry(
            a.view(&book),
            inquiry(&book, &a, now),
            a.lease(),
            backoff(),
            now,
            RefundInquiryResult::Transport,
            RefundClaimLookup::NotApplicable,
        )
        .unwrap();
        assert_eq!(cmd.status(), S::Unknown);
        if index < 2 {
            assert_eq!(cmd.job(), RefundJobUpdate::DeferUntil(due[index + 1]));
        }
        a.commit(&mut book, &cmd, now, None).unwrap();
    }
    assert_eq!(a.reviews, [RefundReview::InquiryExhausted]);
    assert_eq!(book.balance.reserved(), money(1000));
    assert!(a.job.is_none());
    a.review_job(4);
    let fail = final_plan(
        &book,
        &a,
        120,
        claims(&a.op, NormalizedOutcome::Failed, "", 120, 1),
        RefundClaimLookup::NotApplicable,
    );
    a.commit(&mut book, &fail, 120, None).unwrap();
    assert_eq!(a.status, S::Failed);
    assert!(a.journals.is_empty());
    assert_eq!(book.balance.available(), money(300));
    let c_reject = reject_unsent_refund(c.view(&book), c.lease().fence, c.lease(), 121).unwrap();
    c.commit(&mut book, &c_reject, 121, None).unwrap();
    assert_eq!(book.balance.available(), money(1000));
}

#[test]
fn authentication_rejects_wrong_payment_ref_provider_account_mode_amount_and_freshness() {
    use RefundEvidenceError as E;
    let mut book = Book::new(100);
    let row = prepare(&mut book, 11, 50);
    let operation = &row.op;
    type Mutation = fn(&mut RefundInquiryClaims);
    for (error, change) in [
        (
            E::Identity,
            (|c: &mut RefundInquiryClaims| c.operation_id = OperationId::from_bytes([4; 16]))
                as Mutation,
        ),
        (E::Identity, |c| {
            c.refund_id = RefundId::from_bytes([40; 16])
        }),
        (E::Identity, |c| c.original_payment_ref.push_str("-other")),
        (E::Identity, |c| {
            c.tenant = TenantContext::new(TenantId::from_bytes([9; 16]), EnvironmentMode::Test)
        }),
        (E::Identity, |c| {
            c.tenant = TenantContext::new(c.tenant.tenant_id(), EnvironmentMode::Live)
        }),
        (E::Authority, |c| {
            c.evidence.namespace.provider = "bank-b".into()
        }),
        (E::Authority, |c| {
            c.evidence.namespace.account_ref = "other-account".into()
        }),
        (E::Authority, |c| {
            c.evidence.namespace.mode = EnvironmentMode::Live
        }),
        (E::Authority, |c| c.source = "webhook".into()),
        (E::Authority, |c| c.key_id = "other-key".into()),
        (E::Amount, |c| c.evidence.amount = money(49)),
        (E::Amount, |c| c.currency_code = "USD".into()),
        (E::Timestamp, |c| c.signed_at = 91),
        (E::Timestamp, |c| c.signed_at = 102),
        (E::Finality, |c| c.evidence.provider_credit_id = " ".into()),
        (E::Finality, |c| c.definitive_no_refund = true),
    ] {
        let mut payload = claims(
            operation,
            NormalizedOutcome::Succeeded,
            "refund-key",
            100,
            1,
        );
        change(&mut payload);
        assert_eq!(verify(operation, payload, 100), Err(error));
    }
    assert_eq!(
        verify_refund_inquiry(
            &Authenticator(claims(
                operation,
                NormalizedOutcome::Succeeded,
                "refund-key",
                100,
                1
            )),
            operation,
            InquiryTimePolicy {
                now: 100,
                max_age: 8,
                max_future_skew: 1
            },
            b"unsigned-hint",
        ),
        Err(E::Authentication)
    );

    for outcome in [
        NormalizedOutcome::Succeeded,
        NormalizedOutcome::Failed,
        NormalizedOutcome::Unknown,
        NormalizedOutcome::Pending,
    ] {
        for is_final in [false, true] {
            for no_refund in [false, true] {
                let key = if outcome == NormalizedOutcome::Succeeded {
                    "refund-key"
                } else {
                    ""
                };
                let mut p = claims(operation, outcome, key, 100, 1);
                p.evidence.is_final = is_final;
                p.definitive_no_refund = no_refund;
                let result = verify(operation, p, 100);
                match (is_final, outcome, no_refund) {
                    (false, _, false) => {
                        assert_eq!(result, Ok(RefundInquiryObservation::Unresolved(outcome)))
                    }
                    (true, NormalizedOutcome::Succeeded, false)
                    | (true, NormalizedOutcome::Failed, true) => {
                        assert!(matches!(result, Ok(RefundInquiryObservation::Final(_))));
                    }
                    _ => assert_eq!(result, Err(E::Finality)),
                }
            }
        }
    }
}

#[test]
fn stale_submit_and_inquiry_are_fenced_by_row_identity_generation_and_expiry() {
    let mut book = Book::new(100);
    let mut row = prepare(&mut book, 11, 50);
    let receipt = submit(&mut book, &mut row, 100);
    let old = row.lease();
    let mut replacement = old;
    replacement.fence.row_id = Uuid::from_bytes([7; 16]);
    row.job = Some(replacement);
    assert_eq!(
        finish_refund_submission(row.view(&book), receipt, replacement, 101, None),
        Err(RefundError::StaleLease)
    );
    let RefundSubmission::Commit(recovery) = begin_refund_submission(
        row.view(&book),
        replacement.fence,
        replacement,
        101,
        Uuid::from_bytes([81; 16]),
    )
    .unwrap() else {
        panic!("must not send again");
    };
    row.commit(&mut book, &recovery, 101, None).unwrap();
    let call = inquiry(&book, &row, 102);
    let now_expired = RefundLease {
        expires_at: 103,
        ..row.lease()
    };
    assert_eq!(
        finish_refund_inquiry(
            row.view(&book),
            call,
            now_expired,
            backoff(),
            103,
            RefundInquiryResult::Transport,
            RefundClaimLookup::NotApplicable
        ),
        Err(RefundError::StaleLease),
    );
    let old_call = inquiry(&book, &row, 104);
    row.job.as_mut().unwrap().fence.generation = NonZeroU64::new(2).unwrap();
    assert_eq!(
        finish_refund_inquiry(
            row.view(&book),
            old_call,
            row.lease(),
            backoff(),
            104,
            RefundInquiryResult::Transport,
            RefundClaimLookup::NotApplicable
        ),
        Err(RefundError::StaleLease)
    );
    assert_eq!(book.balance.reserved(), money(50));
}

#[test]
fn submission_final_hints_and_cross_operation_tokens_cannot_change_money() {
    let mut book = Book::new(100);
    let mut row = prepare(&mut book, 11, 50);
    let second = prepare(&mut book, 12, 50);
    let token = submit(&mut book, &mut row, 100);
    let hint = NormalizedProviderResponse {
        outcome: NormalizedOutcome::Failed,
        is_final: true,
        provider_ref: None,
        raw_code: None,
        mode: EnvironmentMode::Test,
        observed_at_rfc3339: String::new(),
        provider_timestamp_rfc3339: None,
        raw_sha256: [9; 32],
    };
    let plan =
        finish_refund_submission(row.view(&book), token, row.lease(), 101, Some(&hint)).unwrap();
    row.commit(&mut book, &plan, 101, None).unwrap();
    assert_eq!(row.status, S::Unknown);
    let other = verify(
        &second.op,
        claims(&second.op, NormalizedOutcome::Succeeded, "other", 102, 1),
        102,
    );
    assert_eq!(
        finish_refund_inquiry(
            row.view(&book),
            inquiry(&book, &row, 102),
            row.lease(),
            backoff(),
            102,
            RefundInquiryResult::Response(other),
            RefundClaimLookup::Unclaimed,
        ),
        Err(RefundError::Scope)
    );
    let old = verify(
        &row.op,
        claims(&row.op, NormalizedOutcome::Failed, "", 102, 1),
        102,
    );
    let unresolved = finish_refund_inquiry(
        row.view(&book),
        inquiry(&book, &row, 103),
        row.lease(),
        backoff(),
        103,
        RefundInquiryResult::Response(old),
        RefundClaimLookup::NotApplicable,
    )
    .unwrap();
    assert_eq!(unresolved.status(), S::Unknown);
    assert!(unresolved.evidence().is_none());
    assert_eq!(book.balance.reserved(), money(100));
}

#[test]
fn immutable_event_survives_atomic_rollback_and_replays_but_conflicts_hold_new_refunds() {
    let mut book = Book::new(100);
    let mut row = prepare(&mut book, 11, 60);
    lose_response(&mut book, &mut row, 100);
    let plan = final_plan(
        &book,
        &row,
        102,
        claims(&row.op, NormalizedOutcome::Succeeded, "r1", 102, 1),
        RefundClaimLookup::Unclaimed,
    );
    let binding = plan.claim().unwrap().event;
    for fault in [Fault::Balance, Fault::Claim, Fault::Journal, Fault::Outbox] {
        let previous = (book.clone(), row.clone());
        assert!(row.commit(&mut book, &plan, 102, Some(fault)).is_err());
        assert_eq!((&book, &row), (&previous.0, &previous.1));
    }
    let next = final_plan(
        &book,
        &row,
        103,
        claims(&row.op, NormalizedOutcome::Succeeded, "r1", 103, 2),
        RefundClaimLookup::Unclaimed,
    );
    assert_eq!(next.claim().unwrap().event, binding);
    let mut wrong = journal(&row.op);
    wrong.source_event.template_version += 1;
    assert_eq!(
        next.validate_journal(&wrong),
        Err(RefundError::InvalidJournal)
    );
    wrong = journal(&row.op);
    wrong.lines[0].amount = money(59);
    wrong.lines[1].amount = money(59);
    assert_eq!(
        next.validate_journal(&wrong),
        Err(RefundError::InvalidJournal)
    );
    row.commit(&mut book, &next, 103, None).unwrap();
    assert_eq!(row.journals.len(), 1);

    row.review_job(3);
    let replay = final_plan(
        &book,
        &row,
        104,
        claims(&row.op, NormalizedOutcome::Succeeded, "r1", 104, 3),
        RefundClaimLookup::Claimed(row.claim.as_ref().unwrap()),
    );
    assert!(replay.claim().is_none() && replay.outbox().is_none());
    row.commit(&mut book, &replay, 104, None).unwrap();

    row.review_job(4);
    let failure = final_plan(
        &book,
        &row,
        105,
        claims(&row.op, NormalizedOutcome::Failed, "", 105, 4),
        RefundClaimLookup::NotApplicable,
    );
    assert_eq!(failure.review(), Some(RefundReview::ContradictoryFailure));
    row.commit(&mut book, &failure, 105, None).unwrap();

    row.review_job(5);
    let second = final_plan(
        &book,
        &row,
        106,
        claims(
            &row.op,
            NormalizedOutcome::Succeeded,
            "second-distinct-refund",
            106,
            5,
        ),
        RefundClaimLookup::Unclaimed,
    );
    assert_eq!(second.review(), Some(RefundReview::UnexpectedSuccess));
    assert!(second.claim().is_none());
    row.commit(&mut book, &second, 106, None).unwrap();
    assert_eq!(row.journals.len(), 1);
    assert_eq!(book.balance.refunded(), money(60));
    assert_eq!(book.reserve(12, 40), Err(RefundError::CollectionHeld));
}

#[test]
fn cross_refund_duplicate_and_late_success_after_release_never_take_another_reservation() {
    let mut book = Book::new(100);
    let mut paid = prepare(&mut book, 11, 40);
    let mut failed = prepare(&mut book, 12, 60);
    lose_response(&mut book, &mut paid, 100);
    lose_response(&mut book, &mut failed, 100);
    let first = final_plan(
        &book,
        &paid,
        102,
        claims(&paid.op, NormalizedOutcome::Succeeded, "shared-id", 102, 1),
        RefundClaimLookup::Unclaimed,
    );
    paid.commit(&mut book, &first, 102, None).unwrap();
    let duplicate = final_plan(
        &book,
        &failed,
        103,
        claims(
            &failed.op,
            NormalizedOutcome::Succeeded,
            "shared-id",
            103,
            2,
        ),
        RefundClaimLookup::Claimed(paid.claim.as_ref().unwrap()),
    );
    assert_eq!(duplicate.review(), Some(RefundReview::CreditAlreadyClaimed));
    assert_eq!(duplicate.balance().reserved(), money(60));
    assert!(duplicate.claim().is_none());
    // If no winner were found, a distinct refund can settle once against its own reservation.
    let failure = final_plan(
        &book,
        &failed,
        104,
        claims(&failed.op, NormalizedOutcome::Failed, "", 104, 3),
        RefundClaimLookup::NotApplicable,
    );
    failed.commit(&mut book, &failure, 104, None).unwrap();
    let another = prepare(&mut book, 13, 60);
    failed.review_job(3);
    let late = final_plan(
        &book,
        &failed,
        106,
        claims(&failed.op, NormalizedOutcome::Succeeded, "late", 106, 4),
        RefundClaimLookup::Unclaimed,
    );
    assert_eq!(late.review(), Some(RefundReview::UnexpectedSuccess));
    failed.commit(&mut book, &late, 106, None).unwrap();
    assert_eq!(another.held, money(60));
    assert_eq!(book.balance.reserved(), money(60));
    assert_eq!(book.balance.refunded(), money(40));
}

#[test]
fn refund_reservation_pins_paid_capture_and_provider_account_and_rejects_live() {
    let book = Book::new(100);
    let other_caps = caps("bank-b");
    let req = request(&book.capture, 11, 1);
    assert_eq!(
        reserve_refund(
            book.snapshot(),
            req,
            refund_provider(&book.capture, &other_caps)
        ),
        Err(RefundError::ProviderUnsupported)
    );
    let mut authority = caps("bank-a");
    authority.supports_refunds = false;
    assert_eq!(
        reserve_refund(
            book.snapshot(),
            req,
            refund_provider(&book.capture, &authority)
        ),
        Err(RefundError::ProviderUnsupported)
    );
    let authority = caps("bank-a");
    let provider = refund_provider(&book.capture, &authority);
    assert_eq!(
        reserve_refund(
            CaptureRefunds {
                payment_status: IntentStatus::Failed,
                ..book.snapshot()
            },
            req,
            provider
        ),
        Err(RefundError::InvalidCapture)
    );
    let foreign = TenantContext::new(req.tenant.tenant_id(), EnvironmentMode::Live);
    assert_eq!(
        reserve_refund(
            book.snapshot(),
            RefundRequest {
                tenant: foreign,
                ..req
            },
            provider
        ),
        Err(RefundError::Scope)
    );
    // Payment minimums do not apply to partial refunds of an already committed capture.
    assert_eq!(
        reserve_refund(book.snapshot(), req, provider)
            .unwrap()
            .operation()
            .submission()
            .amount,
        money(1)
    );
}

#[test]
fn authenticated_pending_does_not_clear_unknown_or_release_money() {
    let mut book = Book::new(100);
    let mut row = prepare(&mut book, 11, 100);
    let receipt = submit(&mut book, &mut row, 100);
    let pending = NormalizedProviderResponse {
        outcome: NormalizedOutcome::Pending,
        is_final: false,
        provider_ref: None,
        raw_code: None,
        mode: EnvironmentMode::Test,
        observed_at_rfc3339: String::new(),
        provider_timestamp_rfc3339: None,
        raw_sha256: [1; 32],
    };
    let cmd = finish_refund_submission(row.view(&book), receipt, row.lease(), 101, Some(&pending))
        .unwrap();
    row.commit(&mut book, &cmd, 101, None).unwrap();
    assert_eq!(row.status, S::Pending);
    let observed = final_plan(
        &book,
        &row,
        102,
        claims(&row.op, NormalizedOutcome::Pending, "", 102, 1),
        RefundClaimLookup::NotApplicable,
    );
    row.commit(&mut book, &observed, 102, None).unwrap();
    assert_eq!(row.status, S::Pending);
    let timeout = finish_refund_inquiry(
        row.view(&book),
        inquiry(&book, &row, 107),
        row.lease(),
        backoff(),
        107,
        RefundInquiryResult::Transport,
        RefundClaimLookup::NotApplicable,
    )
    .unwrap();
    row.commit(&mut book, &timeout, 107, None).unwrap();
    assert_eq!(row.status, S::Unknown);
    let observed_again = final_plan(
        &book,
        &row,
        117,
        claims(&row.op, NormalizedOutcome::Pending, "", 117, 2),
        RefundClaimLookup::NotApplicable,
    );
    row.commit(&mut book, &observed_again, 117, None).unwrap();
    assert_eq!(row.status, S::Unknown);
    assert_eq!(row.reviews, [RefundReview::InquiryExhausted]);
    assert_eq!(book.balance.reserved(), money(100));
    assert_eq!(book.balance.refunded(), money(0));
}

#[test]
fn competing_send_permits_only_authorize_the_committed_marker() {
    let mut book = Book::new(100);
    let mut row = prepare(&mut book, 11, 60);
    let lease = row.lease();
    let plan = |marker| begin_refund_submission(row.view(&book), lease.fence, lease, 100, marker);
    assert_eq!(
        plan(Uuid::from_bytes([0; 16])),
        Err(RefundError::InvalidRequest)
    );
    let RefundSubmission::Send {
        before_send: winner,
        permit: winner_permit,
    } = plan(Uuid::from_bytes([82; 16])).unwrap()
    else {
        panic!("winner");
    };
    let RefundSubmission::Send {
        before_send: loser,
        permit: loser_permit,
    } = plan(Uuid::from_bytes([83; 16])).unwrap()
    else {
        panic!("loser");
    };
    row.commit(&mut book, &winner, 100, None).unwrap();
    assert_eq!(
        row.commit(&mut book, &loser, 100, None),
        Err(RefundError::StaleVersion)
    );
    assert_eq!(
        loser_permit.authorize(row.view(&book), row.lease(), 100),
        Err(RefundError::StaleLease)
    );
    let (_, receipt) = winner_permit
        .authorize(row.view(&book), row.lease(), 100)
        .unwrap();
    let outcome =
        finish_refund_submission(row.view(&book), receipt, row.lease(), 101, None).unwrap();
    row.job.as_mut().unwrap().send_marker = RefundSendMarker::LegacyStarted;
    assert_eq!(
        row.commit(&mut book, &outcome, 101, None),
        Err(RefundError::StaleLease)
    );

    let lease = row.lease();
    let RefundSubmission::Commit(recover) = begin_refund_submission(
        row.view(&book),
        lease.fence,
        lease,
        101,
        Uuid::from_bytes([84; 16]),
    )
    .unwrap() else {
        panic!("legacy send marker can only recover by inquiry");
    };
    row.commit(&mut book, &recover, 101, None).unwrap();
    assert_eq!(row.status, S::Unknown);
    assert_eq!(book.balance.reserved(), money(60));
}

#[test]
fn wrongly_scoped_claim_is_a_lookup_error_but_real_conflict_freezes_that_refund() {
    let mut book = Book::new(100);
    let mut winner = prepare(&mut book, 11, 40);
    let mut other = prepare(&mut book, 12, 60);
    lose_response(&mut book, &mut winner, 100);
    lose_response(&mut book, &mut other, 100);
    let won = final_plan(
        &book,
        &winner,
        102,
        claims(
            &winner.op,
            NormalizedOutcome::Succeeded,
            "shared-key",
            102,
            1,
        ),
        RefundClaimLookup::Unclaimed,
    );
    winner.commit(&mut book, &won, 102, None).unwrap();
    let actual = winner.claim.as_ref().unwrap();
    let mut wrong = actual.clone();
    wrong.namespace.account_ref.push_str("-other");
    let observed = verify(
        &other.op,
        claims(
            &other.op,
            NormalizedOutcome::Succeeded,
            "shared-key",
            103,
            2,
        ),
        103,
    );
    assert_eq!(
        finish_refund_inquiry(
            other.view(&book),
            inquiry(&book, &other, 103),
            other.lease(),
            backoff(),
            103,
            RefundInquiryResult::Response(observed),
            RefundClaimLookup::Claimed(&wrong)
        ),
        Err(RefundError::ClaimLookupMismatch)
    );
    assert!(!book.held);
    let conflict = final_plan(
        &book,
        &other,
        103,
        claims(
            &other.op,
            NormalizedOutcome::Succeeded,
            "shared-key",
            103,
            3,
        ),
        RefundClaimLookup::Claimed(actual),
    );
    other.commit(&mut book, &conflict, 103, None).unwrap();
    assert!(book.held && other.finality_held);
    assert_eq!(other.status, S::Unknown);
    for (now, outcome, provider_ref, lookup) in [
        (
            104,
            NormalizedOutcome::Failed,
            "",
            RefundClaimLookup::NotApplicable,
        ),
        (
            105,
            NormalizedOutcome::Succeeded,
            "another-key",
            RefundClaimLookup::Unclaimed,
        ),
    ] {
        other.review_job(u8::try_from(now).unwrap());
        let contradictory = final_plan(
            &book,
            &other,
            now,
            claims(&other.op, outcome, provider_ref, now, 4),
            lookup,
        );
        assert_eq!(contradictory.review(), Some(RefundReview::FinalityHeld));
        assert!(
            contradictory.evidence().is_some()
                && contradictory.claim().is_none()
                && contradictory.outbox().is_none()
        );
        other.commit(&mut book, &contradictory, now, None).unwrap();
        assert_eq!(book.balance.refunded(), money(40));
        assert_eq!(book.balance.reserved(), money(60));
    }
}

#[test]
fn tx_rejects_stale_inquiry_progress_and_review_holds_even_if_revisions_match() {
    let mut book = Book::new(100);
    let mut row = prepare(&mut book, 11, 60);
    lose_response(&mut book, &mut row, 100);
    let payload = claims(&row.op, NormalizedOutcome::Succeeded, "refund-id-1", 103, 1);
    let plan = final_plan(&book, &row, 103, payload, RefundClaimLookup::Unclaimed);
    let baseline = row.view(&book);
    for altered in [
        RefundView {
            inquiry: InquiryProgress {
                completed: 1,
                last_completed_at: Some(102),
            },
            ..baseline
        },
        RefundView {
            finality_held: true,
            ..baseline
        },
        RefundView {
            capture: CaptureRefunds {
                held: true,
                ..baseline.capture
            },
            ..baseline
        },
        RefundView {
            reservation: money(0),
            ..baseline
        },
    ] {
        assert!(plan.validate_against(altered, row.lease(), 103).is_err());
    }
    assert!(plan.validate_against(baseline, row.lease(), 103).is_ok());
}

#[test]
fn capture_key_binding_and_legacy_event_replay_remain_exact() {
    let mut book = Book::new(100);
    let source = &book.capture;
    let wrong_key = CreditBinding {
        key: CreditKey {
            namespace: &source.claim.namespace,
            provider_credit_id: "different-credit",
        },
        event: source.event,
    };
    assert_eq!(
        RefundCapture::from_committed(&source.claim, wrong_key, "actual-ref".into()),
        Err(RefundError::InvalidCapture)
    );

    let mut row = prepare(&mut book, 11, 50);
    let prior_event = EconomicEventId::from_bytes([85; 16]);
    let request = request(&book.capture, 11, 50);
    row.op = RefundOperation::from_stored(
        book.capture.clone(),
        request,
        "signed-bank-inquiry".into(),
        "refund-key".into(),
        prior_event,
    )
    .unwrap();
    assert_eq!(row.op.economic_event().event_id, prior_event);
    assert_eq!(
        row.op.submission().idempotency_key,
        format!("refund-op:{}", request.operation_id)
    );
    lose_response(&mut book, &mut row, 100);
    let first = final_plan(
        &book,
        &row,
        102,
        claims(&row.op, NormalizedOutcome::Succeeded, "bound-event", 102, 1),
        RefundClaimLookup::Unclaimed,
    );
    row.commit(&mut book, &first, 102, None).unwrap();
    row.review_job(4);
    let replay = final_plan(
        &book,
        &row,
        103,
        claims(&row.op, NormalizedOutcome::Succeeded, "bound-event", 103, 2),
        RefundClaimLookup::Claimed(row.claim.as_ref().unwrap()),
    );
    assert!(replay.claim().is_none() && replay.review().is_none() && replay.outbox().is_none());
    row.commit(&mut book, &replay, 103, None).unwrap();
    assert_eq!(row.journals.len(), 1);
    assert_eq!(row.journals[0].source_event.event_id, prior_event);
}

#[test]
fn refund_journal_rejects_nil_journal_or_account_identity() {
    let mut book = Book::new(100);
    let mut row = prepare(&mut book, 11, 50);
    lose_response(&mut book, &mut row, 100);
    let plan = final_plan(
        &book,
        &row,
        102,
        claims(&row.op, NormalizedOutcome::Succeeded, "journal", 102, 1),
        RefundClaimLookup::Unclaimed,
    );
    let valid = journal(&row.op);
    assert!(plan.validate_journal(&valid).is_ok());
    assert_eq!(
        plan.validate_journal(&JournalEntryInput {
            journal_id: JournalId::from_bytes([0; 16]),
            ..valid.clone()
        }),
        Err(RefundError::InvalidJournal)
    );
    for index in [0, 1] {
        let mut forged = valid.clone();
        forged.lines[index].account_id = AccountId::from_bytes([0; 16]);
        assert_eq!(
            plan.validate_journal(&forged),
            Err(RefundError::InvalidJournal)
        );
    }
}

#[test]
fn interleaved_partial_refunds_conserve_balance_for_every_small_split_and_terminal_pair() {
    for a in 1..=4 {
        for b in 1..=4 {
            for success_a in [false, true] {
                for success_b in [false, true] {
                    for reverse in [false, true] {
                        let mut book = Book::new(6);
                        let mut first = prepare(&mut book, 11, a);
                        if a + b > 6 {
                            assert_eq!(book.reserve(12, b), Err(RefundError::InsufficientBalance));
                            continue;
                        }
                        let mut second = prepare(&mut book, 12, b);
                        lose_response(&mut book, &mut first, 100);
                        lose_response(&mut book, &mut second, 100);
                        let outcome = |paid| {
                            if paid {
                                NormalizedOutcome::Succeeded
                            } else {
                                NormalizedOutcome::Failed
                            }
                        };
                        let plan = |book: &Book, row: &Row, paid, now| {
                            let provider_id = if paid {
                                row.op.submit.idempotency_key.as_str()
                            } else {
                                ""
                            };
                            let lookup = if paid {
                                RefundClaimLookup::Unclaimed
                            } else {
                                RefundClaimLookup::NotApplicable
                            };
                            final_plan(
                                book,
                                row,
                                now,
                                claims(&row.op, outcome(paid), provider_id, now, 1),
                                lookup,
                            )
                        };
                        let (winner, loser, winner_paid, loser_paid) = if reverse {
                            (&mut second, &mut first, success_b, success_a)
                        } else {
                            (&mut first, &mut second, success_a, success_b)
                        };
                        let ready = plan(&book, winner, winner_paid, 102);
                        let stale = plan(&book, loser, loser_paid, 102);
                        winner.commit(&mut book, &ready, 102, None).unwrap();
                        let committed = book.clone();
                        assert_eq!(
                            loser.commit(&mut book, &stale, 102, None),
                            Err(RefundError::StaleVersion)
                        );
                        assert_eq!(book, committed);
                        let recomputed = plan(&book, loser, loser_paid, 103);
                        loser.commit(&mut book, &recomputed, 103, None).unwrap();

                        let refund_total = i64::from(success_a) * a + i64::from(success_b) * b;
                        assert_eq!(book.balance.available(), money(6 - refund_total));
                        assert_eq!(book.balance.refunded(), money(refund_total));
                        assert_eq!(book.balance.reserved(), money(0));
                        assert_eq!(first.journals.len(), usize::from(success_a));
                        assert_eq!(second.journals.len(), usize::from(success_b));
                        assert_ne!(first.op.economic_event(), second.op.economic_event());
                    }
                }
            }
        }
    }
}
