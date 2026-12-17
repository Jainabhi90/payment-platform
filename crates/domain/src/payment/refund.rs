//! V1 sandbox refunds. Plans carry transaction effects and no database or provider I/O.

mod evidence;
pub use evidence::*;

use std::num::NonZeroU64;

use crate::{
    EconomicEventId, EconomicEventIdentity, EconomicEventKind, EvidenceNamespace,
    InitiateRefundCmd, InquireRefundQuery, IntentStatus, JournalEntryInput, Money,
    NormalizedOutcome, NormalizedProviderResponse, OperationId, ProviderCapabilities, RefundId,
    RefundStatus as S, TenantContext, Uuid,
};

use super::{
    orchestration::{CreditBinding, InquiryProgress, VersionStep, journal_matches, version_step},
    recovery::{CreditClaim, InquiryBackoff, InquirySchedule},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefundError {
    InvalidCapture,
    Scope,
    InvalidRequest,
    ProviderUnsupported,
    InvalidBalance,
    InsufficientBalance,
    CollectionHeld,
    InvalidTransition,
    StaleVersion,
    StaleLease,
    MissingClaimLookup,
    ClaimLookupMismatch,
    InvalidJournal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefundedStatus {
    None,
    Partial,
    Full,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefundBalance {
    captured: Money,
    refunded: Money,
    reserved: Money,
    available: Money,
}

impl RefundBalance {
    /// Rebuild from the locked capture counters. Overcommitted or mixed-currency data fails closed.
    pub fn new(captured: Money, refunded: Money, reserved: Money) -> Result<Self, RefundError> {
        let available = captured
            .checked_sub(refunded)
            .and_then(|net| net.checked_sub(reserved))
            .map_err(|_| RefundError::InvalidBalance)?;
        if captured.is_zero() {
            return Err(RefundError::InvalidBalance);
        }
        Ok(Self {
            captured,
            refunded,
            reserved,
            available,
        })
    }

    pub const fn refunded(self) -> Money {
        self.refunded
    }
    pub const fn reserved(self) -> Money {
        self.reserved
    }
    pub const fn available(self) -> Money {
        self.available
    }
    pub fn status(self) -> RefundedStatus {
        if self.refunded.is_zero() {
            RefundedStatus::None
        } else if self.refunded == self.captured {
            RefundedStatus::Full
        } else {
            RefundedStatus::Partial
        }
    }

    fn reserve(self, amount: Money) -> Result<Self, RefundError> {
        if amount.is_zero() || amount.currency() != self.captured.currency() {
            return Err(RefundError::InvalidRequest);
        }
        if amount.amount_minor() > self.available.amount_minor() {
            return Err(RefundError::InsufficientBalance);
        }
        let reserved = self
            .reserved
            .checked_add(amount)
            .map_err(|_| RefundError::InvalidBalance)?;
        Self::new(self.captured, self.refunded, reserved)
    }

    fn release(self, amount: Money, succeeded: bool) -> Result<Self, RefundError> {
        let reserved = self
            .reserved
            .checked_sub(amount)
            .map_err(|_| RefundError::InvalidBalance)?;
        let refunded = if succeeded {
            self.refunded
                .checked_add(amount)
                .map_err(|_| RefundError::InvalidBalance)?
        } else {
            self.refunded
        };
        Self::new(self.captured, refunded, reserved)
    }
}

/// Rehydrate only the unique committed capture for the paid intent. Excess credits cannot fund refunds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefundCapture {
    claim: CreditClaim,
    event: EconomicEventIdentity,
    provider_payment_ref: String,
}

impl RefundCapture {
    pub fn from_committed(
        claim: &CreditClaim,
        binding: CreditBinding<'_>,
        provider_payment_ref: String,
    ) -> Result<Self, RefundError> {
        let tenant = claim.payment.tenant;
        let event = binding.event;
        if !tenant.is_test()
            || claim.namespace.mode != tenant.mode()
            || claim.amount.is_zero()
            || !canonical(&claim.namespace.provider)
            || !canonical(&claim.namespace.account_ref)
            || !canonical(&claim.provider_credit_id)
            || !canonical(&provider_payment_ref)
            || binding.key.namespace != &claim.namespace
            || binding.key.provider_credit_id != claim.provider_credit_id
            || event.kind != EconomicEventKind::PaymentCaptured
            || event.tenant_id != tenant.tenant_id()
            || event.mode != tenant.mode()
            || event.event_id.as_uuid().is_nil()
            || !valid_template(event.template_version)
        {
            return Err(RefundError::InvalidCapture);
        }
        Ok(Self {
            claim: claim.clone(),
            event,
            provider_payment_ref,
        })
    }

    pub fn claim(&self) -> &CreditClaim {
        &self.claim
    }
    pub const fn event(&self) -> EconomicEventIdentity {
        self.event
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CaptureRefunds<'a> {
    pub capture: &'a RefundCapture,
    pub payment_status: IntentStatus,
    pub balance: RefundBalance,
    pub version: u64,
    /// Persist separately from payment status. Review can hold further refund sends/reservations.
    pub held: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct RefundProvider<'a> {
    pub tenant: TenantContext,
    pub namespace: &'a EvidenceNamespace,
    pub capabilities: &'a ProviderCapabilities,
    pub inquiry_source: &'a str,
    pub inquiry_key_id: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefundRequest {
    pub tenant: TenantContext,
    pub capture_event_id: EconomicEventId,
    pub refund_id: RefundId,
    pub operation_id: OperationId,
    pub amount: Money,
    /// Finance chooses a template when reserving; it stays fixed across retries/restarts.
    pub template_version: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefundOperation {
    capture: RefundCapture,
    submit: InitiateRefundCmd,
    inquiry_source: String,
    inquiry_key_id: String,
    event: EconomicEventIdentity,
}

impl RefundOperation {
    /// Freeze the identity at reservation for a new refund.
    pub fn from_reserved(
        capture: RefundCapture,
        request: RefundRequest,
        source: String,
        key: String,
    ) -> Result<Self, RefundError> {
        let event_id = EconomicEventId::new(request.refund_id.as_uuid());
        Self::from_stored(capture, request, source, key, event_id)
    }

    /// Reload the original immutable event ID, including older rows with an assigned UUID.
    /// Load the original template version too. Never generate a replacement from current config.
    pub fn from_stored(
        capture: RefundCapture,
        request: RefundRequest,
        source: String,
        key: String,
        event_id: EconomicEventId,
    ) -> Result<Self, RefundError> {
        let tenant = capture.claim.payment.tenant;
        if tenant != request.tenant || capture.event.event_id != request.capture_event_id {
            return Err(RefundError::Scope);
        }
        if request.refund_id.as_uuid().is_nil()
            || event_id.as_uuid().is_nil()
            || request.operation_id.as_uuid().is_nil()
            || event_id.as_uuid() == request.operation_id.as_uuid()
            || event_id == capture.event.event_id
            || request.operation_id == capture.claim.payment.operation_id
            || !valid_template(request.template_version)
            || !canonical(&source)
            || !canonical(&key)
            || request.amount.is_zero()
            || request.amount.currency() != capture.claim.amount.currency()
            || request.amount.amount_minor() > capture.claim.amount.amount_minor()
        {
            return Err(RefundError::InvalidRequest);
        }
        let submit = InitiateRefundCmd {
            tenant,
            refund_id: request.refund_id,
            operation_id: request.operation_id,
            idempotency_key: format!("refund-op:{}", request.operation_id),
            amount: request.amount,
            provider_payment_ref: capture.provider_payment_ref.clone(),
        };
        let event = EconomicEventIdentity {
            event_id,
            tenant_id: tenant.tenant_id(),
            mode: tenant.mode(),
            kind: EconomicEventKind::RefundSucceeded,
            template_version: request.template_version,
        };
        Ok(Self {
            capture,
            submit,
            inquiry_source: source,
            inquiry_key_id: key,
            event,
        })
    }

    pub fn capture(&self) -> &RefundCapture {
        &self.capture
    }
    pub fn submission(&self) -> &InitiateRefundCmd {
        &self.submit
    }
    pub fn inquiry_source(&self) -> &str {
        &self.inquiry_source
    }
    pub fn inquiry_key_id(&self) -> &str {
        &self.inquiry_key_id
    }
    pub const fn economic_event(&self) -> EconomicEventIdentity {
        self.event
    }

    pub fn job(&self, kind: RefundJobKind) -> RefundJob {
        RefundJob {
            tenant: self.submit.tenant,
            refund_id: self.submit.refund_id,
            operation_id: self.submit.operation_id,
            kind,
        }
    }

    fn notice(&self, version: u64, status: S) -> RefundNotice {
        RefundNotice {
            tenant: self.submit.tenant,
            refund_id: self.submit.refund_id,
            version,
            status,
        }
    }
}

/// Persist request idempotency, both counters, the refund, the frozen operation and Submit job
/// atomically. Lock/CAS the capture row, and return the existing reservation on matching replay.
#[derive(Debug, PartialEq, Eq)]
pub struct RefundReservation {
    operation: RefundOperation,
    capture_version: VersionStep,
    balance: RefundBalance,
}

impl RefundReservation {
    pub fn operation(&self) -> &RefundOperation {
        &self.operation
    }
    pub const fn capture_version(&self) -> VersionStep {
        self.capture_version
    }
    pub const fn balance(&self) -> RefundBalance {
        self.balance
    }
    pub const fn status(&self) -> S {
        S::Requested
    }
    pub fn job(&self) -> RefundJob {
        self.operation.job(RefundJobKind::Submit)
    }
    pub const fn refund_version(&self) -> u64 {
        1
    }
    pub fn outbox(&self) -> RefundNotice {
        self.operation.notice(self.refund_version(), S::Requested)
    }

    pub fn validate_against(&self, current: CaptureRefunds<'_>) -> Result<(), RefundError> {
        check_capture(current, self.operation.capture())?;
        if current.held {
            return Err(RefundError::CollectionHeld);
        }
        if current.version != self.capture_version.expected
            || current.balance.reserve(self.operation.submit.amount)? != self.balance
        {
            return Err(RefundError::StaleVersion);
        }
        Ok(())
    }
}

pub fn reserve_refund(
    current: CaptureRefunds<'_>,
    request: RefundRequest,
    provider: RefundProvider<'_>,
) -> Result<RefundReservation, RefundError> {
    check_capture(current, current.capture)?;
    if current.held {
        return Err(RefundError::CollectionHeld);
    }
    let source = &current.capture.claim;
    if provider.tenant != source.payment.tenant
        || provider.namespace != &source.namespace
        || provider.capabilities.provider_key != source.namespace.provider
        || !provider.capabilities.supports_refunds
        || !provider.capabilities.supports_authenticated_inquiry
        || !provider
            .capabilities
            .supported_currencies
            .contains(&request.amount.currency())
    {
        return Err(RefundError::ProviderUnsupported);
    }
    let operation = RefundOperation::from_reserved(
        current.capture.clone(),
        request,
        provider.inquiry_source.into(),
        provider.inquiry_key_id.into(),
    )?;
    Ok(RefundReservation {
        operation,
        capture_version: next_version(current.version)?,
        balance: current.balance.reserve(request.amount)?,
    })
}

fn check_capture(current: CaptureRefunds<'_>, expected: &RefundCapture) -> Result<(), RefundError> {
    if current.payment_status != IntentStatus::Paid
        || current.capture != expected
        || current.balance.captured != expected.claim.amount
    {
        return Err(RefundError::InvalidCapture);
    }
    Ok(())
}

fn next_version(current: u64) -> Result<VersionStep, RefundError> {
    version_step(current).map_err(|_| RefundError::StaleVersion)
}

fn canonical(value: &str) -> bool {
    !value.is_empty() && value == value.trim()
}
fn valid_template(version: u32) -> bool {
    version != 0 && i32::try_from(version).is_ok()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Submit,
    RejectUnsent,
    Pending,
    Uncertain,
    VerifiedSuccess,
    VerifiedNoRefund,
}

fn next_status(current: S, event: Event) -> Result<S, RefundError> {
    match (current, event) {
        (S::Requested, Event::Submit) => Ok(S::Submitting),
        (S::Requested, Event::RejectUnsent) => Ok(S::Rejected),
        (S::Submitting, Event::Pending) => Ok(S::Pending),
        (S::Submitting | S::Pending, Event::Uncertain) => Ok(S::Unknown),
        (S::Submitting | S::Pending | S::Unknown, Event::VerifiedSuccess) => Ok(S::Succeeded),
        (S::Submitting | S::Pending | S::Unknown, Event::VerifiedNoRefund) => Ok(S::Failed),
        _ => Err(RefundError::InvalidTransition),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RefundJobKind {
    Submit,
    Inquiry,
    ReviewInquiry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RefundJob {
    pub tenant: TenantContext,
    pub refund_id: RefundId,
    pub operation_id: OperationId,
    pub kind: RefundJobKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefundFence {
    pub job: RefundJob,
    pub row_id: Uuid,
    pub generation: NonZeroU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefundLease {
    pub fence: RefundFence,
    pub expires_at: u64,
    /// Durable first-send marker. Keep it when a lease is replaced.
    pub send_marker: RefundSendMarker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefundSendMarker {
    Unsent,
    /// Existing bool-only rows are recoverable by inquiry, never authorized to send again.
    LegacyStarted,
    Recorded(Uuid),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefundJobUpdate {
    RecordSend(Uuid),
    Finish,
    EnqueueInquiry(RefundJob),
    DeferUntil(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefundNotice {
    pub tenant: TenantContext,
    pub refund_id: RefundId,
    pub version: u64,
    pub status: S,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefundReview {
    InquiryExhausted,
    CreditAlreadyClaimed,
    UnexpectedSuccess,
    ContradictoryFailure,
    FinalityHeld,
}

#[derive(Debug, Clone, Copy)]
pub struct RefundView<'a> {
    pub operation: &'a RefundOperation,
    pub capture: CaptureRefunds<'a>,
    pub status: S,
    pub version: u64,
    /// Amount held by this particular refund. A different refund's reservation cannot fund it.
    pub reservation: Money,
    /// Persist a finality conflict on the refund itself as well as the capture-wide send hold.
    pub finality_held: bool,
    pub inquiry: InquiryProgress,
}

impl RefundView<'_> {
    fn validate(self) -> Result<(), RefundError> {
        check_capture(self.capture, &self.operation.capture)?;
        let active = self.status == S::Requested || unresolved(self.status);
        let valid = if active {
            self.reservation == self.operation.submit.amount
                && self.reservation.amount_minor() <= self.capture.balance.reserved.amount_minor()
        } else {
            self.reservation.is_zero()
                && self.reservation.currency() == self.operation.submit.amount.currency()
        };
        if !valid {
            return Err(RefundError::InvalidBalance);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefundClaim {
    pub namespace: EvidenceNamespace,
    pub provider_refund_id: String,
    pub refund_id: RefundId,
    pub operation_id: OperationId,
    pub provider_payment_ref: String,
    pub amount: Money,
    pub event: EconomicEventIdentity,
}

#[derive(Debug, Clone, Copy)]
pub enum RefundClaimLookup<'a> {
    NotApplicable,
    /// Locked index lookup by (mode, provider, provider account, provider refund ID), across tenants.
    Unclaimed,
    Claimed(&'a RefundClaim),
}

#[derive(Debug, PartialEq, Eq)]
pub struct RefundCommit {
    operation: RefundOperation,
    fence: RefundFence,
    refund_version: VersionStep,
    capture_version: VersionStep,
    before_balance: RefundBalance,
    before_reservation: Money,
    before_status: S,
    before_capture_hold: bool,
    before_finality_hold: bool,
    before_inquiry: InquiryProgress,
    required_send_marker: Option<Uuid>,
    balance: RefundBalance,
    after_reservation: Money,
    status: S,
    job: RefundJobUpdate,
    inquiry: Option<InquiryProgress>,
    evidence: Option<Box<VerifiedRefundInquiry>>,
    claim: Option<RefundClaim>,
    review: Option<RefundReview>,
}

impl RefundCommit {
    pub fn operation(&self) -> &RefundOperation {
        &self.operation
    }
    pub const fn fence(&self) -> RefundFence {
        self.fence
    }
    pub const fn refund_version(&self) -> VersionStep {
        self.refund_version
    }
    pub const fn capture_version(&self) -> VersionStep {
        self.capture_version
    }
    pub const fn balance(&self) -> RefundBalance {
        self.balance
    }
    pub const fn reservation(&self) -> Money {
        self.after_reservation
    }
    pub const fn status(&self) -> S {
        self.status
    }
    pub const fn job(&self) -> RefundJobUpdate {
        self.job
    }
    pub const fn inquiry(&self) -> Option<InquiryProgress> {
        self.inquiry
    }
    pub fn evidence(&self) -> Option<&VerifiedRefundInquiry> {
        self.evidence.as_deref()
    }
    pub fn claim(&self) -> Option<&RefundClaim> {
        self.claim.as_ref()
    }
    pub const fn review(&self) -> Option<RefundReview> {
        self.review
    }
    pub fn hold_refunds(&self) -> bool {
        self.review
            .is_some_and(|reason| reason != RefundReview::InquiryExhausted)
    }
    pub fn outbox(&self) -> Option<RefundNotice> {
        (self.status != self.before_status)
            .then(|| self.operation.notice(self.refund_version.next, self.status))
    }

    /// Call inside the same transaction that writes both revisions, reservation, claim, journal,
    /// audit, refund.updated outbox and job effects. A failed fence/CAS/claim rolls back all effects.
    pub fn validate_against(
        &self,
        current: RefundView<'_>,
        lease: RefundLease,
        now: u64,
    ) -> Result<(), RefundError> {
        check_lease(current, self.fence, lease, now)?;
        if self.operation != *current.operation
            || current.version != self.refund_version.expected
            || current.capture.version != self.capture_version.expected
            || current.capture.balance != self.before_balance
            || current.reservation != self.before_reservation
            || current.status != self.before_status
            || current.capture.held != self.before_capture_hold
            || current.finality_held != self.before_finality_hold
            || current.inquiry != self.before_inquiry
        {
            return Err(RefundError::StaleVersion);
        }
        if self
            .required_send_marker
            .is_some_and(|marker| lease.send_marker != RefundSendMarker::Recorded(marker))
        {
            return Err(RefundError::StaleLease);
        }
        if (matches!(self.job, RefundJobUpdate::RecordSend(_))
            && (lease.send_marker != RefundSendMarker::Unsent
                || current.capture.held
                || current.finality_held))
            || (self.status == S::Rejected
                && self.before_status != S::Rejected
                && lease.send_marker != RefundSendMarker::Unsent)
        {
            return Err(RefundError::InvalidTransition);
        }
        if self
            .evidence
            .as_ref()
            .is_some_and(|evidence| !evidence.fresh_at(now))
        {
            return Err(RefundError::StaleVersion);
        }
        Ok(())
    }

    /// Finance builds the journal using the immutable event and approved account template.
    pub fn validate_journal(&self, journal: &JournalEntryInput) -> Result<(), RefundError> {
        let claim = self.claim.as_ref().ok_or(RefundError::InvalidJournal)?;
        if journal.source_event != claim.event || !journal_matches(claim.amount, journal) {
            return Err(RefundError::InvalidJournal);
        }
        Ok(())
    }

    fn command(
        view: RefundView<'_>,
        fence: RefundFence,
        job: RefundJobUpdate,
    ) -> Result<Self, RefundError> {
        Ok(Self {
            operation: view.operation.clone(),
            fence,
            refund_version: next_version(view.version)?,
            capture_version: next_version(view.capture.version)?,
            before_balance: view.capture.balance,
            before_reservation: view.reservation,
            before_status: view.status,
            before_capture_hold: view.capture.held,
            before_finality_hold: view.finality_held,
            before_inquiry: view.inquiry,
            required_send_marker: None,
            balance: view.capture.balance,
            after_reservation: view.reservation,
            status: view.status,
            job,
            inquiry: None,
            evidence: None,
            claim: None,
            review: None,
        })
    }

    fn transition(mut self, event: Event) -> Result<Self, RefundError> {
        self.status = next_status(self.status, event)?;
        if matches!(self.status, S::Succeeded | S::Failed | S::Rejected) {
            self.balance = self
                .balance
                .release(self.after_reservation, self.status == S::Succeeded)?;
            self.after_reservation = Money::new(0, self.after_reservation.currency())
                .map_err(|_| RefundError::InvalidBalance)?;
        }
        Ok(self)
    }
}

fn unresolved(status: S) -> bool {
    matches!(status, S::Submitting | S::Pending | S::Unknown)
}

fn check_lease(
    view: RefundView<'_>,
    fence: RefundFence,
    lease: RefundLease,
    now: u64,
) -> Result<(), RefundError> {
    view.validate()?;
    if view.operation.job(fence.job.kind) != fence.job {
        return Err(RefundError::Scope);
    }
    if lease.fence != fence
        || fence.row_id.is_nil()
        || i64::try_from(fence.generation.get()).map_or(true, |token| token == i64::MAX)
        || now >= lease.expires_at
    {
        return Err(RefundError::StaleLease);
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Ticket {
    operation: RefundOperation,
    fence: RefundFence,
    refund_version: u64,
    issued_at: u64,
}

impl Ticket {
    fn confirm(
        &self,
        view: RefundView<'_>,
        lease: RefundLease,
        now: u64,
    ) -> Result<(), RefundError> {
        check_lease(view, self.fence, lease, now)?;
        if self.operation != *view.operation
            || self.refund_version != view.version
            || now < self.issued_at
        {
            return Err(RefundError::StaleVersion);
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct RefundSend(Ticket, Uuid);

#[derive(Debug, PartialEq, Eq)]
pub struct RefundSendReceipt(Ticket, Uuid);

impl RefundSend {
    /// Consume immediately before I/O, after the transaction has committed RecordSend.
    pub fn authorize(
        self,
        view: RefundView<'_>,
        lease: RefundLease,
        now: u64,
    ) -> Result<(InitiateRefundCmd, RefundSendReceipt), RefundError> {
        self.0.confirm(view, lease, now)?;
        if lease.send_marker != RefundSendMarker::Recorded(self.1) {
            return Err(RefundError::StaleLease);
        }
        if view.status != S::Submitting || view.capture.held || view.finality_held {
            return Err(RefundError::InvalidTransition);
        }
        Ok((
            self.0.operation.submit.clone(),
            RefundSendReceipt(self.0, self.1),
        ))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RefundSubmission {
    Send {
        before_send: Box<RefundCommit>,
        permit: Box<RefundSend>,
    },
    Commit(Box<RefundCommit>),
}

/// Supply a fresh non-nil marker for each send plan. Store only the winning plan's marker.
pub fn begin_refund_submission(
    view: RefundView<'_>,
    fence: RefundFence,
    lease: RefundLease,
    now: u64,
    marker: Uuid,
) -> Result<RefundSubmission, RefundError> {
    check_lease(view, fence, lease, now)?;
    if fence.job.kind != RefundJobKind::Submit {
        return Err(RefundError::InvalidTransition);
    }
    match view.status {
        S::Submitting => {
            // A crashed worker might already have submitted. Only inquire.
            return Ok(RefundSubmission::Commit(Box::new(refund_unknown(
                view, fence,
            )?)));
        }
        S::Pending | S::Unknown => {
            return Ok(RefundSubmission::Commit(Box::new(RefundCommit::command(
                view,
                fence,
                inquiry_job(view),
            )?)));
        }
        S::Succeeded | S::Failed | S::Rejected => {
            return Ok(RefundSubmission::Commit(Box::new(RefundCommit::command(
                view,
                fence,
                RefundJobUpdate::Finish,
            )?)));
        }
        S::Requested if lease.send_marker != RefundSendMarker::Unsent => {
            return Err(RefundError::InvalidTransition);
        }
        S::Requested => {}
    }
    if view.capture.held || view.finality_held {
        return Err(RefundError::CollectionHeld);
    }
    if marker.is_nil() {
        return Err(RefundError::InvalidRequest);
    }
    let command = RefundCommit::command(view, fence, RefundJobUpdate::RecordSend(marker))?
        .transition(Event::Submit)?;
    let permit = RefundSend(
        Ticket {
            operation: view.operation.clone(),
            fence,
            refund_version: command.refund_version.next,
            issued_at: now,
        },
        marker,
    );
    Ok(RefundSubmission::Send {
        before_send: Box::new(command),
        permit: Box::new(permit),
    })
}

/// Pre-send rejection is permitted only while the locked refund is still requested and unsent.
pub fn reject_unsent_refund(
    view: RefundView<'_>,
    fence: RefundFence,
    lease: RefundLease,
    now: u64,
) -> Result<RefundCommit, RefundError> {
    check_lease(view, fence, lease, now)?;
    if fence.job.kind != RefundJobKind::Submit
        || lease.send_marker != RefundSendMarker::Unsent
        || view.finality_held
    {
        return Err(RefundError::InvalidTransition);
    }
    RefundCommit::command(view, fence, RefundJobUpdate::Finish)?.transition(Event::RejectUnsent)
}

pub fn finish_refund_submission(
    view: RefundView<'_>,
    receipt: RefundSendReceipt,
    lease: RefundLease,
    now: u64,
    response: Option<&NormalizedProviderResponse>,
) -> Result<RefundCommit, RefundError> {
    let ticket = receipt.0;
    ticket.confirm(view, lease, now)?;
    if lease.send_marker != RefundSendMarker::Recorded(receipt.1) {
        return Err(RefundError::StaleLease);
    }
    if view.status != S::Submitting {
        return Err(RefundError::InvalidTransition);
    }
    let mut command = if response.is_some_and(|hint| {
        hint.mode == view.operation.submit.tenant.mode()
            && !hint.is_final
            && hint.outcome == NormalizedOutcome::Pending
    }) {
        RefundCommit::command(view, ticket.fence, inquiry_job(view))?.transition(Event::Pending)?
    } else {
        // Success and failure returned by initiation are also hints until signed inquiry.
        refund_unknown(view, ticket.fence)?
    };
    command.required_send_marker = Some(receipt.1);
    Ok(command)
}

fn inquiry_job(view: RefundView<'_>) -> RefundJobUpdate {
    RefundJobUpdate::EnqueueInquiry(view.operation.job(RefundJobKind::Inquiry))
}

fn refund_unknown(view: RefundView<'_>, fence: RefundFence) -> Result<RefundCommit, RefundError> {
    RefundCommit::command(view, fence, inquiry_job(view))?.transition(Event::Uncertain)
}

#[derive(Debug, PartialEq, Eq)]
pub struct RefundInquiryCall {
    query: InquireRefundQuery,
    ticket: Ticket,
}

impl RefundInquiryCall {
    pub fn query(&self) -> &InquireRefundQuery {
        &self.query
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RefundInquiryPlan {
    Call(Box<RefundInquiryCall>),
    Commit(Box<RefundCommit>),
}

pub fn begin_refund_inquiry(
    view: RefundView<'_>,
    fence: RefundFence,
    lease: RefundLease,
    backoff: InquiryBackoff,
    now: u64,
) -> Result<RefundInquiryPlan, RefundError> {
    check_lease(view, fence, lease, now)?;
    let kind = fence.job.kind;
    if kind == RefundJobKind::Submit {
        return Err(RefundError::InvalidTransition);
    }
    let can_inquire = unresolved(view.status)
        || (kind == RefundJobKind::ReviewInquiry
            && matches!(
                view.status,
                S::Requested | S::Failed | S::Succeeded | S::Rejected
            ));
    if !can_inquire {
        return Ok(RefundInquiryPlan::Commit(Box::new(RefundCommit::command(
            view,
            fence,
            RefundJobUpdate::Finish,
        )?)));
    }
    match backoff.schedule_unresolved(view.inquiry.completed, view.inquiry.last_completed_at, now) {
        InquirySchedule::InquireOriginal => {
            Ok(RefundInquiryPlan::Call(Box::new(RefundInquiryCall {
                query: InquireRefundQuery {
                    tenant: fence.job.tenant,
                    refund_id: fence.job.refund_id,
                    operation_id: fence.job.operation_id,
                    provider_refund_ref: None,
                },
                ticket: Ticket {
                    operation: view.operation.clone(),
                    fence,
                    refund_version: view.version,
                    issued_at: now,
                },
            })))
        }
        schedule => Ok(RefundInquiryPlan::Commit(Box::new(recovery_command(
            view, fence, schedule, now,
        )?))),
    }
}

fn recovery_command(
    view: RefundView<'_>,
    fence: RefundFence,
    schedule: InquirySchedule,
    now: u64,
) -> Result<RefundCommit, RefundError> {
    let job = match schedule {
        InquirySchedule::WaitUntil(at) => RefundJobUpdate::DeferUntil(at),
        InquirySchedule::InquireOriginal => RefundJobUpdate::DeferUntil(now),
        InquirySchedule::Stop | InquirySchedule::Escalate => RefundJobUpdate::Finish,
    };
    let mut command = RefundCommit::command(view, fence, job)?;
    if schedule == InquirySchedule::Escalate {
        command.review = Some(RefundReview::InquiryExhausted);
    }
    Ok(command)
}

#[derive(Debug, PartialEq, Eq)]
pub enum RefundInquiryResult {
    Transport,
    Response(Result<RefundInquiryObservation, RefundEvidenceError>),
}

pub fn finish_refund_inquiry(
    view: RefundView<'_>,
    call: RefundInquiryCall,
    lease: RefundLease,
    backoff: InquiryBackoff,
    now: u64,
    response: RefundInquiryResult,
    lookup: RefundClaimLookup<'_>,
) -> Result<RefundCommit, RefundError> {
    let ticket = call.ticket;
    ticket.confirm(view, lease, now)?;
    let pending = matches!(
        &response,
        RefundInquiryResult::Response(Ok(RefundInquiryObservation::Unresolved(
            NormalizedOutcome::Pending
        )))
    );
    if let RefundInquiryResult::Response(Ok(RefundInquiryObservation::Final(evidence))) = response {
        if !evidence.matches_operation(view.operation) {
            return Err(RefundError::Scope);
        }
        if evidence.usable_for_call(ticket.issued_at, now) {
            return apply_final(view, ticket.fence, evidence, lookup);
        }
    }
    let progress = InquiryProgress {
        completed: view.inquiry.completed.saturating_add(1),
        last_completed_at: Some(now),
    };
    let next = backoff.schedule_unresolved(progress.completed, progress.last_completed_at, now);
    let mut command = recovery_command(view, ticket.fence, next, now)?;
    if view.status == S::Submitting && pending {
        command = command.transition(Event::Pending)?;
    } else if !pending && matches!(view.status, S::Submitting | S::Pending) {
        command = command.transition(Event::Uncertain)?;
    }
    command.inquiry = Some(progress);
    Ok(command)
}

fn apply_final(
    view: RefundView<'_>,
    fence: RefundFence,
    evidence: Box<VerifiedRefundInquiry>,
    lookup: RefundClaimLookup<'_>,
) -> Result<RefundCommit, RefundError> {
    let mut command = RefundCommit::command(view, fence, RefundJobUpdate::Finish)?;
    if evidence.evidence().outcome == NormalizedOutcome::Failed {
        if !matches!(lookup, RefundClaimLookup::NotApplicable) {
            return Err(RefundError::MissingClaimLookup);
        }
        if view.status == S::Failed {
            return Ok(command);
        }
        if unresolved(view.status) && view.finality_held {
            command.review = Some(RefundReview::FinalityHeld);
        } else if unresolved(view.status) {
            command = command.transition(Event::VerifiedNoRefund)?;
        } else {
            command.review = Some(RefundReview::ContradictoryFailure);
        }
    } else {
        let claim = RefundClaim {
            namespace: evidence.evidence().namespace.clone(),
            provider_refund_id: evidence.evidence().provider_credit_id.clone(),
            refund_id: view.operation.submit.refund_id,
            operation_id: view.operation.submit.operation_id,
            provider_payment_ref: view.operation.submit.provider_payment_ref.clone(),
            amount: view.operation.submit.amount,
            event: view.operation.event,
        };
        match lookup {
            RefundClaimLookup::NotApplicable => return Err(RefundError::MissingClaimLookup),
            RefundClaimLookup::Claimed(existing)
                if existing.namespace != claim.namespace
                    || existing.provider_refund_id != claim.provider_refund_id =>
            {
                return Err(RefundError::ClaimLookupMismatch);
            }
            RefundClaimLookup::Claimed(existing)
                if *existing == claim && view.status == S::Succeeded =>
            {
                return Ok(command);
            }
            RefundClaimLookup::Claimed(_) => {
                command.review = Some(RefundReview::CreditAlreadyClaimed)
            }
            RefundClaimLookup::Unclaimed if unresolved(view.status) && view.finality_held => {
                command.review = Some(RefundReview::FinalityHeld);
            }
            RefundClaimLookup::Unclaimed if unresolved(view.status) => {
                command = command.transition(Event::VerifiedSuccess)?;
                command.claim = Some(claim);
            }
            RefundClaimLookup::Unclaimed => command.review = Some(RefundReview::UnexpectedSuccess),
        }
    }
    command.evidence = Some(evidence);
    Ok(command)
}

#[cfg(test)]
mod tests;
