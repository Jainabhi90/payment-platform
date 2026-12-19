use std::collections::BTreeMap;

use analytics_worker::{
    Completeness, DatasetManifest, SCHEMA_VERSION, SnapshotManifest, encode_part,
    export_pipeline::{build_record_batch, to_arrow_dataset},
    intelligence::{AnomalyPolicy, Request, Window},
};
use bytes::Bytes;
use database::{ExportDataset, ExportedFactRow};
use domain::{EnvironmentMode, TenantContext, TenantId, Uuid};

pub const AS_OF: i64 = 1_800_000_000_000_000;
pub const CURRENT: &str = "2027-01-15 07:59:30+00";
pub const BASELINE: &str = "2027-01-15 07:58:30+00";
pub const AMOUNT: i64 = 999_999_999_999_999;

pub fn id(value: u64) -> Uuid {
    Uuid::from_bytes(u128::from(value).to_be_bytes())
}

fn sql_id(value: u64) -> sqlx::types::Uuid {
    sqlx::types::Uuid::from_u128(u128::from(value))
}

pub fn scope() -> TenantContext {
    TenantContext::new(TenantId::from_bytes([7; 16]), EnvironmentMode::Test)
}

pub fn request() -> Request<'static> {
    Request {
        window: Window {
            start: AS_OF - 60_000_000,
            end: AS_OF,
        },
        now: AS_OF,
        anomaly_policy: AnomalyPolicy {
            minimum_sample: 20,
            relative_change_bps: 5_000,
            rate_change_bps: 2_000,
            minimum_amount_change_minor: 1,
        },
        routing: None,
        recovery: None,
    }
}

pub struct Snapshot {
    pub manifest: SnapshotManifest,
    pub parts: BTreeMap<[u8; 32], Bytes>,
}

impl Snapshot {
    pub fn new() -> Self {
        Self {
            manifest: SnapshotManifest {
                scope: scope(),
                snapshot_id: id(99),
                as_of: AS_OF,
                completeness: Completeness::Complete,
                definition_version: 1,
                datasets: Vec::new(),
            },
            parts: BTreeMap::new(),
        }
    }

    pub fn append(&mut self, export: ExportDataset, rows: &[ExportedFactRow]) {
        let dataset = to_arrow_dataset(export).unwrap();
        let table = if let Some(index) = self
            .manifest
            .datasets
            .iter()
            .position(|table| table.dataset == dataset)
        {
            &mut self.manifest.datasets[index]
        } else {
            self.manifest.datasets.push(DatasetManifest {
                dataset,
                schema_version: SCHEMA_VERSION,
                parts: vec![],
            });
            self.manifest.datasets.last_mut().unwrap()
        };
        if !rows.is_empty() {
            let records = build_record_batch(scope(), export, rows).unwrap();
            let part = encode_part(scope(), dataset, &[records]).unwrap();
            table.parts.push(part.manifest().clone());
            assert!(
                self.parts
                    .insert(part.manifest().sha256, part.bytes().clone())
                    .is_none()
            );
        }
    }
}

fn tenant() -> sqlx::types::Uuid {
    sqlx::types::Uuid::from_bytes([7; 16])
}

pub fn intent(i: u64, order: u64, status: &str, at: &str) -> ExportedFactRow {
    ExportedFactRow::PaymentIntent {
        intent_id: sql_id(i),
        order_id: sql_id(order),
        tenant_id: tenant(),
        mode: "test".into(),
        status: status.into(),
        amount_minor: AMOUNT,
        currency: "INR".into(),
        refunded_minor: 0,
        reserved_refund_minor: 0,
        version: 1,
        updated_at: at.into(),
    }
}

pub fn attempt(
    i: u64,
    intent: u64,
    operation: u64,
    provider: &str,
    status: &str,
    at: &str,
) -> ExportedFactRow {
    ExportedFactRow::PaymentAttempt {
        attempt_id: sql_id(i),
        intent_id: sql_id(intent),
        operation_id: sql_id(operation),
        tenant_id: tenant(),
        mode: "test".into(),
        rail: "upi_intent".into(),
        provider_key: provider.into(),
        account_ref: "merchant-account".into(),
        status: status.into(),
        version: 1,
        updated_at: at.into(),
    }
}

pub fn claim(i: u64, intent: u64, at: &str) -> ExportedFactRow {
    ExportedFactRow::MoneyEvent {
        event_id: sql_id(i),
        intent_id: sql_id(intent),
        operation_id: sql_id(i),
        tenant_id: tenant(),
        mode: "test".into(),
        kind: "PAYMENT_CAPTURE_CONFIRMED".into(),
        provider_key: "first".into(),
        account_ref: "merchant-account".into(),
        amount_minor: AMOUNT,
        currency: "INR".into(),
        claimed_at: at.into(),
    }
}

pub fn refund(i: u64, intent: u64, status: &str, at: &str) -> ExportedFactRow {
    ExportedFactRow::Refund {
        refund_id: sql_id(i),
        intent_id: sql_id(intent),
        attempt_id: sql_id(i),
        operation_id: sql_id(i),
        tenant_id: tenant(),
        mode: "test".into(),
        provider_key: "first".into(),
        account_ref: "merchant-account".into(),
        amount_minor: 10,
        currency: "INR".into(),
        status: status.into(),
        version: 1,
        updated_at: at.into(),
    }
}

pub fn candidate(provider: &str, fee: i64) -> domain::payment::routing::ProviderCandidate {
    use domain::{
        Currency, Money, ProviderCapabilities,
        payment::routing::{Health, PaymentMethod, ProviderCandidate},
    };
    let money = |amount| Money::new(amount, Currency::Inr).unwrap();
    ProviderCandidate {
        tenant: scope(),
        enabled: true,
        account_ref: "merchant-account".into(),
        payment_methods: vec![PaymentMethod::UpiIntent],
        capabilities: ProviderCapabilities {
            provider_key: provider.into(),
            supported_currencies: vec![Currency::Inr],
            min_amount: money(1),
            max_amount: money(AMOUNT),
            supports_authenticated_inquiry: true,
            supports_idempotent_initiation: true,
            supports_refunds: true,
            supports_payouts: false,
        },
        priority: 0,
        health: Health::Healthy,
        health_observed_at: 1_800_000_000,
        fee: money(fee),
        fee_schedule_version: "sandbox-v1".into(),
    }
}

pub fn policy() -> domain::payment::routing::RoutePolicy {
    use domain::payment::routing::{RoutePolicy, TieBreak};
    RoutePolicy {
        version: "sandbox-v1".into(),
        max_health_age: 30,
        tie_break: TieBreak::HealthThenFee,
    }
}

pub fn routing<'a>(
    candidates: &'a [domain::payment::routing::ProviderCandidate],
    policy: &'a domain::payment::routing::RoutePolicy,
    latency: &'a BTreeMap<Uuid, u32>,
) -> analytics_worker::intelligence::RoutingInput<'a> {
    use analytics_worker::intelligence::{RoutingInput, SnapshotEvidence};
    use domain::{
        AttemptId, Currency, IntentStatus, Money, OperationId, OrderId, OrderStatus,
        payment::{
            OrderWindow,
            routing::{PaymentMethod, RouteHistory, RouteRequest},
        },
    };
    RoutingInput {
        request: RouteRequest {
            tenant: scope(),
            order_id: OrderId::from_bytes([70; 16]),
            attempt_id: AttemptId::from_bytes([71; 16]),
            operation_id: OperationId::from_bytes([72; 16]),
            method: PaymentMethod::UpiIntent,
            amount: Money::new(AMOUNT, Currency::Inr).unwrap(),
        },
        history: RouteHistory {
            order: OrderWindow {
                status: OrderStatus::Open,
                expires_at: 1_800_000_100,
            },
            intent: IntentStatus::Unpaid,
            prior: &[],
        },
        provider_policy: policy,
        candidates,
        latency: Some(SnapshotEvidence {
            scope: scope(),
            snapshot_id: id(99),
            as_of: AS_OF,
            values: latency,
        }),
    }
}
