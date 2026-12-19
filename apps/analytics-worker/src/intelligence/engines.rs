use std::collections::{BTreeMap, HashMap, HashSet};

use domain::{
    AttemptStatus, IntentStatus, OrderStatus,
    payment::routing::{PaymentMethod, RouteError, select_route},
};

use super::*;
use sources::Facts;

const MAX_SNAPSHOT_AGE: i64 = 15 * 60 * MICROS_PER_SECOND;
const MAX_COHORT_AGE: i64 = 24 * 60 * 60 * MICROS_PER_SECOND;
const MAX_LATENCY_MS: u32 = 86_400_000;
const BPS: u32 = 10_000;

fn dataset<T, O>(
    source: Option<&[T]>,
    name: Dataset,
    compute: impl FnOnce(&[T]) -> Result<O, E>,
) -> Result<Evidence<O>, E> {
    match source {
        Some(rows) => Ok(Evidence::Observed(compute(rows)?)),
        None => Ok(Evidence::Unavailable(Unavailable::DatasetMissing(name))),
    }
}

pub(super) fn analytics(facts: &Facts, window: Window) -> Result<PaymentAnalytics, E> {
    let intent_statuses = dataset(facts.intents.as_deref(), Dataset::PaymentIntents, |rows| {
        let mut statuses = BTreeMap::from([
            ("ACTION_REQUIRED", 0),
            ("FAILED", 0),
            ("PAID", 0),
            ("PROCESSING", 0),
            ("UNPAID", 0),
        ]);
        for row in rows.iter().filter(|row| window.contains(row.at)) {
            let name = match row.status {
                IntentStatus::Unpaid => "UNPAID",
                IntentStatus::Processing => "PROCESSING",
                IntentStatus::ActionRequired => "ACTION_REQUIRED",
                IntentStatus::Failed => "FAILED",
                IntentStatus::Paid => "PAID",
            };
            *statuses.entry(name).or_default() += 1;
        }
        Ok(statuses)
    })?;
    let orders = dataset(facts.intents.as_deref(), Dataset::PaymentIntents, |rows| {
        // Include lifetime state of every intent of each order touched in the window.
        let mut by_order = HashMap::new();
        for row in rows {
            let state = by_order
                .entry(row.order)
                .or_insert((0_u64, false, false, 0_i128));
            state.0 += 1;
            state.1 |= window.contains(row.at);
            if row.status == IntentStatus::Paid {
                state.2 = true;
                state.3 = row.amount;
            }
        }
        let mut totals = OrderMetrics::default();
        for (intents, _, paid, amount) in by_order.into_values().filter(|entry| entry.1) {
            totals.distinct_orders += 1;
            totals.ambiguous_orders += u64::from(intents > 1);
            totals.paid_orders += u64::from(paid);
            if paid && intents == 1 {
                totals.unambiguous_paid_order_face_value_minor = totals
                    .unambiguous_paid_order_face_value_minor
                    .checked_add(amount)
                    .ok_or(E::Data)?;
            }
        }
        Ok(totals)
    })?;
    let attempts = dataset(
        facts.attempts.as_deref(),
        Dataset::PaymentAttempts,
        |rows| {
            let mut cohorts: BTreeMap<&Cohort, AttemptCounts> = BTreeMap::new();
            for row in rows.iter().filter(|row| window.contains(row.at)) {
                let counts = cohorts.entry(&row.cohort).or_default();
                match row.status {
                    AttemptStatus::Created => counts.created += 1,
                    AttemptStatus::Dispatched => counts.dispatched += 1,
                    AttemptStatus::Pending => counts.pending += 1,
                    AttemptStatus::Unknown => counts.unknown += 1,
                    AttemptStatus::Failed => counts.failed += 1,
                    AttemptStatus::Succeeded => counts.succeeded += 1,
                }
            }
            Ok(cohorts
                .into_iter()
                .map(|(cohort, counts)| (cohort.clone(), counts))
                .collect())
        },
    )?;
    let evidence_claims = dataset(facts.claims.as_deref(), Dataset::MoneyEvents, |rows| {
        let mut volume = Volume::default();
        for row in rows
            .iter()
            .filter(|row| row.payment_claim && window.contains(row.at))
        {
            volume.add(row.amount)?;
        }
        Ok(volume)
    })?;
    let successful_refunds = dataset(facts.refunds.as_deref(), Dataset::Refunds, |rows| {
        let mut volume = Volume::default();
        for row in rows
            .iter()
            .filter(|row| row.succeeded && window.contains(row.at))
        {
            volume.add(row.amount)?;
        }
        Ok(volume)
    })?;
    Ok(PaymentAnalytics {
        intent_statuses,
        orders,
        attempts,
        evidence_claims,
        successful_refunds,
        failure_reasons: Evidence::Unavailable(Unavailable::HistoricalFieldMissing),
        gross_captured: Evidence::Unavailable(Unavailable::HistoricalFieldMissing),
    })
}

fn snapshot_ready(manifest: &SnapshotManifest, now: i64) -> Result<(), Unavailable> {
    if manifest.completeness == Completeness::Partial {
        return Err(Unavailable::PartialSnapshot);
    }
    if now - manifest.as_of >= MAX_SNAPSHOT_AGE {
        return Err(Unavailable::StaleSnapshot);
    }
    Ok(())
}

pub(super) fn routing(
    facts: &Facts,
    manifest: &SnapshotManifest,
    request: &Request<'_>,
    input: &RoutingInput<'_>,
) -> Result<Evidence<RoutingAdvice>, E> {
    if let Err(reason) = snapshot_ready(manifest, request.now) {
        return Ok(Evidence::Unavailable(reason));
    }
    if request.now - request.window.end >= MAX_COHORT_AGE {
        return Ok(Evidence::Unavailable(Unavailable::StaleSnapshot));
    }
    let Some(intents) = &facts.intents else {
        return Ok(Evidence::Unavailable(Unavailable::DatasetMissing(
            Dataset::PaymentIntents,
        )));
    };
    let Some(attempts) = &facts.attempts else {
        return Ok(Evidence::Unavailable(Unavailable::DatasetMissing(
            Dataset::PaymentAttempts,
        )));
    };
    let now_seconds = u64::try_from(request.now / MICROS_PER_SECOND).map_err(|_| E::Data)?;
    let order_intents: HashSet<_> = intents
        .iter()
        .filter(|intent| intent.order == input.request.order_id.as_uuid())
        .map(|intent| intent.id)
        .collect();
    // A recommendation applies to a fresh checkout. Retrying needs the operational proof path.
    if !input.history.prior.is_empty()
        || attempts
            .iter()
            .any(|row| order_intents.contains(&row.intent))
        || intents.iter().any(|row| {
            order_intents.contains(&row.id)
                && (row.status != IntentStatus::Unpaid
                    || row.amount != i128::from(input.request.amount.amount_minor()))
        })
        || facts
            .claims
            .iter()
            .flatten()
            .any(|row| order_intents.contains(&row.intent))
        || facts
            .refunds
            .iter()
            .flatten()
            .any(|row| order_intents.contains(&row.intent))
        || order_intents.len() > 1
    {
        return Ok(Evidence::Unavailable(Unavailable::OrderBlocked));
    }
    let route = match select_route(
        input.request,
        input.provider_policy,
        input.history,
        input.candidates,
        now_seconds,
    ) {
        Ok(value) => value,
        Err(RouteError::StartBlocked) => {
            return Ok(Evidence::Unavailable(Unavailable::OrderBlocked));
        }
        Err(RouteError::NoEligibleProvider) => {
            return Ok(Evidence::Unavailable(Unavailable::NoEligibleProvider));
        }
        Err(RouteError::InvalidPolicy | RouteError::DuplicateProvider) => return Err(E::Data),
    };
    let Some(latency) = &input.latency else {
        return Ok(Evidence::Unavailable(Unavailable::HistoricalFieldMissing));
    };
    let rail = match input.request.method {
        PaymentMethod::UpiIntent => "upi_intent",
        PaymentMethod::UpiQr => "upi_qr",
    };
    let amount = input.request.amount.amount_minor();
    let intent_orders: HashMap<_, _> = intents
        .iter()
        .map(|row| (row.id, (row.order, row.amount)))
        .collect();
    let mut ranked = Vec::new();
    let as_micros = |seconds: u64| {
        i64::try_from(seconds)
            .ok()
            .and_then(|value| value.checked_mul(MICROS_PER_SECOND))
            .unwrap_or(i64::MAX)
    };
    let mut valid_until = manifest
        .as_of
        .saturating_add(MAX_SNAPSHOT_AGE)
        .min(request.window.end.saturating_add(MAX_COHORT_AGE))
        .min(as_micros(input.history.order.expires_at));
    // Index once instead of scanning all attempts for every eligible candidate.
    let eligible: BTreeMap<_, _> = std::iter::once(route.chosen())
        .chain(route.alternatives())
        .map(|candidate| {
            (
                (
                    candidate.provider_key.as_str(),
                    candidate.account_ref.as_str(),
                ),
                candidate,
            )
        })
        .collect();
    let mut stats: BTreeMap<_, RoutingSample> = eligible
        .keys()
        .map(|key| (*key, RoutingSample::default()))
        .collect();
    let mut operations = HashSet::new();
    let mut sampled_orders = HashSet::new();
    for row in attempts
        .iter()
        .filter(|row| request.window.contains(row.at) && row.cohort.rail == rail)
    {
        let Some(stat) =
            stats.get_mut(&(row.cohort.provider.as_str(), row.cohort.account.as_str()))
        else {
            continue;
        };
        let Some(&(order, order_amount)) = intent_orders.get(&row.intent) else {
            return Ok(Evidence::Unavailable(Unavailable::HistoricalFieldMissing));
        };
        if order_amount != i128::from(amount) || row.status == AttemptStatus::Created {
            continue;
        }
        if !operations.insert(row.operation)
            || !sampled_orders.insert((
                row.cohort.provider.as_str(),
                row.cohort.account.as_str(),
                order,
            ))
        {
            return Ok(Evidence::Unavailable(Unavailable::InsufficientSample));
        }
        match row.status {
            AttemptStatus::Failed | AttemptStatus::Succeeded => {
                stat.terminal += 1;
                stat.succeeded += u64::from(row.status == AttemptStatus::Succeeded);
                match latency.values.get(&row.id) {
                    Some(value) if *value <= MAX_LATENCY_MS => stat.latency_ms += u64::from(*value),
                    _ => stat.missing_latency = true,
                }
            }
            AttemptStatus::Dispatched | AttemptStatus::Pending | AttemptStatus::Unknown => {
                stat.unresolved += 1
            }
            AttemptStatus::Created => {}
        }
    }
    if stats.len() < 2 || stats.values().any(|stat| !stat.sufficient()) {
        return Ok(Evidence::Unavailable(Unavailable::InsufficientSample));
    }
    if stats.values().any(|stat| stat.missing_latency) {
        return Ok(Evidence::Unavailable(Unavailable::HistoricalFieldMissing));
    }
    for (identity, candidate) in eligible {
        let RoutingSample {
            terminal,
            succeeded,
            unresolved,
            latency_ms,
            ..
        } = stats[&identity];
        let success = ratio(i128::from(succeeded), i128::from(terminal))?;
        let mean_latency = u32::try_from(latency_ms / terminal).map_err(|_| E::Data)?;
        let fee = candidate.fee.amount_minor();
        let fee_score = BPS - ratio(i128::from(fee.min(amount)), i128::from(amount))?;
        let latency_score = BPS - ratio(i128::from(mean_latency.min(5_000)), 5_000)?;
        valid_until = valid_until.min(as_micros(
            candidate
                .health_observed_at
                .saturating_add(input.provider_policy.max_health_age)
                .saturating_add(1),
        ));
        ranked.push(RouteReason {
            provider: candidate.provider_key.clone(),
            account: candidate.account_ref.clone(),
            fee_schedule_version: candidate.fee_schedule_version.clone(),
            fee_minor: fee,
            success_bps: success,
            terminal_samples: terminal,
            unresolved_samples: unresolved,
            mean_latency_ms: mean_latency,
            score: (60 * success + 25 * fee_score + 15 * latency_score) / 100,
            confidence: if terminal >= ROUTING_STRONG_TERMINAL {
                Confidence::Strong
            } else {
                Confidence::Sampled
            },
        });
    }
    ranked.sort_unstable_by(|a, b| {
        b.score
            .cmp(&a.score)
            .then_with(|| a.provider.cmp(&b.provider))
            .then_with(|| a.account.cmp(&b.account))
    });
    Ok(Evidence::Observed(RoutingAdvice {
        order_id: input.request.order_id.as_uuid(),
        window: request.window,
        rail,
        amount_minor: amount,
        policy_version: input.provider_policy.version.clone(),
        valid_until,
        ranked,
    }))
}

#[derive(Clone, Copy, Default)]
struct RoutingSample {
    terminal: u64,
    succeeded: u64,
    unresolved: u64,
    latency_ms: u64,
    missing_latency: bool,
}

impl RoutingSample {
    fn sufficient(self) -> bool {
        self.terminal >= ROUTING_MIN_TERMINAL && self.unresolved * 4 <= self.terminal
    }
}

fn ratio(numerator: i128, denominator: i128) -> Result<u32, E> {
    let scaled = numerator.checked_mul(i128::from(BPS)).ok_or(E::Data)?;
    u32::try_from(scaled.checked_div(denominator).ok_or(E::Data)?).map_err(|_| E::Data)
}

pub(super) fn anomalies(
    facts: &Facts,
    completeness: Completeness,
    baseline: Window,
    current: Window,
    policy: AnomalyPolicy,
    fees: Evidence<[Observation; 2]>,
) -> Result<BTreeMap<Signal, Evidence<Anomaly>>, E> {
    let mut output = BTreeMap::new();
    let mut add = |signal, source: Option<[Observation; 2]>, dataset, is_rate| -> Result<(), E> {
        let signal_value = match source {
            None => Evidence::Unavailable(Unavailable::DatasetMissing(dataset)),
            Some(_) if completeness == Completeness::Partial => {
                Evidence::Unavailable(Unavailable::PartialSnapshot)
            }
            Some([base, now]) => evaluate_signal(base, now, policy, signal, is_rate)?,
        };
        output.insert(signal, signal_value);
        Ok(())
    };

    let windows = [baseline, current];
    let observe = |time| windows.iter().position(|window| window.contains(time));
    let mut claims = [Volume::default(); 2];
    if let Some(rows) = &facts.claims {
        for row in rows.iter().filter(|row| row.payment_claim) {
            if let Some(index) = observe(row.at) {
                claims[index].add(row.amount)?;
            }
        }
    }
    add(
        Signal::EvidenceClaimVolume,
        facts
            .claims
            .as_ref()
            .map(|_| claims.map(|volume| observation(i128::from(volume.count), volume.count))),
        Dataset::MoneyEvents,
        false,
    )?;
    let mut refunds = [Volume::default(); 2];
    if let Some(rows) = &facts.refunds {
        for row in rows.iter().filter(|row| row.succeeded) {
            if let Some(index) = observe(row.at) {
                refunds[index].add(row.amount)?;
            }
        }
    }
    add(
        Signal::SuccessfulRefundVolume,
        facts
            .refunds
            .as_ref()
            .map(|_| refunds.map(|volume| observation(i128::from(volume.count), volume.count))),
        Dataset::Refunds,
        false,
    )?;
    add(
        Signal::SuccessfulRefundAmount,
        facts
            .refunds
            .as_ref()
            .map(|_| refunds.map(|volume| observation(volume.amount_minor, volume.count))),
        Dataset::Refunds,
        false,
    )?;
    let mut attempts = [observation(0, 0); 2];
    if let Some(rows) = &facts.attempts {
        for row in rows
            .iter()
            .filter(|row| matches!(row.status, AttemptStatus::Failed | AttemptStatus::Succeeded))
        {
            if let Some(index) = observe(row.at) {
                attempts[index].value += i128::from(row.status == AttemptStatus::Failed);
                attempts[index].samples += 1;
            }
        }
    }
    add(
        Signal::AttemptFailureShare,
        facts.attempts.as_ref().map(|_| attempts),
        Dataset::PaymentAttempts,
        true,
    )?;
    let mut settlements = [observation(0, 0); 2];
    if let Some(rows) = &facts.settlements {
        for row in rows.iter().filter(|row| row.terminal) {
            if let Some(index) = observe(row.at) {
                settlements[index].value += i128::from(row.failed);
                settlements[index].samples += 1;
            }
        }
    }
    add(
        Signal::SettlementFailureShare,
        facts.settlements.as_ref().map(|_| settlements),
        Dataset::Settlements,
        true,
    )?;
    output.insert(
        Signal::FeeAmount,
        match fees {
            Evidence::Unavailable(reason) => Evidence::Unavailable(reason),
            Evidence::Observed([base, now]) => {
                evaluate_signal(base, now, policy, Signal::FeeAmount, false)?
            }
        },
    );
    Ok(output)
}

fn observation(value: i128, samples: u64) -> Observation {
    Observation { value, samples }
}

fn evaluate_signal(
    base: Observation,
    now: Observation,
    policy: AnomalyPolicy,
    signal: Signal,
    rate: bool,
) -> Result<Evidence<Anomaly>, E> {
    let minimum = u64::from(policy.minimum_sample);
    if base.samples < minimum || (rate && now.samples < minimum) || (!rate && base.value == 0) {
        return Ok(Evidence::Unavailable(Unavailable::InsufficientSample));
    }
    let flagged = if rate {
        let denominator = i128::from(base.samples) * i128::from(now.samples);
        let delta =
            (now.value * i128::from(base.samples) - base.value * i128::from(now.samples)).abs();
        ratio(delta, denominator)? >= policy.rate_change_bps
    } else {
        let movement = (now.value - base.value).abs();
        let minimum_delta = if matches!(signal, Signal::SuccessfulRefundAmount | Signal::FeeAmount)
        {
            i128::from(policy.minimum_amount_change_minor)
        } else {
            i128::from(minimum.div_ceil(5))
        };
        movement >= minimum_delta
            && movement * i128::from(BPS) >= base.value * i128::from(policy.relative_change_bps)
    };
    Ok(Evidence::Observed(Anomaly {
        baseline: base,
        current: now,
        flagged,
    }))
}

pub(super) fn recovery(
    facts: &Facts,
    manifest: &SnapshotManifest,
    request: &Request<'_>,
) -> Result<Evidence<RecoveryAdvice>, E> {
    if let Err(reason) = snapshot_ready(manifest, request.now) {
        return Ok(Evidence::Unavailable(reason));
    }
    macro_rules! need {
        ($field:ident, $dataset:ident) => {
            match &facts.$field {
                Some(rows) => rows,
                None => {
                    return Ok(Evidence::Unavailable(Unavailable::DatasetMissing(
                        Dataset::$dataset,
                    )))
                }
            }
        };
    }
    let intents = need!(intents, PaymentIntents);
    let attempts = need!(attempts, PaymentAttempts);
    let claims = need!(claims, MoneyEvents);
    let refunds = need!(refunds, Refunds);
    let Some(permissions) = &request.recovery else {
        return Ok(Evidence::Unavailable(Unavailable::RecoveryPolicyMissing));
    };
    let now = u64::try_from(request.now / MICROS_PER_SECOND).map_err(|_| E::Data)?;

    let mut by_order = HashMap::new();
    let mut duplicate_orders = HashSet::new();
    let intent_ids: HashSet<_> = intents.iter().map(|row| row.id).collect();
    for row in intents {
        if by_order.insert(row.order, row).is_some() {
            duplicate_orders.insert(row.order);
        }
    }
    let mut blocked = HashSet::new();
    let mut failed = HashSet::new();
    let mut operations = HashMap::new();
    for row in attempts {
        if !intent_ids.contains(&row.intent) {
            return Ok(Evidence::Unavailable(Unavailable::HistoricalFieldMissing));
        }
        if let Some(existing) = operations.insert(row.operation, row.intent) {
            blocked.insert(existing);
            blocked.insert(row.intent);
        }
        if row.status == AttemptStatus::Failed {
            failed.insert(row.intent);
        } else {
            blocked.insert(row.intent);
        }
    }
    for intent in claims
        .iter()
        .map(|row| row.intent)
        .chain(refunds.iter().map(|row| row.intent))
    {
        if !intent_ids.contains(&intent) {
            return Ok(Evidence::Unavailable(Unavailable::HistoricalFieldMissing));
        }
        blocked.insert(intent);
    }
    let mut report = RecoveryAdvice {
        order_ids: Vec::new(),
        eligible: Volume::default(),
        estimated_recovered_minor: Evidence::Unavailable(Unavailable::HistoricalFieldMissing),
    };
    for (order_id, permission) in permissions.values {
        let Some(intent) = by_order.get(order_id) else {
            continue;
        };
        if permission.consented
            && permission.order.at(now) == OrderStatus::Open
            && !duplicate_orders.contains(order_id)
            && !blocked.contains(&intent.id)
            && request.window.contains(intent.at)
            && intent.amount > 0
            && intent.refunded == 0
            && intent.reserved == 0
            && (intent.status == IntentStatus::Unpaid
                || (intent.status == IntentStatus::Failed && failed.contains(&intent.id)))
        {
            report.eligible.add(intent.amount)?;
            report.order_ids.push(*order_id);
        }
    }
    Ok(Evidence::Observed(report))
}
