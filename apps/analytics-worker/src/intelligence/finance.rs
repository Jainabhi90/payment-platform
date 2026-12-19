use std::{
    collections::{BTreeMap, HashMap, HashSet},
    hash::Hash,
};

use domain::Uuid;

use crate::{AnalyticsError as E, Completeness, Dataset};

use super::{
    Evidence, Observation, Unavailable, Volume, Window,
    sources::{Settlement, SourceReader},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReconOutcome {
    CleanMatch,
    TimingOpen,
    SettlementLate,
    FeeTaxVariance,
    AmountVariance,
    MissingSettlement,
    MissingPayment,
    Duplicate,
    RefundMismatch,
    DisputeUnposted,
    SettlementFailed,
    ReversalOverdue,
    SourceDataInvalid,
}

impl ReconOutcome {
    fn parse(value: &str) -> Result<Self, E> {
        Ok(match value {
            "CLEAN_MATCH" => Self::CleanMatch,
            "TIMING_OPEN" => Self::TimingOpen,
            "SETTLEMENT_LATE" => Self::SettlementLate,
            "FEE_TAX_VARIANCE" => Self::FeeTaxVariance,
            "AMOUNT_VARIANCE" => Self::AmountVariance,
            "MISSING_SETTLEMENT" => Self::MissingSettlement,
            "MISSING_PAYMENT" => Self::MissingPayment,
            "DUPLICATE" => Self::Duplicate,
            "REFUND_MISMATCH" => Self::RefundMismatch,
            "DISPUTE_UNPOSTED" => Self::DisputeUnposted,
            "SETTLEMENT_FAILED" => Self::SettlementFailed,
            "REVERSAL_OVERDUE" => Self::ReversalOverdue,
            "SOURCE_DATA_INVALID" => Self::SourceDataInvalid,
            _ => return Err(E::Data),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ReconLeg {
    PaymentToProvider,
    SettlementToBank,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ComparisonStatus {
    Matched,
    LateMatch,
    AmountVariance,
    MissingExpectation,
    TimingOpen,
    MissingObservation,
    DueDateUnavailable,
    Duplicate,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Variance {
    pub pairs: u64,
    pub expected_minor: i128,
    pub observed_minor: i128,
    /// Observed minus expected across paired observations.
    pub signed_minor: i128,
    pub absolute_minor: i128,
}

impl Variance {
    fn add(&mut self, expected: i128, observed: i128) -> Result<(), E> {
        let delta = observed.checked_sub(expected).ok_or(E::Data)?;
        self.pairs = self.pairs.checked_add(1).ok_or(E::Data)?;
        add(&mut self.expected_minor, expected)?;
        add(&mut self.observed_minor, observed)?;
        add(&mut self.signed_minor, delta)?;
        add(
            &mut self.absolute_minor,
            delta.checked_abs().ok_or(E::Data)?,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassificationSummary<C> {
    pub classifications: BTreeMap<C, u64>,
    pub variance: Variance,
    pub without_observation: Volume,
    pub unexpected_observation: Volume,
}

impl<C> Default for ClassificationSummary<C> {
    fn default() -> Self {
        Self {
            classifications: BTreeMap::new(),
            variance: Variance::default(),
            without_observation: Volume::default(),
            unexpected_observation: Volume::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconciliationIntelligence {
    pub case_outcomes: Evidence<ClassificationSummary<ReconOutcome>>,
    pub by_leg: Evidence<BTreeMap<ReconLeg, ClassificationSummary<ComparisonStatus>>>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CostCohort {
    pub rail: String,
    pub provider: String,
    pub account: String,
    pub fee_schedule_version: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CostTotals {
    pub processed: Volume,
    pub fee_minor: i128,
    pub tax_minor: i128,
    pub total_cost_minor: i128,
    pub net_after_processing_minor: i128,
}

impl CostTotals {
    fn add(&mut self, gross: i128, fee: i128, tax: i128) -> Result<(), E> {
        let cost = fee.checked_add(tax).ok_or(E::Data)?;
        self.processed.add(gross)?;
        add(&mut self.fee_minor, fee)?;
        add(&mut self.tax_minor, tax)?;
        add(&mut self.total_cost_minor, cost)?;
        add(
            &mut self.net_after_processing_minor,
            gross.checked_sub(cost).ok_or(E::Data)?,
        )
    }

    pub fn effective_cost_bps(&self) -> Option<i128> {
        (self.processed.amount_minor > 0)
            .then(|| {
                self.total_cost_minor
                    .checked_mul(10_000)?
                    .checked_div(self.processed.amount_minor)
            })
            .flatten()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProcessingCostIntelligence {
    pub total: CostTotals,
    pub by_cohort: BTreeMap<CostCohort, CostTotals>,
    pub duplicate_rows: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DelayBucket {
    OnTime,
    UpToOneDay,
    UpToSevenDays,
    OverSevenDays,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SettlementDetails {
    pub duplicate_rows: u64,
    pub excluded_settlements: u64,
    pub missing_observation_rows: u64,
    pub unavailable_due_dates: u64,
    pub paid_status_without_bank_credit: u64,
    pub provider_reported: Volume,
    pub bank_credited: Volume,
    pub outstanding_expected: Volume,
    pub overdue_expected: Volume,
    pub expected_vs_bank: Variance,
    pub provider_vs_bank: Variance,
    pub credited_delay: BTreeMap<DelayBucket, Volume>,
    pub outstanding_age: BTreeMap<DelayBucket, Volume>,
    pub gross_to_net: CostTotals,
    pub missing_gross_to_net_rows: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettlementIntelligence {
    pub expected_by_provider: Evidence<BTreeMap<String, Volume>>,
    pub observation_details: Evidence<SettlementDetails>,
}

struct ReconCase {
    outcome: ReconOutcome,
    expected: i128,
    observed: Option<i128>,
    at: i64,
}

struct ReconComparison {
    leg: ReconLeg,
    provider: String,
    account: String,
    comparison: Uuid,
    observed_ref: Option<String>,
    expected: Option<i128>,
    observed: Option<i128>,
    due_at: Option<i64>,
    observed_at: Option<i64>,
    at: i64,
}

struct Cost {
    operation: Uuid,
    cohort: CostCohort,
    gross: i128,
    fee: i128,
    tax: i128,
    at: i64,
}

struct SettlementObservation {
    settlement: Uuid,
    bank_account: String,
    credit_ref: Option<String>,
    provider_reported: Option<i128>,
    bank_credit: Option<i128>,
    charges: Option<(i128, i128, i128)>,
    due_at: Option<i64>,
    credited_at: Option<i64>,
    at: i64,
}

#[derive(Default)]
pub(super) struct FinanceFacts {
    cases: Option<Vec<ReconCase>>,
    comparisons: Option<Vec<ReconComparison>>,
    costs: Option<Vec<Cost>>,
    settlement_observations: Option<Vec<SettlementObservation>>,
}

impl FinanceFacts {
    pub(super) async fn read(reader: &mut SourceReader<'_>) -> Result<Self, E> {
        let cases = reader
            .project(
                Dataset::ReconCases,
                "SELECT outcome, expected_minor, observed_minor, opened_at FROM fact_recon_case",
                |row| {
                    let case = ReconCase {
                        outcome: ReconOutcome::parse(row.text(0)?)?,
                        expected: row.money(1)?,
                        observed: row.optional(2, |row, col| row.money(col))?,
                        at: row.time(3)?,
                    };
                    if case.at <= 0
                        || (case.outcome == ReconOutcome::CleanMatch
                            && case.observed != Some(case.expected))
                    {
                        return Err(E::Data);
                    }
                    Ok(case)
                },
            )
            .await?;
        let comparisons = reader.project(Dataset::ReconComparisons,
            "SELECT leg, provider_key, account_ref, comparison_id, observed_ref, expected_minor, \
             observed_minor, due_at, observed_at, recorded_at FROM fact_recon_comparison",
            |row| {
                let at = row.time(9)?;
                let comparison = ReconComparison {
                    leg: match row.text(0)? {
                        "PAYMENT_TO_PROVIDER" => ReconLeg::PaymentToProvider,
                        "SETTLEMENT_TO_BANK" => ReconLeg::SettlementToBank,
                        _ => return Err(E::Data),
                    },
                    provider: row.text(1)?.into(),
                    account: row.text(2)?.into(),
                    comparison: row.id(3)?,
                    observed_ref: row.optional(4, |row, col| Ok(row.text(col)?.to_owned()))?,
                    expected: row.optional(5, |row, col| row.money(col))?,
                    observed: row.optional(6, |row, col| row.money(col))?,
                    due_at: row.optional(7, |row, col| row.time(col))?,
                    observed_at: row.optional(8, |row, col| row.time(col))?,
                    at,
                };
                if comparison.expected.is_none() && comparison.observed.is_none() {
                    return Err(E::Data);
                }
                validate_observation(at, comparison.due_at, comparison.observed,
                    comparison.observed_ref.as_deref(), comparison.observed_at)?;
                Ok(comparison)
            }
        ).await?;
        let costs = reader
            .project(
                Dataset::ProcessingCosts,
                "SELECT operation_id, rail, provider_key, account_ref, fee_schedule_version, \
             processed_minor, fee_minor, tax_minor, recorded_at FROM fact_processing_cost",
                |row| {
                    let gross = row.money(5)?;
                    let at = row.time(8)?;
                    if gross <= 0 || at <= 0 {
                        return Err(E::Data);
                    }
                    Ok(Cost {
                        operation: row.id(0)?,
                        cohort: CostCohort {
                            rail: row.text(1)?.into(),
                            provider: row.text(2)?.into(),
                            account: row.text(3)?.into(),
                            fee_schedule_version: row.text(4)?.into(),
                        },
                        gross,
                        fee: row.money(6)?,
                        tax: row.money(7)?,
                        at,
                    })
                },
            )
            .await?;
        let settlement_observations = reader.project(Dataset::SettlementObservations,
            "SELECT settlement_id, bank_account_ref, credit_ref, provider_reported_minor, \
             bank_credit_minor, gross_minor, fee_minor, tax_minor, due_at, credited_at, recorded_at \
             FROM fact_settlement_observation",
            |row| {
                let charges = match (
                    row.optional(5, |row, col| row.money(col))?,
                    row.optional(6, |row, col| row.money(col))?,
                    row.optional(7, |row, col| row.money(col))?,
                ) {
                    (Some(gross), Some(fee), Some(tax)) => Some((gross, fee, tax)),
                    (None, None, None) => None,
                    _ => return Err(E::Data),
                };
                let observation = SettlementObservation {
                    settlement: row.id(0)?,
                    bank_account: row.text(1)?.into(),
                    credit_ref: row.optional(2, |row, col| Ok(row.text(col)?.to_owned()))?,
                    provider_reported: row.optional(3, |row, col| row.money(col))?,
                    bank_credit: row.optional(4, |row, col| row.money(col))?,
                    charges,
                    due_at: row.optional(8, |row, col| row.time(col))?,
                    credited_at: row.optional(9, |row, col| row.time(col))?,
                    at: row.time(10)?,
                };
                if observation.bank_credit == Some(0) {
                    return Err(E::Data);
                }
                validate_observation(observation.at, observation.due_at, observation.bank_credit,
                    observation.credit_ref.as_deref(), observation.credited_at)?;
                Ok(observation)
            }
        ).await?;
        Ok(Self {
            cases,
            comparisons,
            costs,
            settlement_observations,
        })
    }

    pub(super) fn reconciliation(
        &self,
        window: Window,
        as_of: i64,
        completeness: Completeness,
    ) -> Result<ReconciliationIntelligence, E> {
        let case_outcomes = available(
            self.cases.as_deref(),
            Dataset::ReconCases,
            completeness,
            |rows| {
                let mut summary = ClassificationSummary::default();
                for row in rows.iter().filter(|row| window.contains(row.at)) {
                    *summary.classifications.entry(row.outcome).or_default() += 1;
                    // Case amounts may overlap across cases. This is a descriptive variance
                    // across cases with usable evidence.
                    if matches!(
                        row.outcome,
                        ReconOutcome::Duplicate | ReconOutcome::SourceDataInvalid
                    ) {
                        continue;
                    }
                    if let Some(observed) = row.observed {
                        summary.variance.add(row.expected, observed)?;
                    } else {
                        summary.without_observation.add(row.expected)?;
                    }
                }
                Ok(summary)
            },
        )?;
        let by_leg = available(
            self.comparisons.as_deref(),
            Dataset::ReconComparisons,
            completeness,
            |rows| {
                // Check history before applying the cohort window so replay can cross the boundary.
                let comparisons = repeated(rows.iter().map(comparison_key));
                let observations = repeated(rows.iter().filter_map(|row| {
                    row.observed_ref
                        .as_deref()
                        .map(|value| (row.leg, row.provider.as_str(), row.account.as_str(), value))
                }));
                let mut legs = BTreeMap::new();
                for row in rows.iter().filter(|row| window.contains(row.at)) {
                    let summary = legs
                        .entry(row.leg)
                        .or_insert_with(ClassificationSummary::default);
                    let duplicate = comparisons.contains(&comparison_key(row))
                        || row.observed_ref.as_deref().is_some_and(|value| {
                            observations.contains(&(
                                row.leg,
                                row.provider.as_str(),
                                row.account.as_str(),
                                value,
                            ))
                        });
                    let status = if duplicate {
                        ComparisonStatus::Duplicate
                    } else {
                        match (row.expected, row.observed) {
                            (Some(expected), Some(observed)) => {
                                summary.variance.add(expected, observed)?;
                                if observed != expected {
                                    ComparisonStatus::AmountVariance
                                } else if row
                                    .observed_at
                                    .zip(row.due_at)
                                    .is_some_and(|(actual, due)| actual > due)
                                {
                                    ComparisonStatus::LateMatch
                                } else {
                                    ComparisonStatus::Matched
                                }
                            }
                            (None, Some(observed)) => {
                                summary.unexpected_observation.add(observed)?;
                                ComparisonStatus::MissingExpectation
                            }
                            (Some(expected), None) => {
                                summary.without_observation.add(expected)?;
                                match row.due_at {
                                    Some(due) if as_of > due => {
                                        ComparisonStatus::MissingObservation
                                    }
                                    Some(_) => ComparisonStatus::TimingOpen,
                                    None => ComparisonStatus::DueDateUnavailable,
                                }
                            }
                            (None, None) => return Err(E::Data),
                        }
                    };
                    *summary.classifications.entry(status).or_default() += 1;
                }
                Ok(legs)
            },
        )?;
        Ok(ReconciliationIntelligence {
            case_outcomes,
            by_leg,
        })
    }

    pub(super) fn costs(
        &self,
        baseline: Window,
        current: Window,
        completeness: Completeness,
    ) -> Result<
        (
            Evidence<ProcessingCostIntelligence>,
            Evidence<[Observation; 2]>,
        ),
        E,
    > {
        let result = available(
            self.costs.as_deref(),
            Dataset::ProcessingCosts,
            completeness,
            |rows| {
                let duplicates = repeated(rows.iter().map(cost_key));
                let mut report = ProcessingCostIntelligence::default();
                let mut totals = [Observation {
                    value: 0,
                    samples: 0,
                }; 2];
                let mut contaminated = false;
                let mut cohorts = BTreeMap::<&CostCohort, CostTotals>::new();
                for row in rows {
                    let index = if current.contains(row.at) {
                        1
                    } else if baseline.contains(row.at) {
                        0
                    } else {
                        continue;
                    };
                    if duplicates.contains(&cost_key(row)) {
                        contaminated = true;
                        report.duplicate_rows += u64::from(index == 1);
                        continue;
                    }
                    totals[index].samples += 1;
                    add(&mut totals[index].value, row.fee)?;
                    if index == 1 {
                        report.total.add(row.gross, row.fee, row.tax)?;
                        cohorts
                            .entry(&row.cohort)
                            .or_default()
                            .add(row.gross, row.fee, row.tax)?;
                    }
                }
                report.by_cohort = cohorts
                    .into_iter()
                    .map(|(key, value)| (key.clone(), value))
                    .collect();
                let fees = if contaminated {
                    Evidence::Unavailable(Unavailable::DuplicateEvidence)
                } else {
                    Evidence::Observed(totals)
                };
                Ok((report, fees))
            },
        )?;
        Ok(match result {
            Evidence::Observed((report, fees)) => (Evidence::Observed(report), fees),
            Evidence::Unavailable(reason) => {
                (Evidence::Unavailable(reason), Evidence::Unavailable(reason))
            }
        })
    }

    pub(super) fn settlements(
        &self,
        rows: Option<&[Settlement]>,
        window: Window,
        as_of: i64,
        completeness: Completeness,
    ) -> Result<SettlementIntelligence, E> {
        let expected_by_provider = available(rows, Dataset::Settlements, completeness, |rows| {
            let mut providers = BTreeMap::<&str, Volume>::new();
            for row in rows.iter().filter(|row| window.contains(row.at)) {
                providers
                    .entry(&row.provider)
                    .or_default()
                    .add(row.expected)?;
            }
            Ok(providers
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value))
                .collect())
        })?;
        let observation_details = match rows {
            Some(settlements) => available(
                self.settlement_observations.as_deref(),
                Dataset::SettlementObservations,
                completeness,
                |observations| settlement_details(settlements, observations, window, as_of),
            )?,
            None => Evidence::Unavailable(Unavailable::DatasetMissing(Dataset::Settlements)),
        };
        Ok(SettlementIntelligence {
            expected_by_provider,
            observation_details,
        })
    }
}

fn comparison_key(row: &ReconComparison) -> (ReconLeg, &str, &str, Uuid) {
    (row.leg, &row.provider, &row.account, row.comparison)
}

fn cost_key(row: &Cost) -> (&str, &str, Uuid) {
    (&row.cohort.provider, &row.cohort.account, row.operation)
}

fn settlement_details(
    settlements: &[Settlement],
    observations: &[SettlementObservation],
    window: Window,
    as_of: i64,
) -> Result<SettlementDetails, E> {
    let known: HashMap<_, _> = settlements.iter().map(|row| (row.id, row)).collect();
    let settlement_duplicates = repeated(observations.iter().map(|row| row.settlement));
    let credit_duplicates = repeated(observations.iter().filter_map(credit_key));
    let mut excluded = HashSet::new();
    let mut present = HashSet::new();
    let mut report = SettlementDetails::default();
    for row in observations {
        let settlement = known.get(&row.settlement).ok_or(E::Data)?;
        if row.at < settlement.at || row.credited_at.is_some_and(|at| at < settlement.at) {
            return Err(E::Data);
        }
        if let Some((gross, fee, tax)) = row.charges
            && gross.checked_sub(fee).and_then(|net| net.checked_sub(tax))
                != Some(settlement.expected)
        {
            return Err(E::Data);
        }
        if !window.contains(settlement.at) {
            continue;
        }
        if settlement_duplicates.contains(&row.settlement)
            || credit_key(row).is_some_and(|key| credit_duplicates.contains(&key))
        {
            report.duplicate_rows += 1;
            excluded.insert(row.settlement);
            continue;
        }
        present.insert(row.settlement);
        if let Some((gross, fee, tax)) = row.charges {
            report.gross_to_net.add(gross, fee, tax)?;
        } else {
            report.missing_gross_to_net_rows += 1;
        }
        if let Some(amount) = row.provider_reported {
            report.provider_reported.add(amount)?;
        }
        if row.due_at.is_none() {
            report.unavailable_due_dates += 1;
        }
        if let Some((actual, credited)) = row.bank_credit.zip(row.credited_at) {
            report.bank_credited.add(actual)?;
            report.expected_vs_bank.add(settlement.expected, actual)?;
            if let Some(provider) = row.provider_reported {
                report.provider_vs_bank.add(provider, actual)?;
            }
            if let Some(due) = row.due_at {
                report
                    .credited_delay
                    .entry(delay_bucket(credited, due))
                    .or_default()
                    .add(actual)?;
            }
        } else if settlement.paid {
            report.paid_status_without_bank_credit += 1;
        } else {
            report.outstanding_expected.add(settlement.expected)?;
            if let Some(due) = row.due_at {
                let bucket = delay_bucket(as_of, due);
                report
                    .outstanding_age
                    .entry(bucket)
                    .or_default()
                    .add(settlement.expected)?;
                if as_of > due {
                    report.overdue_expected.add(settlement.expected)?;
                }
            }
        }
    }
    report.excluded_settlements = u64::try_from(excluded.len()).map_err(|_| E::Data)?;
    report.missing_observation_rows = u64::try_from(
        settlements
            .iter()
            .filter(|row| {
                window.contains(row.at) && !present.contains(&row.id) && !excluded.contains(&row.id)
            })
            .count(),
    )
    .map_err(|_| E::Data)?;
    Ok(report)
}

fn credit_key(row: &SettlementObservation) -> Option<(&str, &str)> {
    row.credit_ref
        .as_deref()
        .map(|id| (row.bank_account.as_str(), id))
}

fn delay_bucket(actual: i64, due: i64) -> DelayBucket {
    const DAY: i64 = 86_400_000_000;
    match actual - due {
        delta if delta <= 0 => DelayBucket::OnTime,
        delta if delta <= DAY => DelayBucket::UpToOneDay,
        delta if delta <= 7 * DAY => DelayBucket::UpToSevenDays,
        _ => DelayBucket::OverSevenDays,
    }
}

fn validate_observation(
    recorded: i64,
    due: Option<i64>,
    amount: Option<i128>,
    reference: Option<&str>,
    observed: Option<i64>,
) -> Result<(), E> {
    if recorded <= 0
        || due.is_some_and(|at| at <= 0)
        || observed.is_some_and(|at| at <= 0 || at > recorded)
        || amount.is_some() != observed.is_some()
        || amount.is_some() != reference.is_some()
    {
        return Err(E::Data);
    }
    Ok(())
}

fn repeated<K: Copy + Eq + Hash>(items: impl Iterator<Item = K>) -> HashSet<K> {
    let mut seen = HashSet::new();
    let mut duplicates = HashSet::new();
    for key in items {
        if !seen.insert(key) {
            duplicates.insert(key);
        }
    }
    duplicates
}

fn available<T, O>(
    source: Option<&[T]>,
    dataset: Dataset,
    completeness: Completeness,
    compute: impl FnOnce(&[T]) -> Result<O, E>,
) -> Result<Evidence<O>, E> {
    match source {
        None => Ok(Evidence::Unavailable(Unavailable::DatasetMissing(dataset))),
        Some(_) if completeness == Completeness::Partial => {
            Ok(Evidence::Unavailable(Unavailable::PartialSnapshot))
        }
        Some(rows) => Ok(Evidence::Observed(compute(rows)?)),
    }
}

fn add(target: &mut i128, amount: i128) -> Result<(), E> {
    *target = target.checked_add(amount).ok_or(E::Data)?;
    Ok(())
}
