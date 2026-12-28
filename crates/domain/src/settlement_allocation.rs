//! Policy-neutral 1:1 and N:1 sum-constrained settlement allocation arithmetic validation
//! (`SET-01` – `SET-05` / `docs/money-model.md` §1, partial domain contract only).
//!
//! Performs deterministic minor-unit arithmetic and scope validation on explicitly paired
//! expected batch lines and one target observation. This is arithmetic validation only —
//! NOT authenticated evidence, global cross-observation double-allocation resistance,
//! settlement finality, execution, payout, ledger posting, or finance approval.

use core::fmt;
use std::collections::{BTreeMap, BTreeSet};

use crate::{
    EnvironmentMode, MAX_MONEY_MINOR, Money, SettlementBatchLineId, SettlementObservationId,
    TenantContext, TenantId,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettlementObservationKind {
    ProviderReported,
    ActualBankCredit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedBatchLine {
    pub id: SettlementBatchLineId,
    pub tenant_id: TenantId,
    pub mode: EnvironmentMode,
    pub amount: Money,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettlementObservation {
    pub id: SettlementObservationId,
    pub tenant_id: TenantId,
    pub mode: EnvironmentMode,
    pub kind: SettlementObservationKind,
    pub external_reference: String,
    pub amount: Money,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocationPairing {
    pub expected_line_id: SettlementBatchLineId,
    pub observation_id: SettlementObservationId,
    pub allocated_amount: Money,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedAllocationSummary {
    pub tenant_id: TenantId,
    pub mode: EnvironmentMode,
    pub observation_id: SettlementObservationId,
    pub observation_kind: SettlementObservationKind,
    pub line_count: usize,
    pub total_allocated: Money,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettlementAllocationError {
    EmptyAllocationSet,
    NilIdentifier(&'static str),
    BlankExternalReference,
    NonPositiveAmount(&'static str),
    TenantMismatch,
    ModeMismatch,
    CurrencyMismatch,
    DuplicateLineId(SettlementBatchLineId),
    LinePairingCountMismatch {
        expected: usize,
        actual: usize,
    },
    UnknownOrUnpairedLine(SettlementBatchLineId),
    ObservationMismatch,
    LineAmountMismatch {
        expected_minor: i64,
        actual_minor: i64,
    },
    TotalSumMismatch {
        allocated_minor: i128,
        target_minor: i64,
    },
    ArithmeticOverflow,
}

impl fmt::Display for SettlementAllocationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyAllocationSet => {
                f.write_str("settlement allocation requires at least one line")
            }
            Self::NilIdentifier(field) => write!(f, "{field} must not be nil"),
            Self::BlankExternalReference => {
                f.write_str("observation external_reference must not be blank")
            }
            Self::NonPositiveAmount(field) => write!(f, "{field} must be strictly positive"),
            Self::TenantMismatch => f.write_str("tenant_id mismatch across allocation inputs"),
            Self::ModeMismatch => f.write_str("mode mismatch across allocation inputs"),
            Self::CurrencyMismatch => f.write_str("currency mismatch across allocation inputs"),
            Self::DuplicateLineId(id) => write!(f, "duplicate expected_line_id: {id}"),
            Self::LinePairingCountMismatch { expected, actual } => {
                write!(f, "expected {expected} pairings, got {actual}")
            }
            Self::UnknownOrUnpairedLine(id) => write!(f, "unknown or unpaired line: {id}"),
            Self::ObservationMismatch => {
                f.write_str("pairing observation_id does not match target observation")
            }
            Self::LineAmountMismatch {
                expected_minor,
                actual_minor,
            } => write!(
                f,
                "allocated_amount ({actual_minor}) must equal expected line amount ({expected_minor})"
            ),
            Self::TotalSumMismatch {
                allocated_minor,
                target_minor,
            } => write!(
                f,
                "sum of allocated amounts ({allocated_minor}) does not equal observation amount ({target_minor})"
            ),
            Self::ArithmeticOverflow => {
                f.write_str("settlement allocation sum exceeded bounded minor-unit range")
            }
        }
    }
}

impl std::error::Error for SettlementAllocationError {}

/// Validates an explicit 1:1 pairing between one expected batch line and one observation.
pub fn validate_one_to_one_allocation(
    scope: &TenantContext,
    line: &ExpectedBatchLine,
    observation: &SettlementObservation,
    pairing: &AllocationPairing,
) -> Result<ValidatedAllocationSummary, SettlementAllocationError> {
    validate_many_to_one_allocation(
        scope,
        std::slice::from_ref(line),
        observation,
        std::slice::from_ref(pairing),
    )
}

/// Validates an explicit N:1 sum-constrained pairing between N unique expected batch lines
/// and one observation using checked `i128` minor-unit summation and checked conversion.
pub fn validate_many_to_one_allocation(
    scope: &TenantContext,
    lines: &[ExpectedBatchLine],
    observation: &SettlementObservation,
    pairings: &[AllocationPairing],
) -> Result<ValidatedAllocationSummary, SettlementAllocationError> {
    if lines.is_empty() {
        return Err(SettlementAllocationError::EmptyAllocationSet);
    }
    if scope.tenant_id().as_uuid().is_nil() {
        return Err(SettlementAllocationError::NilIdentifier("scope.tenant_id"));
    }
    if observation.id.as_uuid().is_nil() {
        return Err(SettlementAllocationError::NilIdentifier("observation.id"));
    }
    if observation.tenant_id.as_uuid().is_nil() {
        return Err(SettlementAllocationError::NilIdentifier(
            "observation.tenant_id",
        ));
    }
    if observation.external_reference.trim().is_empty() {
        return Err(SettlementAllocationError::BlankExternalReference);
    }
    if observation.tenant_id != scope.tenant_id() {
        return Err(SettlementAllocationError::TenantMismatch);
    }
    if observation.mode != scope.mode() {
        return Err(SettlementAllocationError::ModeMismatch);
    }
    if observation.amount.amount_minor() <= 0 {
        return Err(SettlementAllocationError::NonPositiveAmount(
            "observation.amount",
        ));
    }
    if lines.len() != pairings.len() {
        return Err(SettlementAllocationError::LinePairingCountMismatch {
            expected: lines.len(),
            actual: pairings.len(),
        });
    }

    let expected_currency = observation.amount.currency();
    let mut line_map: BTreeMap<SettlementBatchLineId, &ExpectedBatchLine> = BTreeMap::new();
    for line in lines {
        if line.id.as_uuid().is_nil() {
            return Err(SettlementAllocationError::NilIdentifier("line.id"));
        }
        if line.tenant_id.as_uuid().is_nil() {
            return Err(SettlementAllocationError::NilIdentifier("line.tenant_id"));
        }
        if line.tenant_id != scope.tenant_id() {
            return Err(SettlementAllocationError::TenantMismatch);
        }
        if line.mode != scope.mode() {
            return Err(SettlementAllocationError::ModeMismatch);
        }
        if line.amount.currency() != expected_currency {
            return Err(SettlementAllocationError::CurrencyMismatch);
        }
        if line.amount.amount_minor() <= 0 {
            return Err(SettlementAllocationError::NonPositiveAmount("line.amount"));
        }
        if line_map.insert(line.id, line).is_some() {
            return Err(SettlementAllocationError::DuplicateLineId(line.id));
        }
    }

    let mut seen_pairings: BTreeSet<SettlementBatchLineId> = BTreeSet::new();
    let mut sum_minor: i128 = 0;

    for pairing in pairings {
        if pairing.expected_line_id.as_uuid().is_nil() {
            return Err(SettlementAllocationError::NilIdentifier(
                "pairing.expected_line_id",
            ));
        }
        if pairing.observation_id.as_uuid().is_nil() {
            return Err(SettlementAllocationError::NilIdentifier(
                "pairing.observation_id",
            ));
        }
        if pairing.observation_id != observation.id {
            return Err(SettlementAllocationError::ObservationMismatch);
        }
        if !seen_pairings.insert(pairing.expected_line_id) {
            return Err(SettlementAllocationError::DuplicateLineId(
                pairing.expected_line_id,
            ));
        }
        let line = line_map.get(&pairing.expected_line_id).ok_or(
            SettlementAllocationError::UnknownOrUnpairedLine(pairing.expected_line_id),
        )?;
        if pairing.allocated_amount.currency() != expected_currency {
            return Err(SettlementAllocationError::CurrencyMismatch);
        }
        if pairing.allocated_amount.amount_minor() <= 0 {
            return Err(SettlementAllocationError::NonPositiveAmount(
                "pairing.allocated_amount",
            ));
        }
        if pairing.allocated_amount.amount_minor() != line.amount.amount_minor() {
            return Err(SettlementAllocationError::LineAmountMismatch {
                expected_minor: line.amount.amount_minor(),
                actual_minor: pairing.allocated_amount.amount_minor(),
            });
        }
        sum_minor = sum_minor
            .checked_add(i128::from(pairing.allocated_amount.amount_minor()))
            .ok_or(SettlementAllocationError::ArithmeticOverflow)?;
    }

    if sum_minor > i128::from(MAX_MONEY_MINOR) {
        return Err(SettlementAllocationError::ArithmeticOverflow);
    }
    let total_i64 =
        i64::try_from(sum_minor).map_err(|_| SettlementAllocationError::ArithmeticOverflow)?;
    if total_i64 != observation.amount.amount_minor() {
        return Err(SettlementAllocationError::TotalSumMismatch {
            allocated_minor: sum_minor,
            target_minor: observation.amount.amount_minor(),
        });
    }
    let total_allocated = Money::new(total_i64, expected_currency)
        .map_err(|_| SettlementAllocationError::ArithmeticOverflow)?;

    Ok(ValidatedAllocationSummary {
        tenant_id: scope.tenant_id(),
        mode: scope.mode(),
        observation_id: observation.id,
        observation_kind: observation.kind,
        line_count: lines.len(),
        total_allocated,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Currency;

    fn tenant(b: u8) -> TenantId {
        TenantId::from_bytes([b; 16])
    }

    fn line_id(b: u8) -> SettlementBatchLineId {
        SettlementBatchLineId::from_bytes([b; 16])
    }

    fn obs_id(b: u8) -> SettlementObservationId {
        SettlementObservationId::from_bytes([b; 16])
    }

    fn inr(minor: i64) -> Money {
        Money::new(minor, Currency::Inr).expect("money")
    }

    #[test]
    fn one_to_one_and_many_to_one_allocations_succeed() {
        let t = tenant(0x11);
        let scope = TenantContext::new(t, EnvironmentMode::Test);

        let l1 = ExpectedBatchLine {
            id: line_id(0x01),
            tenant_id: t,
            mode: EnvironmentMode::Test,
            amount: inr(15_000),
        };
        let obs1 = SettlementObservation {
            id: obs_id(0xa1),
            tenant_id: t,
            mode: EnvironmentMode::Test,
            kind: SettlementObservationKind::ProviderReported,
            external_reference: "prov_batch_1".to_owned(),
            amount: inr(15_000),
        };
        let p1 = AllocationPairing {
            expected_line_id: l1.id,
            observation_id: obs1.id,
            allocated_amount: inr(15_000),
        };
        let s1 = validate_one_to_one_allocation(&scope, &l1, &obs1, &p1).expect("1:1");
        assert_eq!(s1.line_count, 1);
        assert_eq!(s1.total_allocated, inr(15_000));
        assert_eq!(
            s1.observation_kind,
            SettlementObservationKind::ProviderReported
        );

        let l2 = ExpectedBatchLine {
            id: line_id(0x02),
            tenant_id: t,
            mode: EnvironmentMode::Test,
            amount: inr(25_000),
        };
        let obs_bank = SettlementObservation {
            id: obs_id(0xb2),
            tenant_id: t,
            mode: EnvironmentMode::Test,
            kind: SettlementObservationKind::ActualBankCredit,
            external_reference: "utr_bank_40000".to_owned(),
            amount: inr(40_000),
        };
        let p2_a = AllocationPairing {
            expected_line_id: l1.id,
            observation_id: obs_bank.id,
            allocated_amount: inr(15_000),
        };
        let p2_b = AllocationPairing {
            expected_line_id: l2.id,
            observation_id: obs_bank.id,
            allocated_amount: inr(25_000),
        };
        let s2 = validate_many_to_one_allocation(&scope, &[l1, l2], &obs_bank, &[p2_a, p2_b])
            .expect("N:1");
        assert_eq!(s2.line_count, 2);
        assert_eq!(s2.total_allocated, inr(40_000));
        assert_eq!(
            s2.observation_kind,
            SettlementObservationKind::ActualBankCredit
        );
    }

    #[test]
    fn rejects_scope_duplicate_sum_overflow_and_nil_violations() {
        let t = tenant(0x11);
        let scope = TenantContext::new(t, EnvironmentMode::Test);

        let l1 = ExpectedBatchLine {
            id: line_id(0x01),
            tenant_id: t,
            mode: EnvironmentMode::Test,
            amount: inr(10_000),
        };
        let l2 = ExpectedBatchLine {
            id: line_id(0x02),
            tenant_id: t,
            mode: EnvironmentMode::Test,
            amount: inr(20_000),
        };
        let obs = SettlementObservation {
            id: obs_id(0xa1),
            tenant_id: t,
            mode: EnvironmentMode::Test,
            kind: SettlementObservationKind::ActualBankCredit,
            external_reference: "utr_1".to_owned(),
            amount: inr(30_000),
        };

        // Sum mismatch
        let bad_obs = SettlementObservation {
            amount: inr(29_999),
            ..obs.clone()
        };
        assert_eq!(
            validate_many_to_one_allocation(
                &scope,
                &[l1.clone(), l2.clone()],
                &bad_obs,
                &[
                    AllocationPairing {
                        expected_line_id: l1.id,
                        observation_id: bad_obs.id,
                        allocated_amount: inr(10_000),
                    },
                    AllocationPairing {
                        expected_line_id: l2.id,
                        observation_id: bad_obs.id,
                        allocated_amount: inr(20_000),
                    },
                ],
            ),
            Err(SettlementAllocationError::TotalSumMismatch {
                allocated_minor: 30_000,
                target_minor: 29_999,
            })
        );

        // Duplicate line ID in pairings
        assert_eq!(
            validate_many_to_one_allocation(
                &scope,
                &[l1.clone(), l2.clone()],
                &obs,
                &[
                    AllocationPairing {
                        expected_line_id: l1.id,
                        observation_id: obs.id,
                        allocated_amount: inr(10_000),
                    },
                    AllocationPairing {
                        expected_line_id: l1.id,
                        observation_id: obs.id,
                        allocated_amount: inr(10_000),
                    },
                ],
            ),
            Err(SettlementAllocationError::DuplicateLineId(l1.id))
        );

        // Tenant mismatch & mode mismatch (line.mode and observation.mode independently)
        let other_scope = TenantContext::new(tenant(0x22), EnvironmentMode::Test);
        assert_eq!(
            validate_one_to_one_allocation(
                &other_scope,
                &l1,
                &obs,
                &AllocationPairing {
                    expected_line_id: l1.id,
                    observation_id: obs.id,
                    allocated_amount: inr(10_000),
                },
            ),
            Err(SettlementAllocationError::TenantMismatch)
        );
        let live_line = ExpectedBatchLine {
            mode: EnvironmentMode::Live,
            ..l1.clone()
        };
        assert_eq!(
            validate_one_to_one_allocation(
                &scope,
                &live_line,
                &obs,
                &AllocationPairing {
                    expected_line_id: live_line.id,
                    observation_id: obs.id,
                    allocated_amount: inr(10_000),
                },
            ),
            Err(SettlementAllocationError::ModeMismatch)
        );
        let live_obs = SettlementObservation {
            mode: EnvironmentMode::Live,
            ..obs.clone()
        };
        assert_eq!(
            validate_one_to_one_allocation(
                &scope,
                &l1,
                &live_obs,
                &AllocationPairing {
                    expected_line_id: l1.id,
                    observation_id: live_obs.id,
                    allocated_amount: inr(10_000),
                },
            ),
            Err(SettlementAllocationError::ModeMismatch)
        );

        // Wrong observation_id on pairing
        assert_eq!(
            validate_one_to_one_allocation(
                &scope,
                &l1,
                &obs,
                &AllocationPairing {
                    expected_line_id: l1.id,
                    observation_id: obs_id(0xee),
                    allocated_amount: inr(10_000),
                },
            ),
            Err(SettlementAllocationError::ObservationMismatch)
        );

        // Per-line amount mismatch even when aggregate sum equals observation amount (30_000)
        assert_eq!(
            validate_many_to_one_allocation(
                &scope,
                &[l1.clone(), l2.clone()],
                &obs,
                &[
                    AllocationPairing {
                        expected_line_id: l1.id,
                        observation_id: obs.id,
                        allocated_amount: inr(15_000),
                    },
                    AllocationPairing {
                        expected_line_id: l2.id,
                        observation_id: obs.id,
                        allocated_amount: inr(15_000),
                    },
                ],
            ),
            Err(SettlementAllocationError::LineAmountMismatch {
                expected_minor: 10_000,
                actual_minor: 15_000,
            })
        );

        // Empty, count mismatch, unknown line, duplicate line in lines, and zero-amount rejections
        assert_eq!(
            validate_many_to_one_allocation(&scope, &[], &obs, &[]),
            Err(SettlementAllocationError::EmptyAllocationSet)
        );
        assert_eq!(
            validate_many_to_one_allocation(
                &scope,
                &[l1.clone(), l2.clone()],
                &obs,
                &[AllocationPairing {
                    expected_line_id: l1.id,
                    observation_id: obs.id,
                    allocated_amount: inr(10_000),
                }],
            ),
            Err(SettlementAllocationError::LinePairingCountMismatch {
                expected: 2,
                actual: 1,
            })
        );
        assert_eq!(
            validate_one_to_one_allocation(
                &scope,
                &l1,
                &obs,
                &AllocationPairing {
                    expected_line_id: line_id(0x77),
                    observation_id: obs.id,
                    allocated_amount: inr(10_000),
                },
            ),
            Err(SettlementAllocationError::UnknownOrUnpairedLine(line_id(
                0x77
            )))
        );
        assert_eq!(
            validate_many_to_one_allocation(
                &scope,
                &[l1.clone(), l1.clone()],
                &obs,
                &[
                    AllocationPairing {
                        expected_line_id: l1.id,
                        observation_id: obs.id,
                        allocated_amount: inr(10_000),
                    },
                    AllocationPairing {
                        expected_line_id: l2.id,
                        observation_id: obs.id,
                        allocated_amount: inr(20_000),
                    },
                ],
            ),
            Err(SettlementAllocationError::DuplicateLineId(l1.id))
        );
        assert_eq!(
            validate_one_to_one_allocation(
                &scope,
                &ExpectedBatchLine {
                    amount: inr(0),
                    ..l1.clone()
                },
                &obs,
                &AllocationPairing {
                    expected_line_id: l1.id,
                    observation_id: obs.id,
                    allocated_amount: inr(0),
                },
            ),
            Err(SettlementAllocationError::NonPositiveAmount("line.amount"))
        );
        assert_eq!(
            validate_one_to_one_allocation(
                &scope,
                &l1,
                &SettlementObservation {
                    amount: inr(0),
                    ..obs.clone()
                },
                &AllocationPairing {
                    expected_line_id: l1.id,
                    observation_id: obs.id,
                    allocated_amount: inr(10_000),
                },
            ),
            Err(SettlementAllocationError::NonPositiveAmount(
                "observation.amount"
            ))
        );
        assert_eq!(
            validate_one_to_one_allocation(
                &scope,
                &l1,
                &obs,
                &AllocationPairing {
                    expected_line_id: l1.id,
                    observation_id: obs.id,
                    allocated_amount: inr(0),
                },
            ),
            Err(SettlementAllocationError::NonPositiveAmount(
                "pairing.allocated_amount"
            ))
        );

        // Nil ID & blank external_reference
        let nil_line = ExpectedBatchLine {
            id: SettlementBatchLineId::from_bytes([0; 16]),
            ..l1.clone()
        };
        assert_eq!(
            validate_one_to_one_allocation(
                &scope,
                &nil_line,
                &obs,
                &AllocationPairing {
                    expected_line_id: nil_line.id,
                    observation_id: obs.id,
                    allocated_amount: inr(10_000),
                },
            ),
            Err(SettlementAllocationError::NilIdentifier("line.id"))
        );

        let blank_obs = SettlementObservation {
            external_reference: "   ".to_owned(),
            ..obs.clone()
        };
        assert_eq!(
            validate_one_to_one_allocation(
                &scope,
                &l1,
                &blank_obs,
                &AllocationPairing {
                    expected_line_id: l1.id,
                    observation_id: blank_obs.id,
                    allocated_amount: inr(10_000),
                },
            ),
            Err(SettlementAllocationError::BlankExternalReference)
        );

        // Overflow check on N:1 sum > MAX_MONEY_MINOR
        let max_line_1 = ExpectedBatchLine {
            id: line_id(0x03),
            tenant_id: t,
            mode: EnvironmentMode::Test,
            amount: inr(MAX_MONEY_MINOR),
        };
        let max_line_2 = ExpectedBatchLine {
            id: line_id(0x04),
            tenant_id: t,
            mode: EnvironmentMode::Test,
            amount: inr(1),
        };
        let max_obs = SettlementObservation {
            amount: inr(MAX_MONEY_MINOR),
            ..obs
        };
        assert_eq!(
            validate_many_to_one_allocation(
                &scope,
                &[max_line_1.clone(), max_line_2.clone()],
                &max_obs,
                &[
                    AllocationPairing {
                        expected_line_id: max_line_1.id,
                        observation_id: max_obs.id,
                        allocated_amount: inr(MAX_MONEY_MINOR),
                    },
                    AllocationPairing {
                        expected_line_id: max_line_2.id,
                        observation_id: max_obs.id,
                        allocated_amount: inr(1),
                    },
                ],
            ),
            Err(SettlementAllocationError::ArithmeticOverflow)
        );
    }
}
