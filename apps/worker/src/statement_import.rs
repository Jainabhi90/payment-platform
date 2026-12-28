//! Bounded CSV & JSON statement-import validation, SHA-256 deduplication, and
//! quarantine foundation (`IMP-01` – `IMP-06`, sandbox `Test`-mode only).
//!
//! Performs streaming/bounded parsing without financial ledger posting or external I/O.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read};

use domain::{Currency, EnvironmentMode, Money, TenantContext};
use serde::Deserialize;
use sha2::{Digest, Sha256};

pub const MAX_IMPORT_BYTES: usize = 1_048_576;
pub const MAX_IMPORT_RECORDS: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementFormat {
    Csv,
    JsonLines,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementRowKind {
    Credit,
    Debit,
    Settlement,
}

impl StatementRowKind {
    fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "credit" => Some(Self::Credit),
            "debit" => Some(Self::Debit),
            "settlement" => Some(Self::Settlement),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Credit => "credit",
            Self::Debit => "debit",
            Self::Settlement => "settlement",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementImportLimits {
    pub max_bytes: usize,
    pub max_records: usize,
}

impl Default for StatementImportLimits {
    fn default() -> Self {
        Self {
            max_bytes: MAX_IMPORT_BYTES,
            max_records: MAX_IMPORT_RECORDS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImportRejection {
    TestModeRequired,
    InvalidLimits,
    ByteLimitExceeded { max_bytes: usize },
    RecordLimitExceeded { max_records: usize },
    MalformedHeader(String),
    Io(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedStatementRow {
    pub row_number: usize,
    pub external_ref: String,
    pub kind: StatementRowKind,
    pub amount: Money,
    pub occurred_at_rfc3339: String,
    pub row_sha256: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicateStatementRow {
    pub row_number: usize,
    pub external_ref: String,
    pub row_sha256: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantinedStatementRow {
    pub row_number: usize,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementImportReport {
    pub total_rows: usize,
    pub accepted: Vec<ValidatedStatementRow>,
    pub duplicates: Vec<DuplicateStatementRow>,
    pub quarantined: Vec<QuarantinedStatementRow>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStatementRow {
    external_ref: String,
    mode: String,
    kind: String,
    amount_minor: String,
    currency: String,
    occurred_at_rfc3339: String,
}

/// Parses and validates a bounded CSV or JSONL statement stream in `Test` mode,
/// separating accepted rows, SHA-256 duplicates, and quarantined malformed rows.
pub fn parse_bounded_statement_stream<R: Read>(
    ctx: &TenantContext,
    format: StatementFormat,
    limits: &StatementImportLimits,
    seen_hashes: &BTreeSet<[u8; 32]>,
    reader: R,
) -> Result<StatementImportReport, ImportRejection> {
    if ctx.mode() != EnvironmentMode::Test {
        return Err(ImportRejection::TestModeRequired);
    }
    if limits.max_bytes == 0
        || limits.max_bytes > MAX_IMPORT_BYTES
        || limits.max_records == 0
        || limits.max_records > MAX_IMPORT_RECORDS
    {
        return Err(ImportRejection::InvalidLimits);
    }

    // Read up to max_bytes + 1 so exceeding the cap fails closed without buffering unbounded input.
    let mut bounded = reader.take((limits.max_bytes + 1) as u64);
    let mut buf = Vec::new();
    bounded
        .read_to_end(&mut buf)
        .map_err(|e| ImportRejection::Io(e.to_string()))?;
    if buf.len() > limits.max_bytes {
        return Err(ImportRejection::ByteLimitExceeded {
            max_bytes: limits.max_bytes,
        });
    }

    let mut report = StatementImportReport {
        total_rows: 0,
        accepted: Vec::new(),
        duplicates: Vec::new(),
        quarantined: Vec::new(),
    };
    let mut batch_hashes: BTreeSet<[u8; 32]> = BTreeSet::new();

    match format {
        StatementFormat::Csv => {
            let mut rdr = csv::ReaderBuilder::new()
                .has_headers(true)
                .flexible(false)
                .from_reader(buf.as_slice());

            let headers = rdr
                .headers()
                .map_err(|e| ImportRejection::MalformedHeader(e.to_string()))?
                .clone();
            let expected_headers = [
                "external_ref",
                "mode",
                "kind",
                "amount_minor",
                "currency",
                "occurred_at_rfc3339",
            ];
            let actual_headers: Vec<&str> = headers.iter().collect();
            if actual_headers != expected_headers {
                return Err(ImportRejection::MalformedHeader(format!(
                    "expected CSV headers {expected_headers:?}, got {actual_headers:?}"
                )));
            }

            for (idx, result) in rdr.records().enumerate() {
                let row_number = idx + 1;
                if row_number > limits.max_records {
                    return Err(ImportRejection::RecordLimitExceeded {
                        max_records: limits.max_records,
                    });
                }
                report.total_rows += 1;
                match result {
                    Err(e) => report.quarantined.push(QuarantinedStatementRow {
                        row_number,
                        reason: format!("csv parse error: {e}"),
                    }),
                    Ok(rec) => {
                        let raw = RawStatementRow {
                            external_ref: rec.get(0).unwrap_or_default().to_owned(),
                            mode: rec.get(1).unwrap_or_default().to_owned(),
                            kind: rec.get(2).unwrap_or_default().to_owned(),
                            amount_minor: rec.get(3).unwrap_or_default().to_owned(),
                            currency: rec.get(4).unwrap_or_default().to_owned(),
                            occurred_at_rfc3339: rec.get(5).unwrap_or_default().to_owned(),
                        };
                        classify_row(
                            ctx,
                            row_number,
                            raw,
                            seen_hashes,
                            &mut batch_hashes,
                            &mut report,
                        );
                    }
                }
            }
        }
        StatementFormat::JsonLines => {
            let lines = BufReader::new(buf.as_slice()).lines();
            let mut row_number = 0usize;
            for line_res in lines {
                let line = line_res.map_err(|e| ImportRejection::Io(e.to_string()))?;
                if line.trim().is_empty() {
                    continue;
                }
                row_number += 1;
                if row_number > limits.max_records {
                    return Err(ImportRejection::RecordLimitExceeded {
                        max_records: limits.max_records,
                    });
                }
                report.total_rows += 1;
                match serde_json::from_str::<RawStatementRow>(&line) {
                    Err(e) => report.quarantined.push(QuarantinedStatementRow {
                        row_number,
                        reason: format!("json parse error: {e}"),
                    }),
                    Ok(raw) => {
                        classify_row(
                            ctx,
                            row_number,
                            raw,
                            seen_hashes,
                            &mut batch_hashes,
                            &mut report,
                        );
                    }
                }
            }
        }
    }

    Ok(report)
}

fn classify_row(
    ctx: &TenantContext,
    row_number: usize,
    raw: RawStatementRow,
    seen_hashes: &BTreeSet<[u8; 32]>,
    batch_hashes: &mut BTreeSet<[u8; 32]>,
    report: &mut StatementImportReport,
) {
    let ext_ref = raw.external_ref.trim();
    if ext_ref.is_empty() {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "external_ref must not be blank".to_owned(),
        });
        return;
    }
    if raw.mode.trim() != "test" {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: format!("non-test mode '{}' quarantined", raw.mode.trim()),
        });
        return;
    }
    let Some(kind) = StatementRowKind::parse(&raw.kind) else {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: format!("unsupported kind '{}'", raw.kind.trim()),
        });
        return;
    };
    if raw.currency.trim() != "INR" {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: format!("unsupported currency '{}'", raw.currency.trim()),
        });
        return;
    }
    let Ok(amount) = Money::from_digit_str(raw.amount_minor.trim(), Currency::Inr) else {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "invalid amount_minor".to_owned(),
        });
        return;
    };
    if amount.is_zero() {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "amount_minor must be positive".to_owned(),
        });
        return;
    }
    let occurred = raw.occurred_at_rfc3339.trim();
    if occurred.is_empty() {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "occurred_at_rfc3339 must not be blank".to_owned(),
        });
        return;
    }

    let mut hasher = Sha256::new();
    hasher.update(ctx.tenant_id().to_string().as_bytes());
    hasher.update(b"|test|");
    hasher.update(ext_ref.as_bytes());
    hasher.update(b"|");
    hasher.update(kind.as_str().as_bytes());
    hasher.update(b"|");
    hasher.update(amount.to_digit_string().as_bytes());
    hasher.update(b"|INR|");
    hasher.update(occurred.as_bytes());
    let row_sha256: [u8; 32] = hasher.finalize().into();

    if seen_hashes.contains(&row_sha256) || !batch_hashes.insert(row_sha256) {
        report.duplicates.push(DuplicateStatementRow {
            row_number,
            external_ref: ext_ref.to_owned(),
            row_sha256,
        });
        return;
    }

    report.accepted.push(ValidatedStatementRow {
        row_number,
        external_ref: ext_ref.to_owned(),
        kind,
        amount,
        occurred_at_rfc3339: occurred.to_owned(),
        row_sha256,
    });
}
