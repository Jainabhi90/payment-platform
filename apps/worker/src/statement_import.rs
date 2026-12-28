//! Bounded CSV & JSONL statement-import validation, canonical SHA-256 deduplication, and
//! quarantine foundation (`IMP-01` – `IMP-06`, sandbox `Test`-mode only).
//!
//! **Scope Notice:** Buffers up to `max_bytes <= 1 MiB` in memory (not an unbounded streaming
//! parser) and checks caller-supplied `seen_hashes` in memory (durable DB batch dedup,
//! reconciliation matching, and financial ledger posting remain deferred).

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
    pub fn parse(raw: &str) -> Option<Self> {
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
    MalformedHeader,
    Io,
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
    pub reason: &'static str,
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

/// Validates a bounded (<= 1 MiB) CSV or JSONL statement payload in `Test` mode,
/// separating accepted rows, length-prefixed SHA-256 duplicates, and quarantined rows
/// without echoing untrusted input into quarantine reasons.
///
/// `row_number` preserves 1-based physical data record / line provenance.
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

    // Read up to max_bytes + 1 so exceeding the cap fails closed without unbounded buffering.
    let mut bounded = reader.take((limits.max_bytes + 1) as u64);
    let mut buf = Vec::new();
    bounded
        .read_to_end(&mut buf)
        .map_err(|_| ImportRejection::Io)?;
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
                .map_err(|_| ImportRejection::MalformedHeader)?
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
                return Err(ImportRejection::MalformedHeader);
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
                    Err(_) => report.quarantined.push(QuarantinedStatementRow {
                        row_number,
                        reason: "csv_parse_error",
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
            for (idx, line_res) in lines.enumerate() {
                let row_number = idx + 1;
                let line = line_res.map_err(|_| ImportRejection::Io)?;
                if line.trim().is_empty() {
                    continue;
                }
                if report.total_rows + 1 > limits.max_records {
                    return Err(ImportRejection::RecordLimitExceeded {
                        max_records: limits.max_records,
                    });
                }
                report.total_rows += 1;
                match serde_json::from_str::<RawStatementRow>(&line) {
                    Err(_) => report.quarantined.push(QuarantinedStatementRow {
                        row_number,
                        reason: "json_parse_error",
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
            reason: "blank_external_ref",
        });
        return;
    }
    if raw.mode.trim() != "test" {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "non_test_mode",
        });
        return;
    }
    let Some(kind) = StatementRowKind::parse(&raw.kind) else {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "unsupported_kind",
        });
        return;
    };
    if raw.currency.trim() != "INR" {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "unsupported_currency",
        });
        return;
    }
    let Ok(amount) = Money::from_digit_str(raw.amount_minor.trim(), Currency::Inr) else {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "invalid_amount_minor",
        });
        return;
    };
    if amount.is_zero() {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "non_positive_amount",
        });
        return;
    }
    let occurred = raw.occurred_at_rfc3339.trim();
    if !is_valid_rfc3339_timestamp(occurred) {
        report.quarantined.push(QuarantinedStatementRow {
            row_number,
            reason: "invalid_occurred_at_rfc3339",
        });
        return;
    }

    // Canonical length-prefixed SHA-256 computed lexically over trimmed field strings
    // (no semantic instant normalization across equivalent RFC 3339 offsets).
    let row_sha256 = compute_row_sha256(ctx, ext_ref, kind, amount, occurred);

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

/// Computes the canonical length-prefixed SHA-256 over a validated statement row
/// in `Test` mode (lexically over trimmed field strings).
pub fn compute_row_sha256(
    ctx: &TenantContext,
    external_ref: &str,
    kind: StatementRowKind,
    amount: Money,
    occurred_at_rfc3339: &str,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hash_len_prefixed(&mut hasher, ctx.tenant_id().to_string().as_bytes());
    hash_len_prefixed(&mut hasher, b"test");
    hash_len_prefixed(&mut hasher, external_ref.as_bytes());
    hash_len_prefixed(&mut hasher, kind.as_str().as_bytes());
    hash_len_prefixed(&mut hasher, amount.to_digit_string().as_bytes());
    hash_len_prefixed(&mut hasher, amount.currency().to_string().as_bytes());
    hash_len_prefixed(&mut hasher, occurred_at_rfc3339.as_bytes());
    hasher.finalize().into()
}

pub(crate) fn hash_len_prefixed(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

/// Validates the accepted second-resolution RFC 3339 subset:
/// `YYYY-MM-DDTHH:MM:SSZ` or `YYYY-MM-DDTHH:MM:SS[+-]HH:MM` (uppercase `T`/`Z`,
/// no fractional seconds, leap-year and calendrical bounds enforced).
/// Rejects non-ASCII input before any byte-index slicing.
pub fn is_valid_rfc3339_timestamp(s: &str) -> bool {
    if !s.is_ascii() {
        return false;
    }
    let b = s.as_bytes();
    if b.len() != 20 && b.len() != 25 {
        return false;
    }
    if b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[13] != b':' || b[16] != b':' {
        return false;
    }
    let digit_indices = [0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18];
    if digit_indices.iter().any(|&i| !b[i].is_ascii_digit()) {
        return false;
    }
    let Ok(year) = s[0..4].parse::<u32>() else {
        return false;
    };
    let Ok(month) = s[5..7].parse::<u32>() else {
        return false;
    };
    let Ok(day) = s[8..10].parse::<u32>() else {
        return false;
    };
    let Ok(hour) = s[11..13].parse::<u32>() else {
        return false;
    };
    let Ok(min) = s[14..16].parse::<u32>() else {
        return false;
    };
    let Ok(sec) = s[17..19].parse::<u32>() else {
        return false;
    };
    if !(1..=12).contains(&month) || hour > 23 || min > 59 || sec > 59 {
        return false;
    }
    let is_leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap => 29,
        2 => 28,
        _ => return false,
    };
    if !(1..=max_day).contains(&day) {
        return false;
    }
    if b.len() == 20 {
        return b[19] == b'Z';
    }
    if (b[19] != b'+' && b[19] != b'-')
        || b[22] != b':'
        || !b[20].is_ascii_digit()
        || !b[21].is_ascii_digit()
        || !b[23].is_ascii_digit()
        || !b[24].is_ascii_digit()
    {
        return false;
    }
    let Ok(off_h) = s[20..22].parse::<u32>() else {
        return false;
    };
    let Ok(off_m) = s[23..25].parse::<u32>() else {
        return false;
    };
    off_h <= 23 && off_m <= 59
}
