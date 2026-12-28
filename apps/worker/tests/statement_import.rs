//! Focused tests for bounded CSV & JSONL statement import (`IMP-01` – `IMP-06`).

use std::collections::BTreeSet;

use domain::{EnvironmentMode, TenantContext, TenantId};
use worker::{
    ImportRejection, StatementFormat, StatementImportLimits, StatementRowKind,
    parse_bounded_statement_stream,
};

fn test_ctx() -> TenantContext {
    TenantContext::new(TenantId::from_bytes([0x21; 16]), EnvironmentMode::Test)
}

#[test]
fn csv_statement_import_validates_dedups_and_quarantines() {
    let ctx = test_ctx();
    let limits = StatementImportLimits::default();
    let csv_data = "\
external_ref,mode,kind,amount_minor,currency,occurred_at_rfc3339
ref_1,test,credit,15000,INR,2026-12-28T00:00:00Z
ref_1,test,credit,15000,INR,2026-12-28T00:00:00Z
ref_live,live,credit,15000,INR,2026-12-28T00:00:00Z
ref_zero,test,debit,0,INR,2026-12-28T00:00:00Z
ref_2,test,settlement,25000,INR,2026-12-28T00:01:00Z
";
    let report = parse_bounded_statement_stream(
        &ctx,
        StatementFormat::Csv,
        &limits,
        &BTreeSet::new(),
        csv_data.as_bytes(),
    )
    .expect("csv import");

    assert_eq!(report.total_rows, 5);
    assert_eq!(report.accepted.len(), 2);
    assert_eq!(report.accepted[0].kind, StatementRowKind::Credit);
    assert_eq!(report.accepted[1].kind, StatementRowKind::Settlement);
    assert_eq!(report.duplicates.len(), 1);
    assert_eq!(report.quarantined.len(), 2);

    // Re-importing with prior seen_hashes detects all accepted rows as duplicates.
    let seen: BTreeSet<[u8; 32]> = report.accepted.iter().map(|r| r.row_sha256).collect();
    let replay = parse_bounded_statement_stream(
        &ctx,
        StatementFormat::Csv,
        &limits,
        &seen,
        csv_data.as_bytes(),
    )
    .expect("replay");
    assert_eq!(replay.accepted.len(), 0);
    assert_eq!(replay.duplicates.len(), 3);
}

#[test]
fn jsonl_statement_import_enforces_strict_schema_and_bounds() {
    let ctx = test_ctx();
    let limits = StatementImportLimits {
        max_bytes: 512,
        max_records: 3,
    };
    let jsonl = concat!(
        r#"{"external_ref":"j1","mode":"test","kind":"credit","amount_minor":"1000","currency":"INR","occurred_at_rfc3339":"2026-12-28T00:00:00Z"}"#,
        "\n",
        r#"{"external_ref":"j_extra","mode":"test","kind":"credit","amount_minor":"1000","currency":"INR","occurred_at_rfc3339":"2026-12-28T00:00:00Z","extra":1}"#,
        "\n",
        r#"{"external_ref":"j2","mode":"test","kind":"debit","amount_minor":"500","currency":"INR","occurred_at_rfc3339":"2026-12-28T00:02:00Z"}"#,
        "\n"
    );

    let report = parse_bounded_statement_stream(
        &ctx,
        StatementFormat::JsonLines,
        &limits,
        &BTreeSet::new(),
        jsonl.as_bytes(),
    )
    .expect("jsonl import");
    assert_eq!(report.total_rows, 3);
    assert_eq!(report.accepted.len(), 2);
    assert_eq!(report.quarantined.len(), 1);

    // Live context rejected fail-closed.
    let live_ctx = TenantContext::new(TenantId::from_bytes([0x21; 16]), EnvironmentMode::Live);
    assert_eq!(
        parse_bounded_statement_stream(
            &live_ctx,
            StatementFormat::JsonLines,
            &limits,
            &BTreeSet::new(),
            jsonl.as_bytes(),
        ),
        Err(ImportRejection::TestModeRequired)
    );

    // Byte limit exceeded rejected fail-closed.
    let tiny_limits = StatementImportLimits {
        max_bytes: 32,
        max_records: 10,
    };
    assert_eq!(
        parse_bounded_statement_stream(
            &ctx,
            StatementFormat::JsonLines,
            &tiny_limits,
            &BTreeSet::new(),
            jsonl.as_bytes(),
        ),
        Err(ImportRejection::ByteLimitExceeded { max_bytes: 32 })
    );

    // Record limit exceeded rejected fail-closed.
    let two_rec_limits = StatementImportLimits {
        max_bytes: 4096,
        max_records: 2,
    };
    assert_eq!(
        parse_bounded_statement_stream(
            &ctx,
            StatementFormat::JsonLines,
            &two_rec_limits,
            &BTreeSet::new(),
            jsonl.as_bytes(),
        ),
        Err(ImportRejection::RecordLimitExceeded { max_records: 2 })
    );
}
