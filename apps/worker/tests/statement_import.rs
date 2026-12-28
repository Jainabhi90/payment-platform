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
fn csv_statement_import_validates_dedups_and_quarantines_without_echoing_untrusted_text() {
    let ctx = test_ctx();
    let limits = StatementImportLimits::default();
    let csv_data = "\
external_ref,mode,kind,amount_minor,currency,occurred_at_rfc3339
ref_1,test,credit,15000,INR,2026-12-28T00:00:00Z
ref_1,test,credit,15000,INR,2026-12-28T00:00:00Z
ref_live,live_untrusted_tag,credit,15000,INR,2026-12-28T00:00:00Z
ref_zero,test,debit,0,INR,2026-12-28T00:00:00Z
ref_bad_leap,test,credit,1000,INR,2026-02-29T00:00:00Z
ref_bad_month,test,credit,1000,INR,2026-13-01T00:00:00Z
ref_bad_utf8,test,credit,1000,INR,🎉🎉🎉🎉-12-28T00:00:00Z
ref_2,test,settlement,25000,INR,2024-02-29T23:59:59+05:30
";
    let report = parse_bounded_statement_stream(
        &ctx,
        StatementFormat::Csv,
        &limits,
        &BTreeSet::new(),
        csv_data.as_bytes(),
    )
    .expect("csv import");

    assert_eq!(report.total_rows, 8);
    assert_eq!(report.accepted.len(), 2);
    assert_eq!(report.accepted[0].kind, StatementRowKind::Credit);
    assert_eq!(report.accepted[0].row_number, 1);
    assert_eq!(report.accepted[1].kind, StatementRowKind::Settlement);
    assert_eq!(report.accepted[1].row_number, 8);
    assert_eq!(report.duplicates.len(), 1);
    assert_eq!(report.quarantined.len(), 5);
    assert_eq!(report.quarantined[0].reason, "non_test_mode");
    assert_eq!(report.quarantined[1].reason, "non_positive_amount");
    assert_eq!(report.quarantined[2].reason, "invalid_occurred_at_rfc3339");
    assert_eq!(report.quarantined[3].reason, "invalid_occurred_at_rfc3339");
    assert_eq!(report.quarantined[4].reason, "invalid_occurred_at_rfc3339");

    // Quarantine reasons must never echo untrusted statement content.
    for q in &report.quarantined {
        assert!(!q.reason.contains("live_untrusted_tag"));
        assert!(!q.reason.contains("2026-02-29"));
    }

    // Delimiter-ambiguity check: "a|credit" vs "a" must not collide in length-prefixed SHA-256.
    let delim_csv = "\
external_ref,mode,kind,amount_minor,currency,occurred_at_rfc3339
a|credit,test,credit,1000,INR,2026-12-28T00:00:00Z
a,test,credit,1000,INR,2026-12-28T00:00:00Z
";
    let delim_report = parse_bounded_statement_stream(
        &ctx,
        StatementFormat::Csv,
        &limits,
        &BTreeSet::new(),
        delim_csv.as_bytes(),
    )
    .expect("delim check");
    assert_eq!(delim_report.accepted.len(), 2);
    assert_ne!(
        delim_report.accepted[0].row_sha256,
        delim_report.accepted[1].row_sha256
    );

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
fn jsonl_statement_import_enforces_strict_schema_provenance_and_bounds() {
    let ctx = test_ctx();
    let limits = StatementImportLimits {
        max_bytes: 1024,
        max_records: 5,
    };
    let jsonl = concat!(
        r#"{"external_ref":"j1","mode":"test","kind":"credit","amount_minor":"1000","currency":"INR","occurred_at_rfc3339":"2026-12-28T00:00:00Z"}"#,
        "\n\n",
        r#"{"external_ref":"j_extra","mode":"test","kind":"credit","amount_minor":"1000","currency":"INR","occurred_at_rfc3339":"2026-12-28T00:00:00Z","extra":1}"#,
        "\n",
        r#"{"external_ref":"j2","mode":"test","kind":"debit","amount_minor":"500","currency":"INR","occurred_at_rfc3339":"2024-02-29T00:02:00Z"}"#,
        "\n",
        r#"{"external_ref":"j_utf8","mode":"test","kind":"debit","amount_minor":"500","currency":"INR","occurred_at_rfc3339":"2026-12-28T00:00:00🚀"}"#,
        "\n",
        r#"{"external_ref":"j_apr31","mode":"test","kind":"debit","amount_minor":"500","currency":"INR","occurred_at_rfc3339":"2026-04-31T00:00:00Z"}"#,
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
    assert_eq!(report.total_rows, 5);
    assert_eq!(report.accepted.len(), 2);
    // Physical line provenance preserves blank line #2.
    assert_eq!(report.accepted[0].row_number, 1);
    assert_eq!(report.quarantined.len(), 3);
    assert_eq!(report.quarantined[0].row_number, 3);
    assert_eq!(report.quarantined[0].reason, "json_parse_error");
    assert_eq!(report.accepted[1].row_number, 4);
    assert_eq!(report.quarantined[1].row_number, 5);
    assert_eq!(report.quarantined[1].reason, "invalid_occurred_at_rfc3339");
    assert_eq!(report.quarantined[2].row_number, 6);
    assert_eq!(report.quarantined[2].reason, "invalid_occurred_at_rfc3339");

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
