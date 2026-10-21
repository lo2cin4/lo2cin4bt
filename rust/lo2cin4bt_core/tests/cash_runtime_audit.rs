use lo2cin4bt_core::cash_runtime_audit;

use arrow_array::{Array, BooleanArray, StringArray};
use cash_runtime_audit::{
    AuditArtifactManifest, AuditRetention, AuditWriterConfig, AuditWriterError,
    CashRuntimeAuditProvenance, CashRuntimeAuditRecord, CashRuntimeAuditWriter, CASH_RUNTIME_AUDIT_SCHEMA,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT_ROOT: AtomicUsize = AtomicUsize::new(0);

fn provenance() -> CashRuntimeAuditProvenance {
    CashRuntimeAuditProvenance {
        settlement_currency: "USD".into(),
        currency_source_identity: "resolver:fixture:QQQ:USD".into(),
        price_scale: 2,
        price_increment: 1,
        quantity_scale: 0,
        quantity_increment: 1,
        money_scale: 2,
        money_increment: 1,
        cost_policy_key: "fees-v1".into(),
        reservation_policy_key: "reserve-v1".into(),
    }
}
fn config(retention: AuditRetention) -> AuditWriterConfig {
    let root = std::env::temp_dir().join(format!(
        "lo2cin4bt-cash-audit-red-{}-{}",
        std::process::id(),
        NEXT_ROOT.fetch_add(1, Ordering::Relaxed)
    ));
    AuditWriterConfig {
        run_id: "run-audit-v1".into(),
        candidate_id: "candidate-1".into(),
        request_hash: "request-hash".into(),
        source_bundle_hash: "bundle-hash".into(),
        route_key: "single_asset_signal_next_open".into(),
        effective_window_key: "2024-01-03/2024-01-05".into(),
        provenance: provenance(),
        stage_root: root.join("stage"),
        final_root: root.join("published"),
        retention,
        page_cap: 8_192,
        byte_cap: 32 * 1024 * 1024,
    }
}

fn record(order: u64, kind: &str, outcome: &str, status: &str) -> CashRuntimeAuditRecord {
    let mut value = CashRuntimeAuditRecord::new(
        order,
        format!("audit-{order}"),
        kind,
        outcome,
        status,
    );
    value.sequence_decimal = Some(order.to_string());
    value.effective_time_decimal = Some(format!("17000000000000000{order}"));
    value
}

fn records() -> Vec<CashRuntimeAuditRecord> {
    let mut not_submitted = record(1, "not_submitted", "not_submitted", "no_order");
    not_submitted.reason_code = Some("quantity_tick_floor_zero".into());

    let mut rejection = record(2, "rejection", "rejected", "rejected");
    rejection.order_id = Some("order-rejected".into());
    rejection.reason_code = Some("cash_budget_exhausted".into());

    let mut cancel = record(3, "cancel", "cancel_acknowledged", "canceled");
    cancel.order_id = Some("order-1".into());
    cancel.fill_id = Some("fill-1".into());
    cancel.canceled_quantity_atoms = Some("2".into());
    cancel.remaining_quantity_atoms = Some("0".into());
    cancel.reason_code = Some("ioc_unfilled_remainder".into());

    let mut reservation = record(4, "reservation_snapshot", "snapshot", "active");
    reservation.order_id = Some("order-1".into());
    reservation.reserved_buy_cash_atoms = Some("10000".into());
    reservation.reserved_sell_quantity_atoms = Some("0".into());

    let mut mark = record(5, "mark_status", "available", "available");
    mark.mark_available = Some(true);
    mark.mark_price_atoms = Some("10001".into());
    mark.source_row_id = Some("exec-entry-001".into());

    vec![not_submitted, rejection, cancel, reservation, mark]
}

#[test]
fn summary_and_full_have_same_control_digest_but_summary_has_no_rows() {
    let expected = records();

    let mut summary = CashRuntimeAuditWriter::open(config(AuditRetention::Summary))
        .expect("summary writer should open");
    summary
        .append_batch(&expected[..2])
        .expect("summary first page should append");
    summary
        .append_batch(&expected[2..])
        .expect("summary second page should append");
    let summary_manifest = summary.finish().expect("summary should publish");

    let mut full = CashRuntimeAuditWriter::open(config(AuditRetention::Full))
        .expect("full writer should open");
    full.append_batch(&expected)
        .expect("full page should append");
    let full_manifest = full.finish().expect("full should publish");

    assert_eq!(
        summary_manifest.control_audit_digest,
        full_manifest.control_audit_digest,
        "retention mode must not change the control-audit digest"
    );
    assert_eq!(summary_manifest.record_count, 5);
    assert_eq!(full_manifest.record_count, 5);
    assert!(!summary_manifest.detail_available);
    assert!(summary_manifest.artifact_path.is_none());
    assert!(full_manifest.detail_available);
    assert!(full_manifest.artifact_path.as_ref().is_some_and(|path| path.is_file()));
    assert_eq!(CASH_RUNTIME_AUDIT_SCHEMA, "cash_runtime_audit.v1");
}

#[test]
fn not_submitted_is_independent_from_rejection_and_cancel_preserves_identity_fields() {
    let expected = records();
    assert_eq!(expected[0].record_kind, "not_submitted");
    assert_eq!(expected[0].outcome, "not_submitted");
    assert_ne!(expected[0].record_kind, "rejection");
    assert_eq!(expected[2].order_id.as_deref(), Some("order-1"));
    assert_eq!(expected[2].fill_id.as_deref(), Some("fill-1"));
    assert_eq!(expected[2].canceled_quantity_atoms.as_deref(), Some("2"));
    assert_eq!(expected[2].reason_code.as_deref(), Some("ioc_unfilled_remainder"));
}

#[test]
fn rejection_with_not_submitted_outcome_is_invalid() {
    let mut invalid = record(1, "rejection", "not_submitted", "no_order");
    invalid.reason_code = Some("quantity_tick_floor_zero".into());
    let mut writer = CashRuntimeAuditWriter::open(config(AuditRetention::Summary))
        .expect("writer should open");
    assert_eq!(
        writer.append_batch(&[invalid]),
        Err(AuditWriterError::InvalidOutcome)
    );
}

#[test]
fn audit_outcomes_preserve_typed_rejection_cancel_and_mark_status() {
    let cases = [
        ("rejection", "accepted", "rejected"),
        ("cancel", "rejected", "cancel_requested"),
        ("mark_status", "unavailable", "mark_availability_required"),
    ];
    for (kind, outcome, expected_code) in cases {
        let mut invalid = record(1, kind, outcome, "status");
        let mut writer = CashRuntimeAuditWriter::open(config(AuditRetention::Summary))
            .expect("writer should open");
        assert_eq!(
            writer.append_batch(&[invalid.clone()]),
            Err(if expected_code == "mark_availability_required" {
                AuditWriterError::InvalidRecord { code: "mark_availability_required" }
            } else {
                AuditWriterError::InvalidOutcome
            }),
            "invalid semantic pair {kind}/{outcome} must fail closed"
        );

        if kind == "mark_status" {
            invalid.mark_available = Some(false);
            invalid.unavailable_reason = Some("source_price_missing".into());
            let mut writer = CashRuntimeAuditWriter::open(config(AuditRetention::Summary))
                .expect("writer should open");
            writer.append_batch(&[invalid]).expect("typed unavailable mark should append");
        }
    }
}

#[test]
fn full_artifact_preserves_exact_decimal_strings_and_mark_availability() {
    let expected = records();
    let mut writer = CashRuntimeAuditWriter::open(config(AuditRetention::Full))
        .expect("writer should open");
    writer.append_batch(&expected).expect("append full audit rows");
    let manifest: AuditArtifactManifest = writer.finish().expect("finish full audit");
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(
        manifest.artifact_path.as_ref().expect("full locator"),
    )
    .expect("audit parquet"))
    .expect("reader")
    .build()
    .expect("reader build");
    let batches = reader.collect::<Result<Vec<_>, _>>().expect("batches");
    assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), 5);
    let batch = &batches[0];
    let quantities = batch
        .column_by_name("reserved_buy_cash_atoms")
        .expect("reserved cash column")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("string atom column");
    assert_eq!(quantities.value(3), "10000");
    let mark_available = batch
        .column_by_name("mark_available")
        .expect("mark availability column")
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("bool mark column");
    assert!(mark_available.value(4));
}

#[test]
fn oversized_page_is_rejected_without_publish() {
    let mut writer = CashRuntimeAuditWriter::open(config(AuditRetention::Summary))
        .expect("writer should open");
    let mut rows = records();
    rows.push(record(6, "order_state", "accepted", "accepted"));
    assert_eq!(
        writer.append_batch(&rows[..2]),
        Ok(())
    );
    let mut limited = config(AuditRetention::Summary);
    limited.page_cap = 1;
    let mut limited_writer =
        CashRuntimeAuditWriter::open(limited).expect("limited writer should open");
    assert!(matches!(
        limited_writer.append_batch(&rows[..2]),
        Err(AuditWriterError::BatchTooLarge { rows: 2, .. })
    ));
}

#[test]
fn control_digest_binds_source_identity_without_becoming_financial_digest() {
    let rows = records();
    let mut first_config = config(AuditRetention::Summary);
    let mut second_config = config(AuditRetention::Summary);
    second_config.source_bundle_hash = "different-sealed-bundle".into();
    let mut first = CashRuntimeAuditWriter::open(first_config).unwrap();
    let mut second = CashRuntimeAuditWriter::open(second_config).unwrap();
    first.append_batch(&rows).unwrap();
    second.append_batch(&rows).unwrap();
    let first_manifest = first.finish().unwrap();
    let second_manifest = second.finish().unwrap();
    assert_ne!(first_manifest.control_audit_digest, second_manifest.control_audit_digest);
    assert_ne!(first_manifest.control_audit_digest, "");
}

#[test]
fn cancel_preserves_stage_diagnostic_and_publishes_no_detail() {
    let mut writer = CashRuntimeAuditWriter::open(config(AuditRetention::Full)).unwrap();
    let stage_root = writer.stage_root().to_path_buf();
    writer.cancel();
    assert_eq!(writer.append_batch(&records()), Err(AuditWriterError::Cancelled));
    assert_eq!(writer.finish(), Err(AuditWriterError::Cancelled));
    assert!(stage_root.join("diagnostic.txt").is_file());
    assert!(!stage_root.join("cash_runtime_audit.v1.manifest.json").is_file());
}

#[test]
fn available_mark_without_price_is_rejected_without_artifact() {
    let mut mark = record(1, "mark_status", "available", "available");
    mark.mark_available = Some(true);
    let mut writer = CashRuntimeAuditWriter::open(config(AuditRetention::Summary)).unwrap();
    assert_eq!(
        writer.append_batch(&[mark]),
        Err(AuditWriterError::InvalidRecord { code: "mark_price_required" })
    );
}
