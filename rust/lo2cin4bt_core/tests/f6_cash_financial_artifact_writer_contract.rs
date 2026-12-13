use lo2cin4bt_core::cash_financial_artifact_writer as writer;

use arrow_array::{Array, StringArray, UInt64Array};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use writer::{CashArtifactProvenance, CashFinancialArtifactWriter, CashFinancialEventRow, ColumnSpec, WriterConfig, WriterError, CASH_FINANCIAL_EVENT_COLUMNS, CASH_FINANCIAL_EVENTS_SCHEMA, ROW_GROUP_MAX_BYTES, ROW_GROUP_MAX_ROWS};

static NEXT_ROOT: AtomicUsize = AtomicUsize::new(0);

fn provenance() -> CashArtifactProvenance {
    CashArtifactProvenance {
        model_key: "model-v1".into(),
        input_key: "input-sha256".into(),
        window_key: "window-1".into(),
        seed_key: "seed-7".into(),
        build_key: "build-abc".into(),
        account_scope: "account-usd".into(),
        cost_scope: "fees-v1".into(),
        reservation_scope: "reserve-v1".into(),
    }
}

fn config(expected_financial_count: u64) -> WriterConfig {
    let root = std::env::temp_dir().join(format!("lo2cin4bt-f6-writer-{}-{}", std::process::id(), NEXT_ROOT.fetch_add(1, Ordering::Relaxed)));
    WriterConfig {
        run_id: "run-writer-red".into(),
        candidate_id: "candidate-1".into(),
        stage_root: root.join("attempt-stage"),
        final_root: root.join("published"),
        page_cap: ROW_GROUP_MAX_ROWS,
        byte_cap: ROW_GROUP_MAX_BYTES,
        provenance: provenance(),
        expected_financial_digest: "digest-1".into(),
        expected_financial_count,
    }
}

fn row(id: &str, order: u64) -> CashFinancialEventRow {
    CashFinancialEventRow {
        stable_event_id: id.into(),
        event_order: order,
        fill_id: Some(format!("fill-{id}")),
        event_kind: "fill".into(),
        effective_time_decimal: "1700000000000000001".into(),
        sequence_decimal: order.to_string(),
    canonical_payload: r#"{"price_decimal":"100.01","fee_decimal":"1.00"}"#.into(),
    }
}

#[test]
fn schema_requires_index_and_exact_decimal_payload_columns() {
    assert_eq!(CASH_FINANCIAL_EVENTS_SCHEMA, "cash_financial_events.v1");
    assert!(CASH_FINANCIAL_EVENT_COLUMNS.contains(&ColumnSpec { name: "stable_event_id", logical_type: "utf8", required: true }));
    assert!(CASH_FINANCIAL_EVENT_COLUMNS.contains(&ColumnSpec { name: "event_order", logical_type: "uint64", required: true }));
    assert!(CASH_FINANCIAL_EVENT_COLUMNS.contains(&ColumnSpec { name: "fill_id", logical_type: "utf8", required: false }));
    assert!(CASH_FINANCIAL_EVENT_COLUMNS.contains(&ColumnSpec { name: "event_kind", logical_type: "utf8", required: true }));
    assert!(CASH_FINANCIAL_EVENT_COLUMNS.contains(&ColumnSpec { name: "effective_time_decimal", logical_type: "utf8_decimal", required: true }));
    assert!(CASH_FINANCIAL_EVENT_COLUMNS.contains(&ColumnSpec { name: "sequence_decimal", logical_type: "utf8_decimal", required: true }));
    assert!(CASH_FINANCIAL_EVENT_COLUMNS.contains(&ColumnSpec { name: "canonical_payload", logical_type: "utf8", required: true }));
    assert!(!CASH_FINANCIAL_EVENT_COLUMNS.iter().any(|column| column.name == "json_payload"));
    assert!(row("event-1", 1).encoded_bytes() > 0);
}

#[test]
fn page_and_bytes_caps_are_bounded_by_existing_writer_limits() {
    let mut too_many = config(0);
    too_many.page_cap = ROW_GROUP_MAX_ROWS + 1;
    assert!(matches!(CashFinancialArtifactWriter::open(too_many), Err(WriterError::InvalidPageCap { requested }) if requested == ROW_GROUP_MAX_ROWS + 1));
    let mut too_large = config(0);
    too_large.byte_cap = ROW_GROUP_MAX_BYTES + 1;
    assert!(matches!(CashFinancialArtifactWriter::open(too_large), Err(WriterError::InvalidByteCap)));
}

#[test]
fn full_writer_streams_bounded_batches_and_publishes_manifest() {
    let mut writer = CashFinancialArtifactWriter::open(config(2)).unwrap();
    writer.append_batch(&[row("event-1", 1)]).expect("production writer must consume first bounded batch");
    writer.append_batch(&[row("event-2", 2)]).expect("production writer must consume next bounded batch");
    assert_eq!(writer.in_memory_row_count(), 2);
    assert!(writer.in_memory_row_count() <= ROW_GROUP_MAX_ROWS as usize);
    assert_eq!(writer.rows_written(), 2);
    assert!(writer.bytes_written() > 0);
    let manifest = writer.finish().expect("production writer must publish after digest/count verification");
    assert_eq!(manifest.schema_version, CASH_FINANCIAL_EVENTS_SCHEMA);
    assert_eq!(manifest.financial_event_count, 2);
    assert_ne!(manifest.financial_digest, manifest.artifact_file_sha256);
    assert_eq!(manifest.artifact_file_sha256.len(), 64);
    assert!(manifest.detail_available);
    assert!(manifest.artifact_path.is_file());
    assert!(manifest.published_root.is_dir());
    let persisted_manifest = serde_json::from_slice::<serde_json::Value>(
        &fs::read(manifest.published_root.join("cash_financial_events.v1.manifest.json")).unwrap(),
    )
    .unwrap();
    let manifest_artifact_path = std::path::PathBuf::from(
        persisted_manifest["artifact_path"].as_str().unwrap(),
    );
    assert_eq!(manifest_artifact_path, std::path::Path::new("cash_financial_events.v1.parquet"));
    let resolved = manifest.published_root.join(&manifest_artifact_path);
    assert_eq!(resolved, manifest.artifact_path);
    assert!(resolved.is_file());
    assert!(!manifest.published_root.join("diagnostic.txt").exists());
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&manifest.artifact_path).unwrap()).unwrap().build().unwrap();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), 2);
    let batch = &batches[0];
    assert_eq!(batch.schema().field_with_name("canonical_payload").unwrap().data_type(), &arrow_schema::DataType::Utf8);
    assert_eq!(batch.schema().field_with_name("event_order").unwrap().data_type(), &arrow_schema::DataType::UInt64);
    let payload = batch.column_by_name("canonical_payload").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(payload.value(0), row("event-1", 1).canonical_payload);
    let orders = batch.column_by_name("event_order").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
    assert_eq!(orders.value(0), 1);
    let file_hash = Sha256::digest(fs::read(&manifest.artifact_path).unwrap());
    let file_hash = file_hash.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    assert_eq!(manifest.artifact_file_sha256, file_hash);
}

#[test]
fn pending_bytes_are_bounded_across_many_small_pages() {
    let byte_cap = 200;
    let mut bounded = config(3);
    bounded.byte_cap = byte_cap;
    let mut writer = CashFinancialArtifactWriter::open(bounded).unwrap();
    writer.append_batch(&[row("event-1", 1)]).expect("first small page must be accepted");
    writer.append_batch(&[row("event-2", 2)]).expect("second small page must be accepted");
    writer.append_batch(&[row("event-3", 3)]).expect("third small page must be accepted");
    assert!(writer.in_memory_byte_count() <= byte_cap, "pending bytes must not accumulate across pages");
    writer.finish().expect("bounded pending rows must still publish");
}

#[test]
fn individually_oversize_row_is_rejected_before_pending_mutation() {
    let mut bounded = config(1);
    bounded.byte_cap = 50;
    let mut writer = CashFinancialArtifactWriter::open(bounded).unwrap();
    assert!(matches!(writer.append_batch(&[row("event-1", 1)]), Err(WriterError::BatchTooLarge { rows: 1, bytes }) if bytes == row("event-1", 1).encoded_bytes()));
    assert_eq!(writer.rows_written(), 0);
    assert_eq!(writer.in_memory_row_count(), 0);
    assert_eq!(writer.in_memory_byte_count(), 0);
}

#[test]
fn cancellation_keeps_previous_published_artifact_and_reports_typed_cancel() {
    let mut writer = CashFinancialArtifactWriter::open(config(1)).unwrap();
    writer.append_batch(&[row("event-1", 1)]).expect("stage one batch before cancellation");
    let stage_root = writer.stage_root().to_path_buf();
    let final_root = writer.final_root().to_path_buf();
    writer.cancel();
    assert_eq!(writer.finish(), Err(WriterError::Cancelled));
    assert!(stage_root.is_dir());
    assert!(stage_root.join("diagnostic.txt").is_file());
    assert!(!final_root.exists());
}

#[test]
fn final_collision_preserves_previous_published_artifact() {
    let config = config(0);
    fs::create_dir_all(&config.final_root).unwrap();
    let old = config.final_root.join("old-published.marker");
    fs::write(&old, b"old").unwrap();
    assert!(matches!(CashFinancialArtifactWriter::open(config), Err(WriterError::FinalCollision)));
    assert_eq!(fs::read(old).unwrap(), b"old");
}

#[test]
fn byte_cap_and_order_errors_leave_stage_for_diagnostics() {
    let mut small_config = config(1);
    small_config.byte_cap = row("event-1", 1).encoded_bytes() - 1;
    let mut writer = CashFinancialArtifactWriter::open(small_config).unwrap();
    let stage_root = writer.stage_root().to_path_buf();
    assert!(matches!(writer.append_batch(&[row("event-1", 1)]), Err(WriterError::BatchTooLarge { .. })));
    assert!(stage_root.is_dir());

    let mut order_writer = CashFinancialArtifactWriter::open(config(2)).unwrap();
    order_writer.append_batch(&[row("event-1", 1)]).unwrap();
    assert_eq!(order_writer.append_batch(&[row("event-3", 3)]), Err(WriterError::RowOrder { expected: 2, actual: 3 }));
}

#[test]
fn same_financial_digest_is_preserved_across_two_staged_outputs() {
    let rows = [row("event-1", 1), row("event-2", 2)];
    let mut first = CashFinancialArtifactWriter::open(config(2)).unwrap();
    let mut second = CashFinancialArtifactWriter::open(config(2)).unwrap();
    first.append_batch(&rows).unwrap();
    second.append_batch(&rows).unwrap();
    let first_manifest = first.finish().unwrap();
    let second_manifest = second.finish().unwrap();
    assert_eq!(first_manifest.financial_digest, second_manifest.financial_digest);
    assert_eq!(first_manifest.artifact_file_sha256, second_manifest.artifact_file_sha256);
}
