use lo2cin4bt_core::{cash_event_sink, cash_financial_artifact_writer as writer};

use arrow_array::{Array, StringArray, UInt64Array};
use cash_event_sink::{
    CanonicalContext, CashEventSink, CashFinancialEventV1, FullEventRow, RetentionMode,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::path::PathBuf;
use tempfile::tempdir;
use writer::{
    append_sink_full_page, CashArtifactProvenance, CashFinancialArtifactWriter,
    SinkFullEventRow, WriterConfig, ROW_GROUP_MAX_BYTES, ROW_GROUP_MAX_ROWS,
};

fn context() -> CanonicalContext {
    CanonicalContext {
        model_key: "model-v1".into(),
        source_key: "source-v1".into(),
        currency_key: "USD".into(),
        cost_policy_key: "fees-v1".into(),
        reservation_policy_key: "reserve-v1".into(),
        account_state_key: "account-v1".into(),
        scales_key: "money2-price2-qty0".into(),
    }
}

#[test]
fn summary_writer_preserves_verified_source_digest_without_parquet() {
    let (_source, sink) = fixture(RetentionMode::Full);
    let snapshot = sink.snapshot();
    let root = tempdir().unwrap();
    let mut writer = CashFinancialArtifactWriter::open_with_retention(
        writer_config(
            root.path().to_path_buf(),
            snapshot.count,
            snapshot.ordered_digest.clone(),
        ),
        true,
    )
    .unwrap();
    write_all_pages(&sink, &mut writer, 2);
    assert_eq!(writer.in_memory_row_count(), 0);
    let result = writer.finish_summary().unwrap();
    let manifest = &result["manifest"];
    assert_eq!(manifest["financial_event_count"], snapshot.count);
    assert_eq!(manifest["financial_digest"], snapshot.ordered_digest);
    assert_eq!(manifest["detail_available"], false);
    assert_eq!(manifest["row_count"], 0);
    assert!(manifest["artifact_path"].is_null());
    assert!(!root
        .path()
        .join("published/cash_financial_events.v1.parquet")
        .exists());
    assert_eq!(
        std::fs::read_dir(root.path().join("published"))
            .unwrap()
            .count(),
        1
    );
}

#[test]
fn summary_writer_rejects_count_digest_and_cancel_without_publishing() {
    let (_source, sink) = fixture(RetentionMode::Full);
    let snapshot = sink.snapshot();
    for failure in ["count", "digest", "cancel"] {
        let root = tempdir().unwrap();
        let count = if failure == "count" {
            snapshot.count + 1
        } else {
            snapshot.count
        };
        let digest = if failure == "digest" {
            "0".repeat(64)
        } else {
            snapshot.ordered_digest.clone()
        };
        let mut writer = CashFinancialArtifactWriter::open_with_retention(
            writer_config(root.path().to_path_buf(), count, digest),
            true,
        )
        .unwrap();
        write_all_pages(&sink, &mut writer, 2);
        if failure == "cancel" {
            writer.cancel();
        }
        assert!(writer.finish_summary().is_err());
        assert!(!root.path().join("published").exists());
    }
}

fn event(id: &str, sequence: u64) -> CashFinancialEventV1 {
    CashFinancialEventV1 { corporate_action: None, instrument: None, stock_borrow: None, idle_cash_interest: None, cash_budget_limit_atoms: None, order_metadata: None,
        schema: cash_event_sink::CANONICAL_SCHEMA.into(),
        scope_key: "scope".into(),
        domain_key: format!("scope:event:{id}"),
        event_id: id.into(),
        effective_time_decimal: (sequence * 10).to_string(),
        sequence_decimal: sequence.to_string(),
        event_kind: "fill".into(),
        side: "Buy".into(),
        quantity_decimal: "1".into(),
        price_decimal: "10001".into(),
        fee_decimal: "1".into(),
        fill_id: Some(format!("fill-{id}")),
        order_id: None,
    }
}

fn fixture(mode: RetentionMode) -> (tempfile::TempDir, CashEventSink) {
    let dir = tempdir().unwrap();
    let mut sink =
        CashEventSink::open_with_context(dir.path().join("events.sqlite"), mode, context())
            .unwrap();
    for sequence in [10u64, 30, 70, 120, 200] {
        sink.append(event(&format!("event-{sequence}"), sequence))
            .unwrap();
    }
    // Duplicate append is a no-op and must not create another streamed row.
    assert_eq!(
        sink.append(event("event-10", 10)).unwrap(),
        cash_event_sink::SinkOutcome::DuplicateNoop
    );
    (dir, sink)
}

fn adapter_rows(rows: &[FullEventRow]) -> Vec<SinkFullEventRow> {
    rows.iter()
        .map(|row| SinkFullEventRow {
            cursor: row.cursor,
            event_id: row.event_id.clone(),
            sequence_decimal: row.sequence_decimal.clone(),
            canonical_payload: row.canonical_payload.clone(),
        })
        .collect()
}

fn write_all_pages(
    sink: &CashEventSink,
    writer: &mut CashFinancialArtifactWriter,
    page_size: u32,
) -> u64 {
    let mut cursor = 0;
    loop {
        let page = sink.stream_full(cursor, page_size).unwrap();
        if page.is_empty() {
            return cursor;
        }
        cursor =
            append_sink_full_page(writer, &adapter_rows(&page), cursor, sink.context()).unwrap();
    }
}

fn writer_config(root: PathBuf, expected_count: u64, digest: String) -> WriterConfig {
    WriterConfig {
        run_id: "sink-writer-integration".into(),
        candidate_id: "candidate-1".into(),
        stage_root: root.join("stage"),
        final_root: root.join("published"),
        page_cap: ROW_GROUP_MAX_ROWS,
        byte_cap: ROW_GROUP_MAX_BYTES,
        provenance: CashArtifactProvenance {
            model_key: "model-v1".into(),
            input_key: "input-v1".into(),
            window_key: "window-v1".into(),
            seed_key: "seed-v1".into(),
            build_key: "build-v1".into(),
            account_scope: "account-v1".into(),
            cost_scope: "fees-v1".into(),
            reservation_scope: "reserve-v1".into(),
        },
        expected_financial_digest: digest,
        expected_financial_count: expected_count,
    }
}

#[test]
fn sink_cursor_is_paging_token_and_adapter_preserves_payload_and_sequence_order() {
    let (_dir, sink) = fixture(RetentionMode::Full);
    let first = sink.stream_full(0, 1).unwrap();
    let second = sink.stream_full(first[0].cursor, 1).unwrap();
    assert!(
        second[0].cursor > first[0].cursor + 1,
        "fill rows create a cursor gap; cursor is not a dense financial ordinal"
    );
    assert_eq!(first[0].sequence_decimal, "10");
    assert_eq!(second[0].sequence_decimal, "30");
    let root = tempdir().unwrap();
    let mut writer = CashFinancialArtifactWriter::open(writer_config(
        root.path().to_path_buf(),
        sink.snapshot().count,
        sink.snapshot().ordered_digest,
    ))
    .unwrap();
    let next =
        append_sink_full_page(&mut writer, &adapter_rows(&first), 0, sink.context()).unwrap();
    assert_eq!(next, first[0].cursor);
    assert_eq!(writer.rows_written(), 1);
}

#[test]
fn same_fixture_page_sizes_preserve_rows_and_file_hash() {
    let (_full_dir, sink) = fixture(RetentionMode::Full);
    let (_summary_dir, summary) = fixture(RetentionMode::Summary);
    let snapshot = sink.snapshot();
    assert_eq!(snapshot.count, summary.snapshot().count);
    assert_eq!(snapshot.ordered_digest, summary.snapshot().ordered_digest);
    let root_one = tempdir().unwrap();
    let root_two = tempdir().unwrap();
    let mut writer_one = CashFinancialArtifactWriter::open(writer_config(
        root_one.path().to_path_buf(),
        snapshot.count,
        snapshot.ordered_digest.clone(),
    ))
    .unwrap();
    let mut writer_two = CashFinancialArtifactWriter::open(writer_config(
        root_two.path().to_path_buf(),
        snapshot.count,
        snapshot.ordered_digest,
    ))
    .unwrap();
    write_all_pages(&sink, &mut writer_one, 1);
    write_all_pages(&sink, &mut writer_two, 2);
    let first_manifest = writer_one.finish().unwrap();
    let second_manifest = writer_two.finish().unwrap();
    assert_eq!(
        first_manifest.financial_digest,
        summary.snapshot().ordered_digest
    );
    assert_eq!(
        first_manifest.artifact_file_sha256,
        second_manifest.artifact_file_sha256
    );
    let reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&first_manifest.artifact_path).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    let batch = &batches[0];
    let orders = batch
        .column_by_name("event_order")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(
        (0..5).map(|index| orders.value(index)).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
    let sequences = batch
        .column_by_name("sequence_decimal")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        (0..5)
            .map(|index| sequences.value(index).to_string())
            .collect::<Vec<_>>(),
        vec!["10", "30", "70", "120", "200"]
    );
    let payload = batch
        .column_by_name("canonical_payload")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(payload
        .value(0)
        .as_bytes()
        .windows(b"10".len())
        .any(|window| window == b"10"));
    let file_hash = Sha256::digest(std::fs::read(&first_manifest.artifact_path).unwrap());
    assert_eq!(
        first_manifest.artifact_file_sha256,
        file_hash
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
}
