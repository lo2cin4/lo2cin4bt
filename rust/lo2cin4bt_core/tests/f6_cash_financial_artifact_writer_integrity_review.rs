use lo2cin4bt_core::{cash_event_sink, cash_financial_artifact_writer as writer};

use cash_event_sink::{CanonicalContext, CashEventSink, CashFinancialEventV1, FullEventRow, RetentionMode};
use std::path::PathBuf;
use tempfile::tempdir;
use writer::{append_sink_full_page, CashArtifactProvenance, CashFinancialArtifactWriter, SinkFullEventRow, WriterConfig, ROW_GROUP_MAX_BYTES, ROW_GROUP_MAX_ROWS};

fn context() -> CanonicalContext {
    CanonicalContext { model_key: "model-integrity-v1".into(), source_key: "source-integrity-v1".into(), currency_key: "USD".into(), cost_policy_key: "fees-v1".into(), reservation_policy_key: "reserve-v1".into(), account_state_key: "account-v1".into(), scales_key: "money2-price2-qty0".into() }
}

fn event(id: &str, sequence: u64, fee: &str) -> CashFinancialEventV1 {
    CashFinancialEventV1 { corporate_action: None, instrument: None, stock_borrow: None, idle_cash_interest: None, cash_budget_limit_atoms: None, order_metadata: None,  schema: cash_event_sink::CANONICAL_SCHEMA.into(), scope_key: "integrity".into(), domain_key: format!("integrity:event:{id}"), event_id: id.into(), effective_time_decimal: (sequence * 10).to_string(), sequence_decimal: sequence.to_string(), event_kind: "fill".into(), side: "Buy".into(), quantity_decimal: "1".into(), price_decimal: "10001".into(), fee_decimal: fee.into(), fill_id: Some(format!("fill-{id}")), order_id: None }
}

fn sink_with_events(root: &std::path::Path, events: &[CashFinancialEventV1]) -> CashEventSink {
    let mut sink = CashEventSink::open_with_context(root.join("events.sqlite"), RetentionMode::Full, context()).unwrap();
    for event in events { sink.append(event.clone()).unwrap(); }
    sink
}

fn adapter_row(row: &FullEventRow) -> SinkFullEventRow {
    SinkFullEventRow { cursor: row.cursor, event_id: row.event_id.clone(), sequence_decimal: row.sequence_decimal.clone(), canonical_payload: row.canonical_payload.clone() }
}

fn writer_config(root: PathBuf, count: u64, digest: String) -> WriterConfig {
    WriterConfig { run_id: "integrity-review".into(), candidate_id: "candidate-1".into(), stage_root: root.join("stage"), final_root: root.join("published"), page_cap: ROW_GROUP_MAX_ROWS, byte_cap: ROW_GROUP_MAX_BYTES, provenance: CashArtifactProvenance { model_key: "model-integrity-v1".into(), input_key: "input-integrity-v1".into(), window_key: "window-integrity-v1".into(), seed_key: "seed-integrity-v1".into(), build_key: "build-integrity-v1".into(), account_scope: "account-v1".into(), cost_scope: "fees-v1".into(), reservation_scope: "reserve-v1".into() }, expected_financial_digest: digest, expected_financial_count: count }
}

#[test]
fn canonical_financial_payload_mutation_cannot_publish_under_original_digest() {
    let original_root = tempdir().unwrap();
    let original = sink_with_events(original_root.path(), &[event("event-1", 1, "1")]);
    let original_snapshot = original.snapshot();
    let original_row = original.stream_full(0, 1).unwrap().remove(0);
    let modified_root = tempdir().unwrap();
    let modified = sink_with_events(modified_root.path(), &[event("event-1", 1, "9")]);
    let modified_row = modified.stream_full(0, 1).unwrap().remove(0);
    assert_eq!(modified_row.event_id, original_row.event_id);
    assert_eq!(modified_row.sequence_decimal, original_row.sequence_decimal);
    let output_root = tempdir().unwrap();
    let mut writer = CashFinancialArtifactWriter::open(writer_config(output_root.path().to_path_buf(), 1, original_snapshot.ordered_digest)).unwrap();
    let canonical_context = context();
    let result = append_sink_full_page(&mut writer, &[adapter_row(&modified_row)], 0, &canonical_context);
    assert!(result.is_ok(), "a fully canonical payload is accepted by the adapter before final digest binding");
    assert!(writer.finish().is_err(), "a rejected source payload must not publish an artifact");
}

#[test]
fn rejected_adapter_page_poisons_attempt_before_alternate_page_can_publish() {
    let source_root = tempdir().unwrap();
    let source = sink_with_events(source_root.path(), &[event("event-1", 1, "1"), event("event-2", 2, "1")]);
    let snapshot = source.snapshot();
    let first = source.stream_full(0, 1).unwrap();
    let second = source.stream_full(first[0].cursor, 1).unwrap();
    let mut invalid = adapter_row(&second[0]);
    invalid.sequence_decimal = "999".into();
    let output_root = tempdir().unwrap();
    let mut writer = CashFinancialArtifactWriter::open(writer_config(output_root.path().to_path_buf(), 2, snapshot.ordered_digest)).unwrap();
    let canonical_context = context();
    let first_cursor = append_sink_full_page(&mut writer, &[adapter_row(&first[0])], 0, &canonical_context).unwrap();
    assert!(append_sink_full_page(&mut writer, &[invalid], first_cursor, &canonical_context).is_err());
    assert!(append_sink_full_page(&mut writer, &[adapter_row(&second[0])], first_cursor, &canonical_context).is_err());
    assert!(writer.finish().is_err(), "source integrity failure must poison the attempt");
}
