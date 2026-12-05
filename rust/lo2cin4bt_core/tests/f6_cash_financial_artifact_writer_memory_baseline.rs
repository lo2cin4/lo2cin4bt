use lo2cin4bt_core::{cash_event_sink, cash_financial_artifact_writer as writer};

use cash_event_sink::{CanonicalContext, CashEventSink, CashFinancialEventV1, RetentionMode};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::time::Instant;
use tempfile::tempdir;
use writer::{append_sink_full_page, CashArtifactProvenance, CashFinancialArtifactWriter, SinkFullEventRow, WriterConfig, ROW_GROUP_MAX_BYTES, ROW_GROUP_MAX_ROWS};

const PAGE_SIZE: u32 = 128;

fn context() -> CanonicalContext {
    CanonicalContext {
        model_key: "model-memory-baseline-v1".into(),
        source_key: "source-memory-baseline-v1".into(),
        currency_key: "USD".into(),
        cost_policy_key: "fees-v1".into(),
        reservation_policy_key: "reserve-v1".into(),
        account_state_key: "account-v1".into(),
        scales_key: "money2-price2-qty0".into(),
    }
}

fn event(sequence: u64) -> CashFinancialEventV1 {
    let id = format!("memory-event-{sequence}");
    CashFinancialEventV1 { corporate_action: None, instrument: None, stock_borrow: None, idle_cash_interest: None, cash_budget_limit_atoms: None, order_metadata: None,
        schema: cash_event_sink::CANONICAL_SCHEMA.into(),
        scope_key: "memory-baseline".into(),
        domain_key: format!("memory-baseline:event:{id}"),
        event_id: id.clone(),
        effective_time_decimal: (1_700_000_000_000_000_000u128 + u128::from(sequence)).to_string(),
        sequence_decimal: sequence.to_string(),
        event_kind: "fill".into(),
        side: "Buy".into(),
        quantity_decimal: "1".into(),
        price_decimal: "10001".into(),
        fee_decimal: "1".into(),
        fill_id: Some(format!("memory-fill-{sequence}")),
        order_id: None,
    }
}

fn writer_config(root: PathBuf, n: u64, digest: String) -> WriterConfig {
    WriterConfig {
        run_id: format!("memory-baseline-{n}"),
        candidate_id: "memory-candidate".into(),
        stage_root: root.join("stage"),
        final_root: root.join("published"),
        page_cap: ROW_GROUP_MAX_ROWS,
        byte_cap: ROW_GROUP_MAX_BYTES,
        provenance: CashArtifactProvenance {
            model_key: "model-memory-baseline-v1".into(),
            input_key: "input-memory-baseline-v1".into(),
            window_key: "window-memory-baseline-v1".into(),
            seed_key: "seed-memory-baseline-v1".into(),
            build_key: "build-memory-baseline-v1".into(),
            account_scope: "account-v1".into(),
            cost_scope: "fees-v1".into(),
            reservation_scope: "reserve-v1".into(),
        },
        expected_financial_digest: digest,
        expected_financial_count: n,
    }
}

#[test]
#[ignore = "requires env var F6_WRITER_N"]
fn writer_memory_baseline_n() {
    let n = std::env::var("F6_WRITER_N")
        .expect("F6_WRITER_N must be set to an explicit N")
        .parse::<u64>()
        .expect("F6_WRITER_N must be an integer");
    assert!(n > 0, "baseline N must be positive");
    let started = Instant::now();
    let sink_root = tempdir().unwrap();
    let mut sink = CashEventSink::open_with_context(sink_root.path().join("events.sqlite"), RetentionMode::Full, context()).unwrap();
    for sequence in 1..=n {
        sink.append(event(sequence)).unwrap();
    }
    let snapshot = sink.snapshot();
    assert_eq!(snapshot.count, n);
    let output_root = tempdir().unwrap();
    let mut writer = CashFinancialArtifactWriter::open(writer_config(output_root.path().to_path_buf(), n, snapshot.ordered_digest.clone())).unwrap();
    let mut cursor = 0u64;
    let mut pending_max_rows = 0usize;
    let mut pending_max_bytes = 0usize;
    loop {
        let page = sink.stream_full(cursor, PAGE_SIZE).unwrap();
        if page.is_empty() { break; }
        let adapter_rows = page.iter().map(|row| SinkFullEventRow { cursor: row.cursor, event_id: row.event_id.clone(), sequence_decimal: row.sequence_decimal.clone(), canonical_payload: row.canonical_payload.clone() }).collect::<Vec<_>>();
        cursor = append_sink_full_page(&mut writer, &adapter_rows, cursor, sink.context()).unwrap();
        pending_max_rows = pending_max_rows.max(writer.in_memory_row_count());
        pending_max_bytes = pending_max_bytes.max(writer.in_memory_byte_count());
    }
    let manifest = writer.finish().unwrap();
    let parquet_bytes = manifest.artifact_path.metadata().unwrap().len();
    // A memory benchmark must not reload the entire output while checking its hash.
    use std::io::Read;
    let mut artifact_file = std::fs::File::open(&manifest.artifact_path).unwrap();
    let mut digest = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = artifact_file.read(&mut buffer).unwrap();
        if count == 0 { break; }
        digest.update(&buffer[..count]);
    }
    let recomputed_file_hash = digest.finalize();
    let recomputed_file_hash = recomputed_file_hash.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    assert_eq!(manifest.artifact_file_sha256, recomputed_file_hash);
    assert_eq!(manifest.financial_event_count, n);
    assert_eq!(manifest.financial_digest, snapshot.ordered_digest);
    assert!(pending_max_rows <= ROW_GROUP_MAX_ROWS as usize);
    assert!(pending_max_bytes <= ROW_GROUP_MAX_BYTES);
    let runtime_json = serde_json::json!({
        "N": n,
        "page_size": PAGE_SIZE,
        "row_cap": ROW_GROUP_MAX_ROWS,
        "byte_cap": ROW_GROUP_MAX_BYTES,
        "rows_written": manifest.row_count,
        "pending_max_rows": pending_max_rows,
        "pending_max_bytes": pending_max_bytes,
        "financial_count": manifest.financial_event_count,
        "financial_digest": manifest.financial_digest,
        "parquet_file_sha256": manifest.artifact_file_sha256,
        "parquet_bytes": parquet_bytes,
        "elapsed_ms": started.elapsed().as_millis(),
    });
    println!("F6_MEMORY_BASELINE_JSON {}", runtime_json);
}
