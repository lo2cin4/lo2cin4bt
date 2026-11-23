use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use lo2cin4bt_core::{
    materialize_execution_timeline_from_ingress, run_csv_market_data_ingress,
    run_csv_market_data_ingress_with_checkpoint, CsvMarketDataIngressInput,
    CsvMarketDataIngressResult, MarketDataIngressTimelineInput,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use serde_json::json;
use sha2::{Digest, Sha256};

const MAX_DECODED_BATCH_BYTES: usize = 64 * 1024 * 1024;

fn write_wide(path: &Path, rows: &[(&str, &str)], symbol_header: &str) {
    let body = rows
        .iter()
        .map(|(time, value)| format!("{time},{value}"))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(path, format!("Time,{symbol_header}\n{body}\n")).unwrap();
}

fn write_two_symbol_wide(path: &Path, symbols: (&str, &str)) {
    fs::write(
        path,
        format!(
            "Time,{},{}\n2024-03-08,1,11\n2024-03-11,2,12\n2024-07-03,3,13\n",
            symbols.0, symbols.1
        ),
    )
    .unwrap();
}

fn execution_input(temp: &tempfile::TempDir, batch_rows: usize) -> CsvMarketDataIngressInput {
    for (field, values) in [
        ("open", ["1", "2", "3"]),
        ("high", ["1.1", "2.1", "3.1"]),
        ("low", ["0.9", "1.9", "2.9"]),
        ("close", ["1.05", "2.05", "3.05"]),
        ("volume", ["10", "20", "30"]),
    ] {
        write_wide(
            &temp.path().join(format!("{field}.csv")),
            &[
                ("2024-03-08", values[0]),
                ("2024-03-11", values[1]),
                ("2024-07-03", values[2]),
            ],
            "AAA",
        );
    }
    let field_paths = ["open", "high", "low", "close", "volume"]
        .into_iter()
        .map(|field| {
            (
                field.to_string(),
                json!({
                    "path": temp.path().join(format!("{field}.csv")),
                    "format": "csv",
                    "time_column": "Time"
                }),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    serde_json::from_value(json!({
        "schema_version": "csv_market_data_ingress_request.v1",
        "connector_id": "csv_rust_v1",
        "stream_role": "execution",
        "mode": "wide_ohlcv",
        "source_identity": {
            "source_id": "execution_1d",
            "provider_id": "csv",
            "connector_id": "csv_rust_v1"
        },
        "symbols": ["AAA"],
        "field_paths": field_paths,
        "execution_stream": {
            "stream_id": "execution_1d",
            "role": "execution",
            "row_key_kind": "session_label",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "partial_final_bar_policy": "omit"
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close"
            }
        },
        "session_model": {
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular"
        },
        "session_window_authority": {
            "calendar_id": "XNYS",
            "rules_version": "fixture-2024-v1",
            "logical_rows_hash": "5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4",
            "table_path": Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/v230/cross-market-replay-v1/tables/session_windows_xnys.parquet")
        },
        "ingress_path": temp.path().join("execution-ingress.parquet"),
        "batch_rows": batch_rows,
        "max_decoded_batch_bytes": MAX_DECODED_BATCH_BYTES,
        "cancellation": {
            "token_id": "cancel-fixture",
            "checkpoint": "between_batches"
        }
    }))
    .unwrap()
}

fn timeline_input(
    ingress: &CsvMarketDataIngressResult,
    execution_stream: serde_json::Value,
    session_model: serde_json::Value,
) -> MarketDataIngressTimelineInput {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    serde_json::from_value(json!({
        "schema_version": "market_data_ingress_timeline_request.v1",
        "connector_id": "csv_rust_v1",
        "ingress_path": ingress.ingress_path,
        "ingress_artifact_hash": ingress.ingress_artifact_hash,
        "source_hash": ingress.source_hash,
        "execution_stream": execution_stream,
        "session_model": session_model,
        "session_window_authority": {
            "calendar_id": "XNYS",
            "rules_version": "fixture-2024-v1",
            "logical_rows_hash": "5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4",
            "table_path": repo_root.join("tests/fixtures/v230/cross-market-replay-v1/tables/session_windows_xnys.parquet")
        },
        "batch_rows": 2
    }))
    .unwrap()
}

fn ingress_path(input: &CsvMarketDataIngressInput) -> PathBuf {
    PathBuf::from(&input.ingress_path)
}

fn scratch_entries(temp: &tempfile::TempDir) -> Vec<String> {
    fs::read_dir(temp.path())
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(".csv-rust-ingress-"))
        .collect()
}

fn rewrite_first_symbol(path: &Path, replacement: &str) {
    let batches = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let rewritten_path = path.with_extension("rewritten.parquet");
    let mut writer = ArrowWriter::try_new(
        File::create(&rewritten_path).unwrap(),
        batches[0].schema(),
        None,
    )
    .unwrap();
    for (batch_index, batch) in batches.into_iter().enumerate() {
        if batch_index == 0 {
            let symbols = batch
                .column_by_name("symbol")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let rewritten_symbols = StringArray::from_iter_values((0..symbols.len()).map(|row| {
                if row == 0 {
                    replacement
                } else {
                    symbols.value(row)
                }
            }));
            let symbol_index = batch.schema().index_of("symbol").unwrap();
            let mut columns = batch.columns().to_vec();
            columns[symbol_index] = Arc::new(rewritten_symbols) as ArrayRef;
            writer
                .write(&RecordBatch::try_new(batch.schema(), columns).unwrap())
                .unwrap();
        } else {
            writer.write(&batch).unwrap();
        }
    }
    writer.close().unwrap();
    fs::rename(rewritten_path, path).unwrap();
}

fn sha256_path(path: &Path) -> String {
    let mut file = File::open(path).unwrap();
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    format!("{:x}", hasher.finalize())
}

#[test]
fn five_wide_files_emit_schema_valid_bounded_ingress_with_exact_progress() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp, 1);
    let output = ingress_path(&input);
    let result = run_csv_market_data_ingress(input).unwrap();

    assert_eq!(result.connector_id, "csv_rust_v1");
    assert_eq!(result.output_contract, "market_data_ingress_batch.v1");
    assert_eq!(result.transport, "arrow_record_batch");
    assert_eq!(result.ingress_path, output.to_string_lossy());
    assert_eq!(result.row_count, 3);
    assert_eq!(result.batch_count, 3);
    assert_eq!(result.peak_batch_rows, 1);
    assert!(result.peak_decoded_batch_bytes <= MAX_DECODED_BATCH_BYTES);
    assert!(output.is_file());
    assert!(scratch_entries(&temp).is_empty());

    for (sequence, batch) in result.batches.iter().enumerate() {
        assert_eq!(batch.schema_version, "market_data_ingress_batch.v1");
        assert_eq!(batch.contract_id, "lo2cin4bt.market_data_ingress_batch.v1");
        assert_eq!(batch.sequence, sequence);
        assert_eq!(batch.row_count, 1);
        assert_eq!(batch.progress.rows_completed, batch.row_count);
        assert_eq!(batch.progress.pages_completed, sequence + 1);
        assert_eq!(batch.progress.source_unit_ordinal, sequence + 1);
        assert_eq!(batch.progress.rows_completed_semantics, "batch_completed");
        assert_eq!(batch.cancellation.checkpoint, "between_batches");
        assert!(!batch.progress.through_timestamp.is_empty());
    }
    assert_eq!(
        result
            .batches
            .iter()
            .map(|batch| batch.source_hash.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        result.batch_count
    );

    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap())
        .unwrap()
        .with_batch_size(1)
        .build()
        .unwrap();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        3
    );
    assert!(batches.iter().all(|batch| batch.num_rows() <= 1));
    assert_eq!(
        batches[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        [
            "source_row_id",
            "execution_stream_id",
            "symbol",
            "session_label",
            "event_timestamp",
            "available_timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume",
        ]
    );
}

#[test]
fn csv_preserves_fractional_volume_in_shared_float64_execution_schema() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp, 3);
    write_wide(
        &temp.path().join("volume.csv"),
        &[
            ("2024-03-08", "0.125"),
            ("2024-03-11", "1.5"),
            ("2024-07-03", "2"),
        ],
        "AAA",
    );

    let result = run_csv_market_data_ingress(input).unwrap();
    let batch = ParquetRecordBatchReaderBuilder::try_new(File::open(&result.ingress_path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let volume = batch
        .column_by_name("volume")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("shared execution volume is float64");
    assert_eq!(volume.values(), &[0.125, 1.5, 2.0]);
}

#[test]
fn phase1_kernel_materializes_daily_xnys_timeline_value_for_value() {
    let temp = tempfile::tempdir().unwrap();
    let mut input = execution_input(&temp, 2);
    input.symbols = vec!["AAA".to_string(), "BBB".to_string()];
    for field in ["open", "high", "low", "close", "volume"] {
        write_two_symbol_wide(&temp.path().join(format!("{field}.csv")), ("AAA", "BBB"));
    }
    let ingress = run_csv_market_data_ingress(input).unwrap();
    let rows = ParquetRecordBatchReaderBuilder::try_new(File::open(&ingress.ingress_path).unwrap())
        .unwrap()
        .with_batch_size(2)
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let daily_events = rows
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("event_timestamp")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    let daily_available = rows
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("available_timestamp")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(daily_events, daily_available);
    assert_eq!(
        daily_events,
        vec![
            1_709_931_600_000_000_000,
            1_709_931_600_000_000_000,
            1_710_187_200_000_000_000,
            1_710_187_200_000_000_000,
            1_720_026_000_000_000_000,
            1_720_026_000_000_000_000,
        ]
    );
    let timeline = materialize_execution_timeline_from_ingress(timeline_input(
        &ingress,
        json!({
            "stream_id": "execution_1d",
            "role": "execution",
            "row_key_kind": "session_label",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "partial_final_bar_policy": "omit"
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close"
            }
        }),
        json!({
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular"
        }),
    ))
    .unwrap();

    assert_eq!(timeline.row_count, 3);
    assert_eq!(
        timeline.rows[0],
        json!({
            "external_execution_sequence": 0,
            "session_label": "2024-03-08",
            "bar_open_timestamp": "2024-03-08T14:30:00Z",
            "bar_close_timestamp": "2024-03-08T21:00:00Z",
            "available_timestamp": "2024-03-08T21:00:00Z"
        })
    );
    assert_eq!(
        timeline.rows[2],
        json!({
            "external_execution_sequence": 2,
            "session_label": "2024-07-03",
            "bar_open_timestamp": "2024-07-03T13:30:00Z",
            "bar_close_timestamp": "2024-07-03T17:00:00Z",
            "available_timestamp": "2024-07-03T17:00:00Z"
        })
    );
    assert_eq!(
        timeline.session_window_authority,
        json!({
            "calendar_id": "XNYS",
            "rules_version": "fixture-2024-v1",
            "logical_rows_hash": "5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4"
        })
    );
}

#[test]
fn phase1_kernel_materializes_intraday_dst_timeline_value_for_value() {
    let temp = tempfile::tempdir().unwrap();
    let mut input = execution_input(&temp, 2);
    input.symbols = vec!["AAA".to_string(), "BBB".to_string()];
    for field in ["open", "high", "low", "close", "volume"] {
        fs::write(
            temp.path().join(format!("{field}.csv")),
            "Time,AAA,BBB\n2024-03-11T13:30:00Z,1,11\n2024-03-11T13:31:00Z,2,12\n2024-03-11T13:32:00Z,3,13\n",
        )
        .unwrap();
    }
    input.execution_stream = serde_json::from_value(json!({
        "stream_id": "execution_1m",
        "role": "execution",
        "row_key_kind": "event_timestamp",
        "bar_spec": {
            "aggregation": "time",
            "step": 1,
            "unit": "minute",
            "price_type": "last",
            "partial_final_bar_policy": "omit"
        },
        "timestamp_semantics": {
            "timestamp_convention": "bar_open",
            "interval_boundary": "left_closed_right_open",
            "availability_policy": "bar_close"
        }
    }))
    .unwrap();
    let ingress = run_csv_market_data_ingress(input).unwrap();
    let rows = ParquetRecordBatchReaderBuilder::try_new(File::open(&ingress.ingress_path).unwrap())
        .unwrap()
        .with_batch_size(2)
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let intraday_event_available = rows
        .iter()
        .flat_map(|batch| {
            let event = batch
                .column_by_name("event_timestamp")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            let available = batch
                .column_by_name("available_timestamp")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            (0..batch.num_rows())
                .map(|row| (event.value(row), available.value(row)))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        intraday_event_available,
        vec![
            (1_710_163_800_000_000_000, 1_710_163_860_000_000_000),
            (1_710_163_800_000_000_000, 1_710_163_860_000_000_000),
            (1_710_163_860_000_000_000, 1_710_163_920_000_000_000),
            (1_710_163_860_000_000_000, 1_710_163_920_000_000_000),
            (1_710_163_920_000_000_000, 1_710_163_980_000_000_000),
            (1_710_163_920_000_000_000, 1_710_163_980_000_000_000),
        ]
    );
    let timeline = materialize_execution_timeline_from_ingress(timeline_input(
        &ingress,
        serde_json::to_value(&ingress.execution_stream).unwrap(),
        json!({
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular"
        }),
    ))
    .unwrap();

    assert_eq!(timeline.row_count, 3);
    assert_eq!(
        timeline.rows,
        vec![
            json!({
                "external_execution_sequence": 0,
                "session_label": "2024-03-11",
                "bar_open_timestamp": "2024-03-11T13:30:00Z",
                "bar_close_timestamp": "2024-03-11T13:31:00Z",
                "available_timestamp": "2024-03-11T13:31:00Z"
            }),
            json!({
                "external_execution_sequence": 1,
                "session_label": "2024-03-11",
                "bar_open_timestamp": "2024-03-11T13:31:00Z",
                "bar_close_timestamp": "2024-03-11T13:32:00Z",
                "available_timestamp": "2024-03-11T13:32:00Z"
            }),
            json!({
                "external_execution_sequence": 2,
                "session_label": "2024-03-11",
                "bar_open_timestamp": "2024-03-11T13:32:00Z",
                "bar_close_timestamp": "2024-03-11T13:33:00Z",
                "available_timestamp": "2024-03-11T13:33:00Z"
            }),
        ]
    );
}

#[test]
fn timeline_rejects_cross_symbol_bar_domain_mismatch() {
    let temp = tempfile::tempdir().unwrap();
    let mut input = execution_input(&temp, 2);
    input.symbols = vec!["AAA".to_string(), "BBB".to_string()];
    for field in ["open", "high", "low", "close", "volume"] {
        write_two_symbol_wide(&temp.path().join(format!("{field}.csv")), ("AAA", "BBB"));
    }
    let ingress = run_csv_market_data_ingress(input).unwrap();
    rewrite_first_symbol(Path::new(&ingress.ingress_path), "CCC");
    let mut timeline = timeline_input(
        &ingress,
        serde_json::to_value(&ingress.execution_stream).unwrap(),
        json!({
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular"
        }),
    );
    timeline.ingress_artifact_hash = sha256_path(Path::new(&ingress.ingress_path));

    assert_eq!(
        materialize_execution_timeline_from_ingress(timeline).unwrap_err(),
        "market_data_ingress_timeline_symbol_lifecycle_mismatch"
    );
}

#[test]
fn late_fifth_file_parse_failure_publishes_nothing_and_cleans_scratch() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp, 1);
    let output = ingress_path(&input);
    fs::write(
        temp.path().join("volume.csv"),
        "Time,AAA\n2024-03-08,10\n2024-03-11,20\n2024-07-03,30,EXTRA\n",
    )
    .unwrap();

    let error = run_csv_market_data_ingress(input).unwrap_err();
    assert!(error.to_string().contains("csv_parse_failed"));
    assert!(!output.exists());
    assert!(scratch_entries(&temp).is_empty());
}

#[test]
fn missing_or_mixed_source_fails_before_any_ingress_publish() {
    let temp = tempfile::tempdir().unwrap();
    let missing = execution_input(&temp, 2);
    let output = ingress_path(&missing);
    fs::remove_file(temp.path().join("volume.csv")).unwrap();
    assert!(run_csv_market_data_ingress(missing)
        .unwrap_err()
        .to_string()
        .contains("csv_source_unavailable"));
    assert!(!output.exists());
    assert!(scratch_entries(&temp).is_empty());

    let temp = tempfile::tempdir().unwrap();
    let mut mixed = execution_input(&temp, 2);
    mixed.field_paths.get_mut("volume").unwrap().format = "parquet".to_string();
    mixed.field_paths.get_mut("volume").unwrap().path = temp
        .path()
        .join("volume.parquet")
        .to_string_lossy()
        .into_owned();
    assert!(run_csv_market_data_ingress(mixed)
        .unwrap_err()
        .to_string()
        .contains("csv_mixed_source_format"));
}

#[test]
fn headers_symbols_row_keys_duplicates_and_order_must_reconcile_exactly() {
    type Scenario = (
        &'static str,
        Box<dyn Fn(&tempfile::TempDir, &mut CsvMarketDataIngressInput)>,
    );
    let scenarios: [Scenario; 6] = [
        (
            "csv_time_header_mismatch",
            Box::new(|temp, _input| {
                fs::write(
                    temp.path().join("volume.csv"),
                    "Timestamp,AAA\n2024-03-08,10\n2024-03-11,20\n2024-07-03,30\n",
                )
                .unwrap();
            }),
        ),
        (
            "csv_symbol_order_mismatch",
            Box::new(|temp, input| {
                input.symbols = vec!["AAA".to_string(), "BBB".to_string()];
                for field in ["open", "high", "low", "close", "volume"] {
                    write_two_symbol_wide(
                        &temp.path().join(format!("{field}.csv")),
                        ("AAA", "BBB"),
                    );
                }
                write_two_symbol_wide(&temp.path().join("volume.csv"), ("BBB", "AAA"));
            }),
        ),
        (
            "csv_symbol_set_mismatch",
            Box::new(|temp, input| {
                input.symbols = vec!["AAA".to_string(), "BBB".to_string()];
                for field in ["open", "high", "low", "close", "volume"] {
                    write_two_symbol_wide(
                        &temp.path().join(format!("{field}.csv")),
                        ("AAA", "BBB"),
                    );
                }
                write_two_symbol_wide(&temp.path().join("volume.csv"), ("AAA", "CCC"));
            }),
        ),
        (
            "csv_row_key_mismatch",
            Box::new(|temp, _input| {
                write_wide(
                    &temp.path().join("volume.csv"),
                    &[
                        ("2024-03-08", "10"),
                        ("2024-07-05", "20"),
                        ("2024-07-03", "30"),
                    ],
                    "AAA",
                );
            }),
        ),
        (
            "csv_duplicate_row_key",
            Box::new(|temp, _input| {
                for field in ["open", "high", "low", "close", "volume"] {
                    write_wide(
                        &temp.path().join(format!("{field}.csv")),
                        &[
                            ("2024-03-08", "1"),
                            ("2024-03-08", "2"),
                            ("2024-07-03", "3"),
                        ],
                        "AAA",
                    );
                }
            }),
        ),
        (
            "csv_out_of_order_row_key",
            Box::new(|temp, _input| {
                for field in ["open", "high", "low", "close", "volume"] {
                    write_wide(
                        &temp.path().join(format!("{field}.csv")),
                        &[
                            ("2024-03-11", "1"),
                            ("2024-03-08", "2"),
                            ("2024-07-03", "3"),
                        ],
                        "AAA",
                    );
                }
            }),
        ),
    ];

    for (expected, mutate) in scenarios {
        let temp = tempfile::tempdir().unwrap();
        let mut input = execution_input(&temp, 2);
        let output = ingress_path(&input);
        mutate(&temp, &mut input);
        let error = run_csv_market_data_ingress(input).unwrap_err();
        assert!(error.to_string().contains(expected), "{expected}: {error}");
        assert!(!output.exists());
        assert!(scratch_entries(&temp).is_empty());
    }
}

#[test]
fn cancellation_is_injectable_and_only_observed_between_batches() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp, 1);
    let output = ingress_path(&input);
    let mut checkpoints = Vec::new();
    let error = run_csv_market_data_ingress_with_checkpoint(input, |progress| {
        checkpoints.push((
            progress.pages_completed,
            progress.rows_completed,
            progress.source_unit_ordinal,
        ));
        progress.pages_completed == 2
    })
    .unwrap_err();

    assert!(error.to_string().contains("csv_canceled_between_batches"));
    assert_eq!(checkpoints, [(1, 1, 1), (2, 1, 2)]);
    assert!(!output.exists());
    assert!(scratch_entries(&temp).is_empty());
}

#[test]
fn decoded_batch_ceiling_is_mandatory_and_cannot_be_relaxed() {
    let temp = tempfile::tempdir().unwrap();
    let mut input = execution_input(&temp, 8_192);
    input.max_decoded_batch_bytes = MAX_DECODED_BATCH_BYTES + 1;
    let error = run_csv_market_data_ingress(input).unwrap_err();
    assert!(error
        .to_string()
        .contains("csv_decoded_batch_limit_invalid"));
}

#[test]
fn batch_rows_above_8192_is_rejected_before_source_decode() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp, 8_193);
    let output = ingress_path(&input);
    fs::remove_file(temp.path().join("volume.csv")).unwrap();
    let error = run_csv_market_data_ingress(input).unwrap_err();
    assert!(error.to_string().contains("csv_batch_rows_limit_exceeded"));
    assert!(!output.exists());
    assert!(scratch_entries(&temp).is_empty());
}

#[test]
fn actual_wide_decoded_bytes_over_64mib_fail_before_publish() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp, 1);
    let output = ingress_path(&input);
    let oversized_value = "1".repeat(MAX_DECODED_BATCH_BYTES + 1);
    fs::write(
        temp.path().join("volume.csv"),
        format!("Time,AAA\n2024-03-08,{oversized_value}\n"),
    )
    .unwrap();

    let error = run_csv_market_data_ingress(input).unwrap_err();
    assert!(error
        .to_string()
        .contains("csv_decoded_batch_limit_exceeded"));
    assert!(!output.exists());
    assert!(scratch_entries(&temp).is_empty());
}

#[test]
fn reference_mapping_and_availability_identity_are_explicit_and_preserved() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("reference.csv");
    fs::write(
        &source,
        "event_at,available_at,ticker,direction,source_day,row_id\n2024-01-02T06:30:00Z,2024-01-02T06:30:01Z,^KS11,-1,2024-01-02,ks11-1\n2024-01-03T06:30:00Z,2024-01-03T06:30:01Z,^KS11,1,2024-01-03,ks11-2\n",
    )
    .unwrap();
    let input: CsvMarketDataIngressInput = serde_json::from_value(json!({
        "schema_version": "csv_market_data_ingress_request.v1",
        "connector_id": "csv_rust_v1",
        "stream_role": "reference",
        "mode": "reference_table",
        "source_identity": {
            "source_id": "reference_market_direction",
            "provider_id": "csv",
            "connector_id": "csv_rust_v1"
        },
        "source_path": source,
        "reference": {
            "feature_id": "reference_market_direction",
            "source_calendar_id": "XKRX",
            "timezone": "Asia/Seoul",
            "columns": {
                "event_timestamp": "event_at",
                "available_timestamp": "available_at",
                "symbol": "ticker",
                "value": "direction",
                "source_session_label": "source_day",
                "source_row_id": "row_id"
            },
            "availability_identity": {
                "model": "explicit_column",
                "lag": "PT0S",
                "lag_semantics": "source_column",
                "identity_component": "available_at",
                "event_time_field": "event_timestamp",
                "available_time_field": "available_timestamp",
                "max_age": "P1D"
            }
        },
        "ingress_path": temp.path().join("reference-ingress.parquet"),
        "batch_rows": 1,
        "max_decoded_batch_bytes": MAX_DECODED_BATCH_BYTES,
        "cancellation": {
            "token_id": "cancel-reference",
            "checkpoint": "between_batches"
        }
    }))
    .unwrap();
    let result = run_csv_market_data_ingress(input).unwrap();
    assert_eq!(result.row_count, 2);
    assert_eq!(result.batch_count, 2);
    assert!(result.batches.iter().all(|batch| {
        let metadata = batch.reference_metadata.as_ref().unwrap();
        metadata.source.kind == "local_file"
            && metadata.availability_identity.model == "explicit_column"
            && metadata.availability_identity.max_age == "P1D"
            && batch.payload.kind == "scalar_reference_rows"
    }));

    let reader =
        ParquetRecordBatchReaderBuilder::try_new(File::open(&result.ingress_path).unwrap())
            .unwrap()
            .with_batch_size(1)
            .build()
            .unwrap();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(batches.len(), 2);
    assert_eq!(
        batches[0]
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        [
            "feature_id",
            "symbol",
            "value",
            "event_timestamp",
            "available_timestamp",
            "source_session_label",
            "source_row_id",
        ]
    );
    let expected = [
        (
            "reference_market_direction",
            "^KS11",
            -1.0,
            "2024-01-02T06:30:00Z",
            "2024-01-02T06:30:01Z",
            "2024-01-02",
            "ks11-1",
        ),
        (
            "reference_market_direction",
            "^KS11",
            1.0,
            "2024-01-03T06:30:00Z",
            "2024-01-03T06:30:01Z",
            "2024-01-03",
            "ks11-2",
        ),
    ];
    for (batch, expected) in batches.iter().zip(expected) {
        let string_value = |column: &str| {
            batch
                .column_by_name(column)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0)
        };
        assert_eq!(string_value("feature_id"), expected.0);
        assert_eq!(string_value("symbol"), expected.1);
        assert_eq!(
            batch
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            expected.2
        );
        for (column, text) in [
            ("event_timestamp", expected.3),
            ("available_timestamp", expected.4),
        ] {
            let expected_ns = chrono::DateTime::parse_from_rfc3339(text)
                .unwrap()
                .timestamp_nanos_opt()
                .unwrap();
            assert_eq!(
                batch
                    .column_by_name(column)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap()
                    .value(0),
                expected_ns
            );
        }
        assert_eq!(string_value("source_session_label"), expected.5);
        assert_eq!(string_value("source_row_id"), expected.6);
    }
}

#[test]
fn connector_does_not_own_ohlcv_quality_policy() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp, 2);
    // Cross-field OHLCV envelope policy (high < low/open/close) remains owned
    // by the downstream kernel, so positive finite inverted high still passes.
    write_wide(
        &temp.path().join("high.csv"),
        &[
            ("2024-03-08", "0.1"),
            ("2024-03-11", "0.1"),
            ("2024-07-03", "0.1"),
        ],
        "AAA",
    );

    let result = run_csv_market_data_ingress(input).unwrap();
    assert_eq!(result.row_count, 3);

    // Scalar domain invariants (negative volume, NaN/Inf, <=0 price) fail closed
    // at the CSV connector boundary just like Parquet/Binance/Coinbase ingress (H11).
    let neg_temp = tempfile::tempdir().unwrap();
    let neg_input = execution_input(&neg_temp, 2);
    write_wide(
        &neg_temp.path().join("volume.csv"),
        &[
            ("2024-03-08", "-10"),
            ("2024-03-11", "-20"),
            ("2024-07-03", "-30"),
        ],
        "AAA",
    );
    let err = run_csv_market_data_ingress(neg_input).unwrap_err();
    assert!(
        err.to_string().contains("csv_volume_invalid"),
        "expected csv_volume_invalid for negative volume, got: {err}"
    );
}

#[test]
fn execution_time_contract_rejects_noncanonical_semantics_and_session_binding() {
    for scenario in ["availability", "boundary", "timezone"] {
        let temp = tempfile::tempdir().unwrap();
        let mut input = execution_input(&temp, 2);
        match scenario {
            "availability" => {
                input.execution_stream["timestamp_semantics"]["availability_policy"] =
                    json!("bar_open");
            }
            "boundary" => {
                input.execution_stream["timestamp_semantics"]["interval_boundary"] =
                    json!("nonsense_boundary");
            }
            "timezone" => {
                input.session_model["timezone"] = json!("Asia/Seoul");
            }
            _ => unreachable!(),
        }
        let error = run_csv_market_data_ingress(input).unwrap_err();
        assert!(
            error.to_string().contains("csv_execution_time_invalid"),
            "{scenario}: {error}"
        );
    }
}
