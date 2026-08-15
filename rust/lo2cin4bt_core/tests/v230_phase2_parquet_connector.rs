use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lo2cin4bt_core::{
    run_parquet_market_data_ingress, run_parquet_market_data_ingress_with_checkpoint,
    run_parquet_market_data_ingress_with_observer, FileIngressEvent, ParquetMarketDataIngressInput,
};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde_json::json;

const MAX_DECODED_BATCH_BYTES: usize = 64 * 1024 * 1024;

fn write_wide_float(path: &Path, values: Vec<f64>) {
    write_wide(
        path,
        Arc::new(Float64Array::from(values)),
        DataType::Float64,
    );
}

fn write_wide_volume(path: &Path, values: Vec<i64>) {
    write_wide(path, Arc::new(Int64Array::from(values)), DataType::Int64);
}

fn write_wide_fractional_volume(path: &Path, values: Vec<f64>) {
    write_wide(
        path,
        Arc::new(Float64Array::from(values)),
        DataType::Float64,
    );
}

fn write_wide(path: &Path, values: Arc<dyn arrow_array::Array>, value_type: DataType) {
    let times = Arc::new(StringArray::from(vec![
        "2024-03-08",
        "2024-03-11",
        "2024-07-03",
        "2024-07-05",
    ]));
    let schema = Arc::new(Schema::new(vec![
        Field::new("Time", DataType::Utf8, false),
        Field::new("AAA", value_type, false),
    ]));
    let batch = RecordBatch::try_new(schema.clone(), vec![times, values]).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(4))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn write_intraday_wide(path: &Path, values: Arc<dyn arrow_array::Array>, value_type: DataType) {
    let times = Arc::new(StringArray::from_iter_values((0..390).map(|offset| {
        let minute_of_day = 13 * 60 + 30 + offset;
        format!(
            "2024-03-11T{:02}:{:02}:00Z",
            minute_of_day / 60,
            minute_of_day % 60
        )
    })));
    let schema = Arc::new(Schema::new(vec![
        Field::new("Time", DataType::Utf8, false),
        Field::new("AAA", value_type, false),
    ]));
    let batch = RecordBatch::try_new(schema.clone(), vec![times, values]).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(390))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn write_intraday_many_symbol_wide(path: &Path, symbols: &[String], volume: bool) {
    let times = Arc::new(StringArray::from_iter_values((0..390).map(|offset| {
        let minute_of_day = 13 * 60 + 30 + offset;
        format!(
            "2024-03-11T{:02}:{:02}:00Z",
            minute_of_day / 60,
            minute_of_day % 60
        )
    })));
    let value_type = if volume {
        DataType::Int64
    } else {
        DataType::Float64
    };
    let mut fields = vec![Field::new("Time", DataType::Utf8, false)];
    fields.extend(
        symbols
            .iter()
            .map(|symbol| Field::new(symbol, value_type.clone(), false)),
    );
    let schema = Arc::new(Schema::new(fields));
    let mut arrays: Vec<Arc<dyn arrow_array::Array>> = vec![times];
    for symbol_index in 0..symbols.len() {
        if volume {
            arrays.push(Arc::new(Int64Array::from_iter_values(
                (0..390).map(|row| (symbol_index * 1_000 + row + 1) as i64),
            )));
        } else {
            arrays.push(Arc::new(Float64Array::from_iter_values(
                (0..390).map(|row| (symbol_index * 1_000 + row + 1) as f64),
            )));
        }
    }
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(390))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(path).unwrap(), schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn execution_input(temp: &tempfile::TempDir) -> ParquetMarketDataIngressInput {
    for (ordinal, field) in ["open", "high", "low", "close"].into_iter().enumerate() {
        write_wide_float(
            &temp.path().join(format!("{field}.parquet")),
            (0..4).map(|offset| (ordinal + offset + 1) as f64).collect(),
        );
    }
    write_wide_volume(&temp.path().join("volume.parquet"), vec![10, 20, 30, 40]);
    let fields = ["open", "high", "low", "close", "volume"]
        .into_iter()
        .map(|field| {
            (
                field.to_string(),
                json!({
                    "path": temp.path().join(format!("{field}.parquet")),
                    "format": "parquet",
                    "time_column": "Time"
                }),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    serde_json::from_value(json!({
        "schema_version": "parquet_market_data_ingress_request.v1",
        "connector_id": "parquet_rust_v1",
        "stream_role": "execution",
        "mode": "wide_ohlcv",
        "source_identity": {
            "source_id": "execution_1d",
            "provider_id": "parquet",
            "connector_id": "parquet_rust_v1"
        },
        "symbols": ["AAA"],
        "field_paths": fields,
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
        "batch_rows": 1,
        "max_decoded_batch_bytes": MAX_DECODED_BATCH_BYTES,
        "cancellation": {
            "token_id": "parquet-rust-red",
            "checkpoint": "between_batches"
        }
    }))
    .unwrap()
}

fn ingress_path(input: &ParquetMarketDataIngressInput) -> PathBuf {
    PathBuf::from(&input.ingress_path)
}

fn scratch_entries(temp: &tempfile::TempDir) -> Vec<String> {
    fs::read_dir(temp.path())
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(".parquet-rust-ingress-"))
        .collect()
}

fn intraday_execution_input(
    temp: &tempfile::TempDir,
    batch_rows: usize,
) -> ParquetMarketDataIngressInput {
    let mut input = execution_input(temp);
    for (ordinal, field) in ["open", "high", "low", "close"].into_iter().enumerate() {
        write_intraday_wide(
            &temp.path().join(format!("{field}.parquet")),
            Arc::new(Float64Array::from_iter_values(
                (0..390).map(|offset| (ordinal * 1_000 + offset + 1) as f64),
            )),
            DataType::Float64,
        );
    }
    write_intraday_wide(
        &temp.path().join("volume.parquet"),
        Arc::new(Int64Array::from_iter_values(1..=390)),
        DataType::Int64,
    );
    input.batch_rows = batch_rows;
    input.execution_stream = json!({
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
    });
    input
}

#[test]
fn cancellation_is_observed_only_after_complete_output_batches() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp);
    let output = ingress_path(&input);
    let mut checkpoints = Vec::new();
    let error = run_parquet_market_data_ingress_with_checkpoint(input, |progress| {
        checkpoints.push((
            progress.pages_completed,
            progress.rows_completed,
            progress.source_unit_ordinal,
        ));
        progress.pages_completed == 2
    })
    .unwrap_err();

    assert!(error
        .to_string()
        .contains("parquet_canceled_between_batches"));
    assert_eq!(checkpoints, [(1, 1, 1), (2, 1, 2)]);
    assert!(!output.exists());
    assert!(scratch_entries(&temp).is_empty());
}

#[test]
fn missing_fifth_source_fails_preflight_without_publish_or_scratch() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp);
    let output = ingress_path(&input);
    fs::remove_file(temp.path().join("volume.parquet")).unwrap();

    let error = run_parquet_market_data_ingress(input).unwrap_err();
    assert!(error.to_string().contains("parquet_source_unavailable"));
    assert!(!output.exists());
    assert!(scratch_entries(&temp).is_empty());
}

#[test]
fn missing_fifth_source_observer_never_reports_decode_scratch_or_publish() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp);
    fs::remove_file(temp.path().join("volume.parquet")).unwrap();
    let mut events = Vec::new();

    let error = run_parquet_market_data_ingress_with_observer(input, |event| {
        events.push(event.clone());
    })
    .unwrap_err();

    assert!(error.to_string().contains("parquet_source_unavailable"));
    assert!(matches!(
        events.first(),
        Some(FileIngressEvent::PreflightStarted)
    ));
    assert!(events.iter().all(|event| !matches!(
        event,
        FileIngressEvent::DecodeStarted
            | FileIngressEvent::ScratchCreated { .. }
            | FileIngressEvent::PublishStarted
    )));
    assert!(scratch_entries(&temp).is_empty());
}

#[test]
fn destination_failure_never_leaves_partial_publish_or_scratch() {
    let temp = tempfile::tempdir().unwrap();
    let mut input = execution_input(&temp);
    let destination_directory = temp.path().join("occupied-destination");
    fs::create_dir(&destination_directory).unwrap();
    input.ingress_path = destination_directory.to_string_lossy().into_owned();

    let error = run_parquet_market_data_ingress(input).unwrap_err();
    assert!(error.to_string().contains("parquet_atomic_publish_failed"));
    assert!(destination_directory.is_dir());
    assert!(scratch_entries(&temp).is_empty());
}

#[test]
fn batch_rows_lower_than_maximum_remains_valid_for_direct_rust_tests() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp);
    let result = run_parquet_market_data_ingress(input).unwrap();

    assert_eq!(result.row_count, 4);
    assert_eq!(result.batch_count, 4);
    assert_eq!(result.peak_batch_rows, 1);
    assert!(result.peak_decoded_batch_bytes <= MAX_DECODED_BATCH_BYTES);
}

#[test]
fn parquet_preserves_fractional_volume_in_shared_float64_execution_schema() {
    let temp = tempfile::tempdir().unwrap();
    let input = execution_input(&temp);
    write_wide_fractional_volume(
        &temp.path().join("volume.parquet"),
        vec![0.125, 1.5, 2.0, 3.25],
    );

    let result = run_parquet_market_data_ingress(input).unwrap();
    let batch = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        File::open(&result.ingress_path).unwrap(),
    )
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
    assert_eq!(volume.values(), &[0.125, 1.5, 2.0, 3.25]);
}

#[test]
fn aggregate_live_bytes_include_pending_rows_and_output_arrow_overlap() {
    let temp = tempfile::tempdir().unwrap();
    let mut input = intraday_execution_input(&temp, 8_190);
    input.symbols = (0..21).map(|index| format!("S{index:02}")).collect();
    for field in ["open", "high", "low", "close", "volume"] {
        write_intraday_many_symbol_wide(
            &temp.path().join(format!("{field}.parquet")),
            &input.symbols,
            field == "volume",
        );
    }
    input.source_identity.source_id = "x".repeat(4_040);
    let output = ingress_path(&input);

    let error = run_parquet_market_data_ingress(input).unwrap_err();

    assert!(
        error
            .to_string()
            .contains("parquet_decoded_batch_limit_exceeded"),
        "{error}"
    );
    assert!(!output.exists());
    assert!(scratch_entries(&temp).is_empty());
}

#[test]
fn large_source_row_group_splits_into_bounded_batches_under_live_ledger() {
    let temp = tempfile::tempdir().unwrap();
    let input = intraday_execution_input(&temp, 97);

    let result = run_parquet_market_data_ingress(input).unwrap();

    assert_eq!(result.row_count, 390);
    assert_eq!(result.batch_count, 5);
    assert_eq!(result.peak_batch_rows, 97);
    assert!(result.peak_decoded_batch_bytes <= MAX_DECODED_BATCH_BYTES);
}
