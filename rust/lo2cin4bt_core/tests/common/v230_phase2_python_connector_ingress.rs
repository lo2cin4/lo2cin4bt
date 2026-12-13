use arrow_array::{
    ArrayRef, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray, UInt64Array,
};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use lo2cin4bt_core::{
    run_python_connector_ingress, run_python_connector_ingress_with_checkpoint,
    run_python_connector_ingress_with_observer,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::sync::Arc;
use tempfile::tempdir;

#[derive(Clone, Copy)]
enum Role {
    Execution,
    Reference,
}

#[derive(Clone, Copy)]
enum Tamper {
    None,
    PhysicalOrder,
    PhysicalType,
    PhysicalNullability,
    NullValue,
    OutOfOrder,
    Duplicate,
    Gap,
    HolidayGap,
    Ohlcv,
    OhlcvRounding,
    MultiBatch,
    MultiSymbol,
    Intraday,
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn execution_schema(tamper: Tamper) -> Arc<Schema> {
    let mut fields = vec![
        Field::new("source_unit_id", DataType::Utf8, false),
        Field::new("source_unit_ordinal", DataType::UInt64, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("native_event_key", DataType::Utf8, false),
        Field::new("open", DataType::Float64, false),
        Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false),
        Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("native_row_ordinal", DataType::UInt64, false),
    ];
    match tamper {
        Tamper::PhysicalOrder => fields.swap(0, 1),
        Tamper::PhysicalType => {
            fields[0] = Field::new("source_unit_id", DataType::LargeUtf8, false)
        }
        Tamper::PhysicalNullability => {
            fields[0] = Field::new("source_unit_id", DataType::Utf8, true)
        }
        Tamper::NullValue => fields[3] = Field::new("native_event_key", DataType::Utf8, true),
        _ => {}
    }
    Arc::new(Schema::new(fields))
}

fn reference_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("source_unit_id", DataType::Utf8, false),
        Field::new("source_unit_ordinal", DataType::UInt64, false),
        Field::new("feature_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("native_event_key", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("availability_evidence", DataType::Utf8, false),
        Field::new("native_row_ordinal", DataType::UInt64, false),
    ]))
}

fn execution_batch(tamper: Tamper) -> RecordBatch {
    let schema = execution_schema(tamper);
    let keys: Vec<Option<&str>> = match tamper {
        Tamper::MultiSymbol => vec![
            Some("2024-01-02"),
            Some("2024-01-03"),
            Some("2024-01-02"),
            Some("2024-01-03"),
        ],
        Tamper::NullValue => vec![Some("2024-01-02"), None],
        Tamper::OutOfOrder => vec![Some("2024-01-03"), Some("2024-01-02")],
        Tamper::Duplicate => vec![Some("2024-01-02"), Some("2024-01-02")],
        Tamper::Gap => vec![Some("2024-01-02"), Some("2024-01-04")],
        Tamper::HolidayGap => vec![Some("2025-02-14"), Some("2025-02-18")],
        Tamper::Intraday => vec![Some("2024-01-02T14:35:00Z"), Some("2024-01-02T14:40:00Z")],
        _ => vec![Some("2024-01-02"), Some("2024-01-03")],
    };
    let high = if matches!(tamper, Tamper::Ohlcv) {
        vec![0.5, 2.0]
    } else if matches!(tamper, Tamper::OhlcvRounding) {
        vec![1.5 - f64::EPSILON, 2.0]
    } else {
        vec![2.0, 2.0]
    };
    let (unit_ids, units, symbols, ordinals) = if matches!(tamper, Tamper::MultiSymbol) {
        (
            vec![
                "QQQ:window-1",
                "QQQ:window-1",
                "SQQQ:window-1",
                "SQQQ:window-1",
            ],
            vec![1, 1, 2, 2],
            vec!["QQQ", "QQQ", "SQQQ", "SQQQ"],
            vec![1, 2, 1, 2],
        )
    } else {
        (
            vec!["QQQ:window-1", "QQQ:window-1"],
            vec![1, 1],
            vec!["QQQ", "QQQ"],
            vec![1, 2],
        )
    };
    let value_count = unit_ids.len();
    let mut arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(unit_ids)),
        Arc::new(UInt64Array::from(units)),
        Arc::new(StringArray::from(symbols)),
        Arc::new(StringArray::from(keys)),
        Arc::new(Float64Array::from(vec![1.0; value_count])),
        Arc::new(Float64Array::from(if value_count == 4 {
            vec![2.0, 2.0, 2.0, 2.0]
        } else {
            high
        })),
        Arc::new(Float64Array::from(vec![0.5; value_count])),
        Arc::new(Float64Array::from(vec![1.5; value_count])),
        Arc::new(Float64Array::from(if value_count == 4 {
            vec![10.125, 11.5, 10.125, 11.5]
        } else {
            vec![10.125, 11.5]
        })),
        Arc::new(UInt64Array::from(ordinals)),
    ];
    if matches!(tamper, Tamper::PhysicalOrder) {
        arrays.swap(0, 1);
    }
    if matches!(tamper, Tamper::PhysicalType) {
        arrays[0] = Arc::new(arrow_array::LargeStringArray::from(vec![
            "QQQ:window-1",
            "QQQ:window-1",
        ]));
    }
    RecordBatch::try_new(schema, arrays).expect("execution batch")
}

fn execution_single_batch(day: &str, unit: u64) -> RecordBatch {
    RecordBatch::try_new(
        execution_schema(Tamper::None),
        vec![
            Arc::new(StringArray::from(vec![format!("QQQ:window-{unit}")])),
            Arc::new(UInt64Array::from(vec![unit])),
            Arc::new(StringArray::from(vec!["QQQ"])),
            Arc::new(StringArray::from(vec![day])),
            Arc::new(Float64Array::from(vec![1.0])),
            Arc::new(Float64Array::from(vec![2.0])),
            Arc::new(Float64Array::from(vec![0.5])),
            Arc::new(Float64Array::from(vec![1.5])),
            Arc::new(Float64Array::from(vec![10.125 + unit as f64 / 10.0])),
            Arc::new(UInt64Array::from(vec![1])),
        ],
    )
    .unwrap()
}

fn reference_batch() -> RecordBatch {
    RecordBatch::try_new(
        reference_schema(),
        vec![
            Arc::new(StringArray::from(vec![
                "KS11:window-1",
                "KS11:window-1",
                "KOSPI200:window-1",
                "KOSPI200:window-1",
            ])),
            Arc::new(UInt64Array::from(vec![1, 1, 2, 2])),
            Arc::new(StringArray::from(vec!["kospi", "kospi", "kospi", "kospi"])),
            Arc::new(StringArray::from(vec![
                "^KS11", "^KS11", "KOSPI200", "KOSPI200",
            ])),
            Arc::new(StringArray::from(vec![
                "2024-01-03",
                "2024-01-04",
                "2024-01-02",
                "2024-01-04",
            ])),
            Arc::new(Float64Array::from(vec![-1.0, 1.0, -0.5, 0.5])),
            Arc::new(StringArray::from(vec![
                "source_session_close",
                "source_session_close",
                "source_session_close",
                "source_session_close",
            ])),
            Arc::new(UInt64Array::from(vec![1, 2, 1, 2])),
        ],
    )
    .expect("reference batch")
}

fn arrow_type_name(data_type: &DataType) -> &'static str {
    match data_type {
        DataType::Utf8 => "utf8",
        DataType::LargeUtf8 => "large_utf8",
        DataType::UInt64 => "uint64",
        DataType::Float64 => "float64",
        _ => panic!("unexpected fixture type"),
    }
}

fn physical_schema(schema: &Schema) -> Value {
    Value::Array(
        schema
            .fields()
            .iter()
            .map(|field| {
                json!({
                    "name": field.name(),
                    "arrow_type": arrow_type_name(field.data_type()),
                    "nullable": field.is_nullable(),
                })
            })
            .collect(),
    )
}

fn write_transport(
    scratch_root: &std::path::Path,
    role: Role,
    tamper: Tamper,
    token: &str,
) -> (std::path::PathBuf, String, String) {
    let owned = scratch_root.join("owned");
    fs::create_dir(&owned).expect("owned scratch");
    let transport_path = owned.join("transport.arrow");
    let batches = match (role, tamper) {
        (Role::Execution, Tamper::MultiBatch) => vec![
            execution_single_batch("2024-01-02", 1),
            execution_single_batch("2024-01-03", 2),
            execution_single_batch("2024-01-04", 3),
        ],
        (Role::Execution, _) => vec![execution_batch(tamper)],
        (Role::Reference, _) => vec![reference_batch()],
    };
    let file = File::create(&transport_path).expect("transport create");
    let mut writer = StreamWriter::try_new(file, &batches[0].schema()).expect("stream writer");
    for batch in &batches {
        writer.write(batch).expect("stream batch");
    }
    writer.finish().expect("stream finish");
    let bytes = fs::read(&transport_path).expect("transport bytes");
    let transport_hash = sha256(&bytes);
    let schema_json = physical_schema(batches[0].schema().as_ref());
    let schema_hash = sha256(&serde_jcs::to_vec(&schema_json).expect("schema jcs"));
    let reference = matches!(role, Role::Reference);
    let mut request_identity = if reference {
        json!({
            "request_id": "req-123",
            "window": {
                "start": "2024-01-01T00:00:00Z",
                "end_exclusive": "2024-01-05T00:00:00Z",
                "boundary": "left_closed_right_open"
            },
            "symbols": ["^KS11", "KOSPI200"],
            "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
            "price_basis": "split_dividend_adjusted",
            "source_calendar_id": "XKRX",
            "native_timezone": "Asia/Seoul",
            "feature_id": "kospi",
            "availability_assumption": {
                "model": "source_session_close_plus_lag",
                "lag": {"value": 15, "unit": "minute"},
                "lag_semantics": "elapsed_after_source_session_close",
                "identity_component": "XKRX:session_close+15m",
                "event_time_field": "native_event_key",
                "source_calendar_field": "source_calendar_id",
                "native_timezone_field": "native_timezone"
            }
        })
    } else {
        let bar_spec = if matches!(tamper, Tamper::Intraday) {
            json!({"aggregation": "time", "step": 5, "unit": "minute"})
        } else {
            json!({"aggregation": "time", "step": 1, "unit": "day"})
        };
        json!({
            "request_id": "req-123",
            "window": {
                "start": "2024-01-01T00:00:00Z",
                "end_exclusive": "2024-01-05T00:00:00Z",
                "boundary": "left_closed_right_open"
            },
            "symbols": if matches!(tamper, Tamper::MultiSymbol) {
                json!(["QQQ", "SQQQ"])
            } else {
                json!(["QQQ"])
            },
            "bar_spec": bar_spec,
            "price_basis": "split_dividend_adjusted",
            "source_calendar_id": "XNYS",
            "native_timezone": "America/New_York"
        })
    };
    request_identity["session_windows"] = if reference {
        json!([
            {"session_label": "2024-01-02", "open_timestamp": "2024-01-02T00:00:00Z", "close_timestamp": "2024-01-02T06:30:00Z"},
            {"session_label": "2024-01-03", "open_timestamp": "2024-01-03T00:00:00Z", "close_timestamp": "2024-01-03T06:30:00Z"},
            {"session_label": "2024-01-04", "open_timestamp": "2024-01-04T00:00:00Z", "close_timestamp": "2024-01-04T06:30:00Z"}
        ])
    } else {
        if matches!(tamper, Tamper::HolidayGap) {
            json!([
                {"session_label": "2025-02-14", "open_timestamp": "2025-02-14T14:30:00Z", "close_timestamp": "2025-02-14T21:00:00Z"},
                {"session_label": "2025-02-17", "open_timestamp": "2025-02-17T14:30:00Z", "close_timestamp": "2025-02-17T21:00:00Z"},
                {"session_label": "2025-02-18", "open_timestamp": "2025-02-18T14:30:00Z", "close_timestamp": "2025-02-18T21:00:00Z"}
            ])
        } else {
            json!([
                {"session_label": "2024-01-02", "open_timestamp": "2024-01-02T14:30:00Z", "close_timestamp": "2024-01-02T21:00:00Z"},
                {"session_label": "2024-01-03", "open_timestamp": "2024-01-03T14:30:00Z", "close_timestamp": "2024-01-03T21:00:00Z"},
                {"session_label": "2024-01-04", "open_timestamp": "2024-01-04T14:30:00Z", "close_timestamp": "2024-01-04T21:00:00Z"}
            ])
        }
    };
    if matches!(tamper, Tamper::HolidayGap) {
        request_identity["window"] = json!({
            "start": "2025-02-13T00:00:00Z",
            "end_exclusive": "2025-02-19T00:00:00Z",
            "boundary": "left_closed_right_open"
        });
    }
    let source_units = if reference {
        json!([
            {"source_unit_id": "KS11:window-1", "source_unit_ordinal": 1},
            {"source_unit_id": "KOSPI200:window-1", "source_unit_ordinal": 2}
        ])
    } else if matches!(tamper, Tamper::MultiSymbol) {
        json!([
            {"source_unit_id": "QQQ:window-1", "source_unit_ordinal": 1},
            {"source_unit_id": "SQQQ:window-1", "source_unit_ordinal": 2}
        ])
    } else {
        json!([{"source_unit_id": "QQQ:window-1", "source_unit_ordinal": 1}])
    };
    let batch_entries = batches.iter().enumerate().map(|(index, batch)| json!({
        "sequence": index,
        "row_count": batch.num_rows(),
        "encoded_bytes": bytes.len() / batches.len(),
        "source_units": if matches!(tamper, Tamper::MultiBatch) {
            json!([{"source_unit_id": format!("QQQ:window-{}", index + 1), "source_unit_ordinal": index + 1}])
        } else { source_units.clone() },
        "payload_hash": transport_hash
    })).collect::<Vec<_>>();
    let connector_id = "yfinance_python_v1";
    let manifest = json!({
        "schema_version": "python_connector_transport.v1",
        "contract_id": "lo2cin4bt.python_connector_transport.v1",
        "trust_state": "untrusted_python_transport",
        "transport": "arrow_ipc_stream",
        "provider_id": "yfinance",
        "connector_id": connector_id,
        "stream_role": if reference {"reference"} else {"execution"},
        "request_identity": request_identity,
        "native_payload": {
            "kind": if reference {"reference_native_scalars"} else {"execution_native_bars"},
            "physical_schema": schema_json
        },
        "scratch": {
            "contained_relative_path": "owned/transport.arrow",
            "ownership_token_hash": sha256(token.as_bytes()),
            "exclusive_create": true,
            "writer_closed": true,
            "fsync_completed": true,
            "manifest_schema_hash": schema_hash
        },
        "resource_limits": {
            "batch_rows": 8192,
            "python_live_bytes": 67108864,
            "rust_live_bytes": 67108864,
            "native_response_rows": batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            "native_response_bytes": bytes.len()
        },
        "attempts": [{
            "attempt_ordinal": 1,
            "connector_id": connector_id,
            "endpoint_family": "fixture",
            "window": request_identity["window"],
            "symbols": request_identity["symbols"],
            "price_basis": "split_dividend_adjusted",
            "reason": "initial",
            "outcome": "success"
        }],
        "batches": batch_entries,
        "transport_content_hash": transport_hash
    });
    let manifest_path = owned.join("transport-manifest.json");
    let manifest_bytes = serde_jcs::to_vec(&manifest).expect("manifest jcs");
    fs::write(&manifest_path, &manifest_bytes).expect("manifest write");
    (manifest_path, sha256(&manifest_bytes), transport_hash)
}

fn request(
    scratch_root: &std::path::Path,
    output_root: &std::path::Path,
    role: Role,
    token: &str,
    manifest_path: &std::path::Path,
    manifest_hash: &str,
    transport_hash: &str,
) -> Value {
    json!({
        "schema_version": "python_connector_ingress_request.v1",
        "transport_manifest": manifest_path.strip_prefix(scratch_root).expect("contained"),
        "expected_provider_id": "yfinance",
        "expected_connector_id": "yfinance_python_v1",
        "expected_stream_role": if matches!(role, Role::Reference) {"reference"} else {"execution"},
        "expected_request_id": "req-123",
        "expected_canonical_source_id": if matches!(role, Role::Reference) {"reference_kospi"} else {"execution_1d"},
        "expected_transport_content_hash": transport_hash,
        "expected_manifest_content_hash": manifest_hash,
        "scratch_root": scratch_root,
        "ownership_token": token,
        "output_root": output_root,
        "destination_name": "canonical.parquet",
        "resource_limits": {"batch_rows": 8192, "rust_live_bytes": 67108864},
        "cancellation": {
            "token_id": "cancel-123",
            "checkpoint": "between_batches_and_source_units"
        }
    })
}

fn fixture_request(
    scratch_root: &std::path::Path,
    output_root: &std::path::Path,
    role: Role,
    tamper: Tamper,
) -> Value {
    let token = "0123456789abcdef0123456789abcdef";
    let (manifest, manifest_hash, transport_hash) =
        write_transport(scratch_root, role, tamper, token);
    request(
        scratch_root,
        output_root,
        role,
        token,
        &manifest,
        &manifest_hash,
        &transport_hash,
    )
}

#[test]
fn valid_execution_arrow_transport_seals_canonical_artifact() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let input = fixture_request(scratch.path(), output.path(), Role::Execution, Tamper::None);
    let expected_manifest_hash = input["expected_manifest_content_hash"].clone();
    let expected_transport_hash = input["expected_transport_content_hash"].clone();
    let result = run_python_connector_ingress(input).expect("valid execution transport");

    assert_eq!(result["trust_state"], "rust_validated");
    assert_eq!(result["status"], "sealed");
    assert_eq!(result["provider_id"], "yfinance");
    assert_eq!(result["connector_id"], "yfinance_python_v1");
    assert_eq!(result["stream_role"], "execution");
    assert_eq!(result["request_id"], "req-123");
    assert_eq!(result["output_contract"], "market_data_ingress_batch.v1");
    assert_eq!(
        result["source_identity"]["canonical_source_id"],
        "execution_1d"
    );
    assert_eq!(result["source_identity"]["source_calendar_id"], "XNYS");
    assert_eq!(
        result["source_identity"]["native_timezone"],
        "America/New_York"
    );
    assert_eq!(
        result["source_identity"]["transport_manifest_content_hash"],
        expected_manifest_hash
    );
    assert_eq!(
        result["source_identity"]["transport_content_hash"],
        expected_transport_hash
    );
    assert_eq!(
        result["logical_rows_hash"],
        "4963bb49a1f2b338be2345666afb53d5dfb1f9f11c8bd78bb9318468c668b271"
    );
    assert_eq!(result["row_count"], 2);
    assert_eq!(result["progress"]["semantics"], "rust_validated_and_sealed");
    assert!(!scratch.path().join("owned").exists());
    let artifact_path =
        std::path::Path::new(result["artifact"]["published_path"].as_str().unwrap());
    assert!(artifact_path.exists());
    let batch = ParquetRecordBatchReaderBuilder::try_new(File::open(artifact_path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let strings = |name: &str| {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
    };
    assert_eq!(
        strings("source_row_id")
            .iter()
            .flatten()
            .collect::<Vec<_>>(),
        ["QQQ:window-1:1", "QQQ:window-1:2"]
    );
    assert_eq!(
        strings("execution_stream_id")
            .iter()
            .flatten()
            .collect::<Vec<_>>(),
        ["execution_1d", "execution_1d"]
    );
    assert_eq!(
        strings("session_label")
            .iter()
            .flatten()
            .collect::<Vec<_>>(),
        ["2024-01-02", "2024-01-03"]
    );
    assert_eq!(
        batch
            .column_by_name("open")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .values(),
        &[1.0, 1.0]
    );
    assert_eq!(
        batch
            .column_by_name("volume")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .values(),
        &[10.125, 11.5]
    );
    assert_eq!(
        batch
            .column_by_name("event_timestamp")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap()
            .values(),
        &[1_704_229_200_000_000_000, 1_704_315_600_000_000_000]
    );
}

#[test]
fn multi_symbol_execution_transport_is_sorted_before_v3_publish() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let input = fixture_request(
        scratch.path(),
        output.path(),
        Role::Execution,
        Tamper::MultiSymbol,
    );
    let result = run_python_connector_ingress(input).expect("valid multi-symbol transport");
    let artifact_path =
        std::path::Path::new(result["artifact"]["published_path"].as_str().unwrap());
    let batch = ParquetRecordBatchReaderBuilder::try_new(File::open(artifact_path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let symbols = batch
        .column_by_name("symbol")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .flatten()
        .collect::<Vec<_>>();
    let sessions = batch
        .column_by_name("session_label")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .flatten()
        .collect::<Vec<_>>();
    assert_eq!(symbols, ["QQQ", "SQQQ", "QQQ", "SQQQ"]);
    assert_eq!(
        sessions,
        ["2024-01-02", "2024-01-02", "2024-01-03", "2024-01-03"]
    );
}

#[test]
fn valid_reference_arrow_transport_merges_per_symbol_with_bounded_pending_rows() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let result = run_python_connector_ingress(fixture_request(
        scratch.path(),
        output.path(),
        Role::Reference,
        Tamper::None,
    ))
    .expect("valid reference transport");

    assert_eq!(result["row_count"], 4);
    assert_eq!(
        result["source_identity"]["canonical_source_id"],
        "reference_kospi"
    );
    assert!(
        result["resource_usage"]["peak_pending_merge_rows"]
            .as_u64()
            .unwrap()
            <= 2
    );
    let artifact = File::open(result["artifact"]["published_path"].as_str().unwrap())
        .expect("reference artifact");
    let reader = ParquetRecordBatchReaderBuilder::try_new(artifact)
        .expect("reader builder")
        .with_batch_size(8192)
        .build()
        .expect("reader");
    let batches: Vec<_> = reader.map(|batch| batch.expect("batch")).collect();
    let timestamps: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("event_timestamp")
                .expect("event timestamp")
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("timestamp nanos")
                .iter()
                .map(|value| value.expect("timestamp"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(timestamps.windows(2).all(|pair| pair[0] <= pair[1]));
    let available: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("available_timestamp")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    for (event, ready) in timestamps.iter().zip(available) {
        assert_eq!(ready - event, 15 * 60 * 1_000_000_000);
    }
}

#[test]
fn valid_intraday_execution_transport_uses_rfc3339_bar_close_keys() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let result = run_python_connector_ingress(fixture_request(
        scratch.path(),
        output.path(),
        Role::Execution,
        Tamper::Intraday,
    ))
    .expect("valid intraday transport");

    assert_eq!(result["row_count"], 2);
    let artifact = File::open(result["artifact"]["published_path"].as_str().unwrap())
        .expect("intraday artifact");
    let batch = ParquetRecordBatchReaderBuilder::try_new(artifact)
        .expect("intraday reader")
        .build()
        .expect("intraday batch")
        .next()
        .unwrap()
        .unwrap();
    let timestamps = batch
        .column_by_name("event_timestamp")
        .expect("event timestamps")
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .expect("timestamp nanos")
        .values()
        .to_vec();
    assert_eq!(timestamps[1] - timestamps[0], 5 * 60 * 1_000_000_000);
}

#[test]
fn rejects_transport_manifest_outside_owned_scratch_before_open() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let mut input = fixture_request(scratch.path(), output.path(), Role::Execution, Tamper::None);
    input["transport_manifest"] = json!("../outside.json");
    let error = run_python_connector_ingress(input).expect_err("path traversal must fail");
    assert_eq!(error.code(), "python_connector_scratch_path_invalid");
    assert!(fs::read_dir(output.path())
        .expect("output listing")
        .next()
        .is_none());
}

#[test]
fn rejects_caller_resource_override_before_transport_open() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let mut input = fixture_request(scratch.path(), output.path(), Role::Execution, Tamper::None);
    input["resource_limits"]["batch_rows"] = json!(8193);
    let error = run_python_connector_ingress(input).expect_err("override must fail");
    assert_eq!(error.code(), "python_connector_resource_limit_override");
    assert!(fs::read_dir(output.path())
        .expect("output listing")
        .next()
        .is_none());
}

#[test]
fn cancellation_before_open_publishes_nothing_and_cleans_owned_scratch() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let input = fixture_request(scratch.path(), output.path(), Role::Execution, Tamper::None);
    let error = run_python_connector_ingress_with_checkpoint(input, |_| true)
        .expect_err("cancel must fail closed");
    assert_eq!(error.code(), "python_connector_canceled");
    assert!(!scratch.path().join("owned").exists());
    assert!(fs::read_dir(output.path())
        .expect("output listing")
        .next()
        .is_none());
}

#[test]
fn destination_collision_never_overwrites_and_cleans_owned_scratch() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let marker = output.path().join("canonical.parquet");
    fs::write(&marker, b"existing").expect("collision marker");
    let input = fixture_request(scratch.path(), output.path(), Role::Execution, Tamper::None);
    let error = run_python_connector_ingress(input).expect_err("collision must fail");
    assert_eq!(error.code(), "python_connector_destination_collision");
    assert_eq!(fs::read(&marker).expect("marker"), b"existing");
    assert!(!scratch.path().join("owned").exists());
}

#[test]
fn strict_physical_schema_type_order_and_nullability_fail_closed() {
    for tamper in [
        Tamper::PhysicalOrder,
        Tamper::PhysicalType,
        Tamper::PhysicalNullability,
        Tamper::NullValue,
    ] {
        let scratch = tempdir().expect("scratch");
        let output = tempdir().expect("output");
        let error = run_python_connector_ingress(fixture_request(
            scratch.path(),
            output.path(),
            Role::Execution,
            tamper,
        ))
        .expect_err("physical tamper must fail");
        assert!(matches!(
            error.code(),
            "python_connector_physical_schema_mismatch" | "python_connector_null_value"
        ));
        assert!(fs::read_dir(output.path())
            .expect("output listing")
            .next()
            .is_none());
    }
}

#[test]
fn time_order_duplicate_and_ohlcv_fail_closed() {
    for (tamper, code) in [
        (Tamper::OutOfOrder, "out_of_order"),
        (Tamper::Duplicate, "duplicate_timestamp"),
        (Tamper::Ohlcv, "ohlcv_invariant_violation"),
    ] {
        let scratch = tempdir().expect("scratch");
        let output = tempdir().expect("output");
        let error = run_python_connector_ingress(fixture_request(
            scratch.path(),
            output.path(),
            Role::Execution,
            tamper,
        ))
        .expect_err("semantic tamper must fail");
        assert_eq!(error.code(), code);
        assert!(fs::read_dir(output.path())
            .expect("output listing")
            .next()
            .is_none());
    }
}

#[test]
fn accepts_provider_rounding_within_one_ulp_of_ohlcv_envelope() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let result = run_python_connector_ingress(fixture_request(
        scratch.path(),
        output.path(),
        Role::Execution,
        Tamper::OhlcvRounding,
    ))
    .expect("provider decimal rounding must not reject a valid OHLCV bar");
    assert_eq!(result["row_count"], 2);
}

#[test]
fn daily_transport_does_not_invent_exchange_sessions_from_weekdays() {
    for gap in [Tamper::Gap, Tamper::HolidayGap] {
        let scratch = tempdir().expect("scratch");
        let output = tempdir().expect("output");
        let result = run_python_connector_ingress(fixture_request(
            scratch.path(),
            output.path(),
            Role::Execution,
            gap,
        ))
        .expect("daily continuity belongs to the official bundle calendar authority");
        assert_eq!(result["row_count"], 2);
    }
}

#[test]
fn content_hash_tamper_fails_before_arrow_decode_or_publish() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let mut input = fixture_request(scratch.path(), output.path(), Role::Execution, Tamper::None);
    input["expected_transport_content_hash"] = json!("f".repeat(64));
    let error = run_python_connector_ingress(input).expect_err("hash tamper must fail");
    assert_eq!(error.code(), "python_connector_content_hash_mismatch");
    assert!(fs::read_dir(output.path())
        .expect("output listing")
        .next()
        .is_none());
}

#[test]
fn missing_and_duplicate_session_metadata_fail_typed_before_arrow_decode() {
    for duplicate in [false, true] {
        let scratch = tempdir().expect("scratch");
        let output = tempdir().expect("output");
        let mut input = fixture_request(scratch.path(), output.path(), Role::Execution, Tamper::None);
        let manifest_path = scratch.path().join("owned").join("transport-manifest.json");
        let mut manifest: Value = serde_json::from_slice(&fs::read(&manifest_path).expect("manifest"))
            .expect("manifest json");
        if duplicate {
            let first = manifest["request_identity"]["session_windows"][0].clone();
            manifest["request_identity"]["session_windows"]
                .as_array_mut()
                .expect("session windows")
                .push(first);
        } else {
            manifest["request_identity"].as_object_mut().expect("identity").remove("session_windows");
        }
        let bytes = serde_jcs::to_vec(&manifest).expect("manifest jcs");
        fs::write(&manifest_path, &bytes).expect("manifest rewrite");
        input["expected_manifest_content_hash"] = json!(sha256(&bytes));
        let error = run_python_connector_ingress(input).expect_err("metadata must fail closed");
        assert_eq!(
            error.code(),
            if duplicate {
                "python_connector_calendar_session_duplicate"
            } else {
                "python_connector_calendar_session_metadata_missing"
            }
        );
        assert!(fs::read_dir(output.path()).expect("output listing").next().is_none());
    }
}

#[test]
fn ownership_token_mismatch_never_publishes_or_deletes_another_owner_scratch() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let mut input = fixture_request(scratch.path(), output.path(), Role::Execution, Tamper::None);
    input["ownership_token"] = json!("ffffffffffffffffffffffffffffffff");
    let error = run_python_connector_ingress(input).expect_err("token mismatch must fail closed");
    assert_eq!(error.code(), "python_connector_ownership_token_mismatch");
    assert!(scratch.path().join("owned").exists());
    assert!(fs::read_dir(output.path()).unwrap().next().is_none());
}

#[test]
fn provider_connector_request_and_canonical_source_identity_tamper_fail_closed() {
    for (field, value, code) in [
        (
            "expected_provider_id",
            json!("futu"),
            "python_connector_provider_identity_mismatch",
        ),
        (
            "expected_connector_id",
            json!("futu_python_v1"),
            "python_connector_identity_mismatch",
        ),
        (
            "expected_request_id",
            json!("different-request"),
            "python_connector_request_identity_mismatch",
        ),
        (
            "expected_canonical_source_id",
            json!(""),
            "python_connector_canonical_source_identity_invalid",
        ),
    ] {
        let scratch = tempdir().unwrap();
        let output = tempdir().unwrap();
        let mut input =
            fixture_request(scratch.path(), output.path(), Role::Execution, Tamper::None);
        input[field] = value;
        let error = run_python_connector_ingress(input).expect_err("identity tamper");
        assert_eq!(error.code(), code);
        assert!(fs::read_dir(output.path()).unwrap().next().is_none());
    }
}

#[test]
fn real_rust_multi_batch_observer_progress_is_monotonic_and_equals_final_result() {
    let scratch = tempdir().unwrap();
    let output = tempdir().unwrap();
    let input = fixture_request(
        scratch.path(),
        output.path(),
        Role::Execution,
        Tamper::MultiBatch,
    );
    let mut events: Vec<Value> = Vec::new();
    let result = run_python_connector_ingress_with_observer(input, |event: &Value| {
        events.push(event.clone())
    })
    .expect("real Rust ingress must emit progress from decoded batches");

    assert_eq!(
        events
            .iter()
            .map(|event| event["sequence"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert_eq!(
        events
            .iter()
            .map(|event| event["validated_rows"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    let through = events
        .iter()
        .map(|event| event["through_timestamp"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert!(through.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(result["progress"], events.last().unwrap().clone());
}

#[path = "xm2c_request_coverage_transport.rs"]
mod xm2c_request_coverage_transport;
