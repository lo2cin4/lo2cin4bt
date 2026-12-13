use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::DateTime;
use lo2cin4bt_core::market_data_kernel::seal_market_data_bundle_v3_atomic_ingress;
use lo2cin4bt_core::{
    replay_market_data_bundle_v3, MarketDataBundleV3,
    MarketDataBundleV3AtomicIngressSealInput, MarketDataBundleV3AtomicIngressSealRequest,
    MarketDataBundleV3ReplayInput,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

const MARKET_DATA_BUNDLE_FIXTURE: &str = include_str!(
    "../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const CASH_EVIDENCE_FIXTURE: &str =
    include_str!("../fixtures/v230/cash-execution-evidence-v1.json");

fn ns(value: &str) -> i64 {
    DateTime::parse_from_rfc3339(value)
        .expect("RFC3339 timestamp")
        .timestamp_nanos_opt()
        .expect("timestamp nanoseconds")
}

fn file_hash(path: &Path) -> String {
    format!("{:x}", Sha256::digest(std::fs::read(path).expect("artifact bytes")))
}

fn write_cash_evidence(path: &Path, foreign_capacity_instrument: bool) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("source_row_id", DataType::Utf8, false),
        Field::new("stream_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("instrument_id", DataType::Utf8, false),
        Field::new(
            "event_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "available_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("external_execution_sequence", DataType::Int64, false),
        Field::new("session_label", DataType::Utf8, false),
        Field::new("raw_price_atoms", DataType::Utf8, false),
        Field::new("price_scale", DataType::Int64, false),
        Field::new("price_increment", DataType::Int64, false),
        Field::new("price_field", DataType::Utf8, false),
        Field::new("raw_price_source_identity", DataType::Utf8, false),
        Field::new("price_basis", DataType::Utf8, false),
        Field::new("corporate_action_status", DataType::Utf8, false),
        Field::new("capacity_atoms", DataType::Utf8, false),
        Field::new("quantity_scale", DataType::Int64, false),
        Field::new("quantity_increment", DataType::Int64, false),
        Field::new(
            "capacity_completed_at",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("capacity_source_row_id", DataType::Utf8, false),
        Field::new("capacity_source_identity", DataType::Utf8, false),
        Field::new("settlement_currency", DataType::Utf8, false),
        Field::new("currency_source_identity", DataType::Utf8, false),
        Field::new("money_scale", DataType::Int64, false),
        Field::new("money_increment", DataType::Int64, false),
    ]));
    let events = [
        ns("2024-03-08T21:00:00Z"),
        ns("2024-03-11T20:00:00Z"),
        ns("2024-07-03T17:00:00Z"),
        ns("2024-07-05T20:00:00Z"),
    ];
    let available = events.map(|event| event + 1_000_000_000);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![
                "sndk-20240308",
                "sndk-20240311",
                "sndk-20240703",
                "sndk-20240705",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["execution_1d"; 4])) as ArrayRef,
            Arc::new(StringArray::from(vec!["SNDK"; 4])) as ArrayRef,
            Arc::new(StringArray::from(if foreign_capacity_instrument {
                vec!["SNDK", "OTHER-INSTRUMENT", "SNDK", "SNDK"]
            } else {
                vec!["SNDK"; 4]
            })) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from_iter_values(events).with_timezone("UTC"))
                as ArrayRef,
            Arc::new(
                TimestampNanosecondArray::from_iter_values(available).with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(Int64Array::from(vec![0, 1, 2, 3])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "2024-03-08",
                "2024-03-11",
                "2024-07-03",
                "2024-07-05",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["5000", "5100", "6000", "6200"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![2; 4])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1; 4])) as ArrayRef,
            Arc::new(StringArray::from(vec!["open"; 4])) as ArrayRef,
            Arc::new(StringArray::from(vec!["provider:synthetic:SNDK:raw"; 4])) as ArrayRef,
            Arc::new(StringArray::from(vec!["raw_tradable"; 4])) as ArrayRef,
            Arc::new(StringArray::from(vec!["none"; 4])) as ArrayRef,
            Arc::new(StringArray::from(vec!["0", "100", "100", "100"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![0; 4])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1; 4])) as ArrayRef,
            Arc::new(
                TimestampNanosecondArray::from_iter_values([events[0], events[0], events[1], events[2]])
                .with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "sndk-20240308",
                "sndk-20240308",
                "sndk-20240311",
                "sndk-20240703",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["provider:synthetic:SNDK:volume"; 4])) as ArrayRef,
            Arc::new(StringArray::from(vec!["USD"; 4])) as ArrayRef,
            Arc::new(StringArray::from(vec!["resolver:synthetic:SNDK:USD"; 4])) as ArrayRef,
            Arc::new(Int64Array::from(vec![2; 4])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1; 4])) as ArrayRef,
        ],
    )
    .expect("cash evidence batch");
    let mut writer = ArrowWriter::try_new(File::create(path).expect("cash evidence file"), schema, None)
        .expect("cash evidence writer");
    writer.write(&batch).expect("write cash evidence");
    writer.close().expect("close cash evidence");
}

#[derive(Clone)]
struct QuoteRow {
    quote_row_id: &'static str,
    execution_source_row_id: &'static str,
    stream_id: &'static str,
    symbol: &'static str,
    instrument_id: &'static str,
    session_label: &'static str,
    event_timestamp: &'static str,
    available_timestamp: &'static str,
    external_execution_sequence: i64,
    raw_price_atoms: &'static str,
}

fn quote_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("quote_row_id", DataType::Utf8, false),
        Field::new("execution_source_row_id", DataType::Utf8, false),
        Field::new("stream_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("instrument_id", DataType::Utf8, false),
        Field::new("session_label", DataType::Utf8, false),
        Field::new(
            "quote_event_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "quote_available_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("external_execution_sequence", DataType::Int64, false),
        Field::new("raw_price_atoms", DataType::Utf8, false),
        Field::new("price_scale", DataType::Int64, false),
        Field::new("price_increment", DataType::Int64, false),
        Field::new("price_field", DataType::Utf8, false),
        Field::new("raw_price_source_identity", DataType::Utf8, false),
        Field::new("price_basis", DataType::Utf8, false),
        Field::new("corporate_action_status", DataType::Utf8, false),
    ]))
}

fn quote_table_spec(row_count: usize) -> Value {
    let fields = [
        ("quote_row_id", "utf8", "quote_row_identity"),
        ("execution_source_row_id", "utf8", "execution_row_identity"),
        ("stream_id", "utf8", "execution_stream_identity"),
        ("symbol", "utf8", "instrument_identity"),
        ("instrument_id", "utf8", "instrument_identity"),
        ("session_label", "utf8", "session_identity"),
        ("quote_event_timestamp", "timestamp_ns_utc", "quote_event_time"),
        ("quote_available_timestamp", "timestamp_ns_utc", "quote_available_time"),
        ("external_execution_sequence", "int64", "execution_event_sequence"),
        ("raw_price_atoms", "utf8", "raw_tradable_price_atoms"),
        ("price_scale", "int64", "price_scale"),
        ("price_increment", "int64", "price_increment"),
        ("price_field", "utf8", "raw_price_field"),
        ("raw_price_source_identity", "utf8", "raw_price_source"),
        ("price_basis", "utf8", "price_basis"),
        ("corporate_action_status", "utf8", "corporate_action_status"),
    ];
    json!({
        "table_id": "cash_open_quote_evidence",
        "role": "cash_open_quote_evidence_v1",
        "transport": "parquet",
        "path": "tables/cash_open_quote_evidence.parquet",
        "row_count": row_count,
        "ordered_fields": fields.iter().map(|(name, arrow_type, semantic_role)| json!({
            "name": name,
            "arrow_type": arrow_type,
            "nullable": false,
            "semantic_role": semantic_role,
        })).collect::<Vec<_>>(),
        "logical_rows_hash_algorithm": "arrow-logical-row-sha256.v1",
        "logical_rows_hash": "0".repeat(64),
    })
}

fn write_quotes(path: &Path, rows: &[QuoteRow]) {
    let schema = quote_schema();
    let event = rows.iter().map(|row| ns(row.event_timestamp)).collect::<Vec<_>>();
    let available = rows
        .iter()
        .map(|row| ns(row.available_timestamp))
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.quote_row_id)))
                as ArrayRef,
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.execution_source_row_id),
            )) as ArrayRef,
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.stream_id)))
                as ArrayRef,
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.symbol))) as ArrayRef,
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.instrument_id),
            )) as ArrayRef,
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.session_label),
            )) as ArrayRef,
            Arc::new(
                TimestampNanosecondArray::from_iter_values(event).with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(
                TimestampNanosecondArray::from_iter_values(available).with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|row| row.external_execution_sequence),
            )) as ArrayRef,
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.raw_price_atoms),
            )) as ArrayRef,
            Arc::new(Int64Array::from(vec![2; rows.len()])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1; rows.len()])) as ArrayRef,
            Arc::new(StringArray::from(vec!["open"; rows.len()])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "provider:synthetic:SNDK:open-quote";
                rows.len()
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["raw_tradable"; rows.len()])) as ArrayRef,
            Arc::new(StringArray::from(vec!["none"; rows.len()])) as ArrayRef,
        ],
    )
    .expect("open quote batch");
    let mut writer = ArrowWriter::try_new(File::create(path).expect("quote evidence file"), schema, None)
        .expect("quote evidence writer");
    writer.write(&batch).expect("write quote evidence");
    writer.close().expect("close quote evidence");
}

fn quote_descriptor(root: &Path, relative_path: &str, hash: &str, quotes: &[QuoteRow]) -> Value {
    let session_windows = quotes
        .iter()
        .map(|quote| quote.session_label)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|session_label| json!({"session_label":session_label}))
        .collect::<Vec<_>>();
    json!({
        "artifact_root": root.to_string_lossy(),
        "artifact_relative_path": relative_path,
        "content_hash": hash,
        "capability": {
            "ownership_token": "synthetic-open-quotes",
            "allocator_root": root.to_string_lossy(),
            "artifact_relative_path": relative_path,
            "expected_hash": hash
        },
        "metadata_accounting": {
            "reserved_rows": quotes.len(),
            "reserved_encoded_bytes": 4096,
            "reservation_phase": "before_python_materialization"
        },
        "provider_id": "synthetic-fixture",
        "connector_id": "synthetic-open-quote-v1",
        "source_identity": {"kind": "synthetic_open_quote", "id": "synthetic-SNDK-2024-07-03"},
        "session_windows": session_windows,
        "calendar_rules_version": "fixture-v1"
    })
}

struct SealCase {
    _allocator: TempDir,
    _output: TempDir,
    input: MarketDataBundleV3AtomicIngressSealInput,
}

fn seal_case(quotes: &[QuoteRow]) -> SealCase {
    seal_case_with_foreign_capacity_instrument(quotes, false)
}

fn seal_case_with_foreign_capacity_instrument(
    quotes: &[QuoteRow],
    foreign_capacity_instrument: bool,
) -> SealCase {
    let allocator = tempfile::tempdir().expect("synthetic quote allocator");
    let tables = allocator.path().join("tables");
    std::fs::create_dir(&tables).expect("quote tables dir");
    let fixture_tables = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1/tables");
    for name in ["execution_rows.parquet", "reference_market_direction.parquet"] {
        std::fs::copy(fixture_tables.join(name), tables.join(name)).expect("copy daily parent fixture");
    }
    let cash_path = tables.join("cash_execution_evidence.parquet");
    write_cash_evidence(&cash_path, foreign_capacity_instrument);
    let quote_path = tables.join("cash_open_quote_evidence.parquet");
    write_quotes(&quote_path, quotes);

    let output = tempfile::tempdir().expect("quote seal output");
    let publish_root = output.path().join("publish");
    std::fs::create_dir(&publish_root).expect("publish root");
    let mut manifest_value: Value =
        serde_json::from_str(MARKET_DATA_BUNDLE_FIXTURE).expect("v3 manifest fixture");
    let mut cash_table: Value = serde_json::from_str(CASH_EVIDENCE_FIXTURE)
        .expect("cash evidence fixture JSON");
    cash_table["table"]["row_count"] = json!(4);
    manifest_value["tables"]["cash_execution_evidence"] = cash_table["table"].clone();
    manifest_value["tables"]["cash_open_quote_evidence"] = quote_table_spec(quotes.len());
    manifest_value["lineage"]["source_units"]["cash_execution_evidence"] = json!([{
        "kind":"file_chunk", "unit_id":"fixture-cash-capacity", "ordinal":1,
        "logical_rows_hash":"0".repeat(64)
    }]);
    manifest_value["lineage"]["source_units"]["cash_open_quote_evidence"] = json!([{
        "kind":"file_chunk", "unit_id":"fixture-open-quotes", "ordinal":1,
        "logical_rows_hash":"0".repeat(64)
    }]);
    let draft: MarketDataBundleV3 = serde_json::from_value(manifest_value)
        .expect("quote table is part of the versioned v3 manifest contract");

    let execution_windows = json!([
        {"session_label":"2024-03-08","open_timestamp":"2024-03-08T14:30:00Z","close_timestamp":"2024-03-08T21:00:00Z"},
        {"session_label":"2024-03-11","open_timestamp":"2024-03-11T13:30:00Z","close_timestamp":"2024-03-11T20:00:00Z"},
        {"session_label":"2024-07-03","open_timestamp":"2024-07-03T13:30:00Z","close_timestamp":"2024-07-03T17:00:00Z"},
        {"session_label":"2024-07-05","open_timestamp":"2024-07-05T13:30:00Z","close_timestamp":"2024-07-05T20:00:00Z"}
    ]);
    let reference_windows = json!([
        {"session_label":"2024-03-08","open_timestamp":"2024-03-08T00:00:00Z","close_timestamp":"2024-03-08T06:30:00Z"},
        {"session_label":"2024-03-11","open_timestamp":"2024-03-11T00:00:00Z","close_timestamp":"2024-03-11T06:30:00Z"},
        {"session_label":"2024-07-03","open_timestamp":"2024-07-03T00:00:00Z","close_timestamp":"2024-07-03T06:30:00Z"},
        {"session_label":"2024-07-04","open_timestamp":"2024-07-04T00:00:00Z","close_timestamp":"2024-07-04T06:30:00Z"},
        {"session_label":"2024-07-05","open_timestamp":"2024-07-05T00:00:00Z","close_timestamp":"2024-07-05T06:30:00Z"}
    ]);
    let execution_path = tables.join("execution_rows.parquet");
    let reference_path = tables.join("reference_market_direction.parquet");
    let request_value = json!({
        "schema_version":"market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": descriptor(allocator.path(), "tables/execution_rows.parquet", &file_hash(&execution_path), "quote-execution", 4, execution_windows, None),
        "reference_artifacts": [descriptor(allocator.path(), "tables/reference_market_direction.parquet", &file_hash(&reference_path), "quote-reference", 5, reference_windows, Some(json!({"schema_version":"external_feature_time.v1","feature_id":"reference_market_direction"})))],
        "cash_evidence_artifact": descriptor(allocator.path(), "tables/cash_execution_evidence.parquet", &file_hash(&cash_path), "quote-capacity", 4, json!([{"session_label":"2024-03-08"}]), None),
        "cash_open_quote_artifact": quote_descriptor(allocator.path(), "tables/cash_open_quote_evidence.parquet", &file_hash(&quote_path), quotes),
        "aggregate_metadata":{"reserved_rows":9 + quotes.len(),"reserved_encoded_bytes":16384,"max_rows":32768,"max_encoded_bytes":67108864,"reservation_mode":"streaming_before_materialize"}
    });
    let request: MarketDataBundleV3AtomicIngressSealRequest = serde_json::from_value(request_value)
        .expect("atomic quote evidence descriptor is part of the versioned ingress contract");
    let input = MarketDataBundleV3AtomicIngressSealInput {
        request,
        draft_manifest: draft,
        output_root: publish_root.to_string_lossy().into_owned(),
        batch_rows: 2,
    };
    SealCase {
        _allocator: allocator,
        _output: output,
        input,
    }
}

fn descriptor(
    root: &Path,
    relative_path: &str,
    content_hash: &str,
    token: &str,
    reserved_rows: usize,
    session_windows: Value,
    feature_spec: Option<Value>,
) -> Value {
    let mut descriptor = json!({
        "artifact_root": root.to_string_lossy(),
        "artifact_relative_path": relative_path,
        "content_hash": content_hash,
        "capability": {
            "ownership_token": token,
            "allocator_root": root.to_string_lossy(),
            "artifact_relative_path": relative_path,
            "expected_hash": content_hash
        },
        "metadata_accounting": {
            "reserved_rows": reserved_rows,
            "reserved_encoded_bytes": 4096,
            "reservation_phase": "before_python_materialization"
        },
        "provider_id": "synthetic-fixture",
        "connector_id": "synthetic-fixture-v1",
        "source_identity": {"kind":"synthetic_fixture", "id":token},
        "session_windows": session_windows,
        "calendar_rules_version": "fixture-v1"
    });
    if let Some(feature) = feature_spec {
        descriptor["feature_spec"] = feature;
        descriptor
            .as_object_mut()
            .expect("descriptor object")
            .remove("provider_id");
    }
    descriptor
}

fn open_quote(event: &'static str, available: &'static str) -> QuoteRow {
    QuoteRow {
        quote_row_id: "synthetic-sndk-open-20240703",
        execution_source_row_id: "sndk-20240703",
        stream_id: "execution_1d",
        symbol: "SNDK",
        instrument_id: "SNDK",
        session_label: "2024-07-03",
        event_timestamp: event,
        available_timestamp: available,
        external_execution_sequence: 3,
        raw_price_atoms: "6000",
    }
}

fn timestamp_for_row(path: &Path, id_column: &str, id: &str, time_column: &str) -> i64 {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).expect("table file"))
        .expect("parquet reader builder")
        .build()
        .expect("parquet reader");
    for batch in reader {
        let batch = batch.expect("parquet record batch");
        let ids = batch
            .column_by_name(id_column)
            .expect("id column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string id column");
        let timestamps = batch
            .column_by_name(time_column)
            .expect("timestamp column")
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("nanosecond timestamp column");
        for row in 0..batch.num_rows() {
            if ids.value(row) == id {
                return timestamps.value(row);
            }
        }
    }
    panic!("row {id} missing from {}", path.display());
}

fn string_for_row(path: &Path, id_column: &str, id: &str, value_column: &str) -> String {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).expect("table file"))
        .expect("parquet reader builder")
        .build()
        .expect("parquet reader");
    for batch in reader {
        let batch = batch.expect("parquet record batch");
        let ids = batch
            .column_by_name(id_column)
            .expect("id column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string id column");
        let values = batch
            .column_by_name(value_column)
            .expect("value column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string value column");
        for row in 0..batch.num_rows() {
            if ids.value(row) == id {
                return values.value(row).to_string();
            }
        }
    }
    panic!("row {id} missing from {}", path.display());
}

#[test]
fn atomic_seal_accepts_open_quote_at_open_while_daily_parent_remains_close_available() {
    let quote = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z");
    let case = seal_case(std::slice::from_ref(&quote));
    let report = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect("independent open quote evidence should seal beside its close-available parent");
    assert_eq!(report.status, "pass");

    let root = PathBuf::from(&report.bundle_root);
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(root.join("manifest.json")).expect("sealed manifest"),
    )
    .expect("sealed quote manifest");
    let manifest_value = serde_json::to_value(&manifest).expect("manifest JSON");
    assert_eq!(manifest_value["tables"]["cash_open_quote_evidence"]["role"], "cash_open_quote_evidence_v1");
    assert_eq!(manifest_value["tables"]["cash_open_quote_evidence"]["row_count"], 1);

    let sealed_execution = root.join(
        manifest_value["tables"]["execution_rows"]["path"]
            .as_str()
            .expect("execution path"),
    );
    assert_eq!(
        timestamp_for_row(
            &sealed_execution,
            "source_row_id",
            "sndk-20240703",
            "available_timestamp",
        ),
        ns("2024-07-03T17:00:01Z"),
        "the daily parent remains available at bar close plus one second",
    );
    let sealed_quote = root.join(
        manifest_value["tables"]["cash_open_quote_evidence"]["path"]
            .as_str()
            .expect("quote evidence path"),
    );
    assert_eq!(
        timestamp_for_row(
            &sealed_quote,
            "quote_row_id",
            quote.quote_row_id,
            "quote_available_timestamp",
        ),
        ns("2024-07-03T13:30:00Z"),
    );
    let replay = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest,
        bundle_root: report.bundle_root,
        batch_rows: 2,
    })
    .expect("sealed parent and independent quote evidence replay");
    assert_eq!(replay.status, "pass");
}

#[test]
fn atomic_seal_rejects_quote_available_only_after_the_open_event() {
    let quote = open_quote("2024-07-03T13:30:00Z", "2024-07-03T17:00:01Z");
    let case = seal_case(std::slice::from_ref(&quote));
    let error = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect_err("late daily-row availability cannot be relabeled as open quote availability");
    assert!(
        format!("{error:?}").to_ascii_lowercase().contains("available")
            || format!("{error:?}").to_ascii_lowercase().contains("quote"),
        "expected quote availability rejection, got {error:?}"
    );
}

#[test]
fn atomic_seal_rejects_quote_available_before_its_open_event() {
    let quote = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:29:59Z");
    let case = seal_case(std::slice::from_ref(&quote));
    let error = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect_err("quote availability cannot precede its observed open event");
    assert!(
        format!("{error:?}").to_ascii_lowercase().contains("available")
            || format!("{error:?}").to_ascii_lowercase().contains("quote"),
        "expected pre-event quote availability rejection, got {error:?}"
    );
}

#[test]
fn atomic_seal_allows_historical_quote_on_zero_self_capacity_warmup_row() {
    let mut quote = open_quote("2024-03-08T14:30:00Z", "2024-03-08T14:30:00Z");
    quote.quote_row_id = "synthetic-sndk-open-20240308";
    quote.execution_source_row_id = "sndk-20240308";
    quote.session_label = "2024-03-08";
    quote.external_execution_sequence = 0;
    let case = seal_case(std::slice::from_ref(&quote));
    let report = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect("the warmup row may carry historical quote evidence");
    let root = PathBuf::from(&report.bundle_root);
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(root.join("manifest.json")).expect("sealed manifest"),
    )
    .expect("sealed quote manifest");
    let manifest_value = serde_json::to_value(&manifest).expect("manifest JSON");
    let cash_path = root.join(
        manifest_value["tables"]["cash_execution_evidence"]["path"]
            .as_str()
            .expect("cash evidence path"),
    );
    assert_eq!(
        string_for_row(
            &cash_path,
            "source_row_id",
            "sndk-20240308",
            "capacity_atoms",
        ),
        "0",
        "the warmup quote cannot mint fill capacity",
    );
    assert_eq!(
        string_for_row(
            &cash_path,
            "source_row_id",
            "sndk-20240308",
            "capacity_source_row_id",
        ),
        "sndk-20240308",
        "the parent remains a self-capacity sentinel",
    );
    let replay = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest,
        bundle_root: report.bundle_root,
        batch_rows: 2,
    })
    .expect("historical quote may replay without changing the zero-capacity sentinel");
    assert_eq!(replay.status, "pass");
}

#[test]
fn atomic_seal_rejects_quote_parent_that_disagrees_with_session_identity() {
    let mut quote = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z");
    quote.execution_source_row_id = "sndk-20240705";
    let case = seal_case(std::slice::from_ref(&quote));
    let error = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect_err("quote parent row must agree on session/open identity");
    assert!(
        format!("{error:?}").to_ascii_lowercase().contains("quote")
            || format!("{error:?}").to_ascii_lowercase().contains("execution"),
        "expected cross-table parent rejection, got {error:?}"
    );
}

#[test]
fn atomic_seal_rejects_duplicate_quote_observation_ids() {
    let quote = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z");
    let mut duplicate = quote.clone();
    duplicate.external_execution_sequence = 4;
    let case = seal_case(&[quote, duplicate]);
    let error = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect_err("quote observation ID is unique within its sealed table");
    assert!(
        format!("{error:?}").to_ascii_lowercase().contains("duplicate")
            || format!("{error:?}").to_ascii_lowercase().contains("quote"),
        "expected duplicate quote identity rejection, got {error:?}"
    );
}

#[test]
fn atomic_seal_rejects_prior_capacity_from_another_instrument() {
    let quote = open_quote("2024-07-03T13:30:00Z", "2024-07-03T13:30:00Z");
    let case = seal_case_with_foreign_capacity_instrument(std::slice::from_ref(&quote), true);
    let error = seal_market_data_bundle_v3_atomic_ingress(case.input)
        .expect_err("prior capacity ancestry must remain bound to the quote instrument");
    assert!(
        format!("{error:?}").to_ascii_lowercase().contains("capacity")
            || format!("{error:?}").to_ascii_lowercase().contains("quote"),
        "expected cross-instrument capacity rejection, got {error:?}"
    );
}

#[path = "v230_cash_v2_quote_runtime.rs"]
mod v230_cash_v2_quote_runtime;

#[path = "v230_cash_v3_bar_open_proxy_causality.rs"]
mod v230_cash_v3_bar_open_proxy_causality;
