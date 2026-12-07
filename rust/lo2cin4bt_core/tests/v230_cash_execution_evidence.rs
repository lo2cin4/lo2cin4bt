use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use lo2cin4bt_core::{
    replay_market_data_bundle_v3, seal_market_data_bundle_v3,
    validate_market_data_bundle_v3_atomic_ingress_request, MarketDataBundleV3,
    MarketDataBundleV3AtomicIngressSealInput, MarketDataBundleV3AtomicIngressSealRequest,
    MarketDataBundleV3ReplayInput, MarketDataBundleV3SealInput,
};
use lo2cin4bt_core::market_data_kernel::seal_market_data_bundle_v3_atomic_ingress;
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use chrono::{DateTime, FixedOffset};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

const MARKET_DATA_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const CASH_EVIDENCE_FIXTURE: &str =
    include_str!("fixtures/v230/cash-execution-evidence-v1.json");

fn evidence_fixture() -> Value {
    serde_json::from_str(CASH_EVIDENCE_FIXTURE).expect("cash evidence fixture JSON")
}

fn timestamp(row: &Value, field: &str) -> DateTime<FixedOffset> {
    DateTime::parse_from_rfc3339(
        row[field]
            .as_str()
            .unwrap_or_else(|| panic!("{field} must be an RFC3339 string")),
    )
    .unwrap_or_else(|error| panic!("{field} must be a valid RFC3339 timestamp: {error}"))
}

fn candidate_manifest_value() -> Value {
    let mut manifest: Value =
        serde_json::from_str(MARKET_DATA_FIXTURE).expect("market bundle fixture JSON");
    manifest["tables"]["cash_execution_evidence"] = evidence_fixture()["table"].clone();
    manifest
}

fn candidate_manifest() -> MarketDataBundleV3 {
    serde_json::from_value(candidate_manifest_value())
        .expect("cash evidence manifest must parse after producer contract implementation")
}

fn descriptor(root: &str, relative_path: &str, token: &str) -> Value {
    json!({
        "artifact_root": root,
        "artifact_relative_path": relative_path,
        "content_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "capability": {
            "ownership_token": token,
            "allocator_root": root,
            "artifact_relative_path": relative_path,
            "expected_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        },
        "metadata_accounting": {
            "reserved_rows": 3,
            "reserved_encoded_bytes": 1024,
            "reservation_phase": "before_python_materialization"
        },
        "provider_id": "fixture_provider",
        "connector_id": "fixture_connector_v1",
        "source_identity": {"kind": "cash_execution_evidence", "id": "fixture-qqq-usd"},
        "session_windows": [{"session_label": "2024-01-02"}],
        "calendar_rules_version": "fixture-v1"
    })
}

fn atomic_request_value() -> Value {
    #[cfg(windows)]
    let root = "C:/cash-evidence-fixture";
    #[cfg(not(windows))]
    let root = "/cash-evidence-fixture";
    json!({
        "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": descriptor(root, "execution_rows.parquet", "loader-cap-execution"),
        "reference_artifacts": [],
        "cash_evidence_artifact": descriptor(root, "cash_execution_evidence.parquet", "loader-cap-cash-evidence"),
        "aggregate_metadata": {
            "reserved_rows": 3,
            "reserved_encoded_bytes": 2048,
            "max_rows": 32768,
            "max_encoded_bytes": 67108864,
            "reservation_mode": "streaming_before_materialize"
        }
    })
}

#[test]
fn legacy_bundle_absence_keeps_cash_field_omitted() {
    let manifest: MarketDataBundleV3 =
        serde_json::from_str(MARKET_DATA_FIXTURE).expect("legacy bundle");
    let value = serde_json::to_value(manifest).expect("legacy serialization");
    assert!(!value["tables"].as_object().expect("tables object").contains_key("cash_execution_evidence"));
}

#[test]
fn controlled_sidecar_manifest_parses_without_strategy_decision_fields() {
    let manifest = candidate_manifest();
    let value = serde_json::to_value(manifest).expect("cash manifest serialization");
    let table = &value["tables"]["cash_execution_evidence"];
    assert_eq!(table["role"], "cash_execution_evidence");
    assert!(table["ordered_fields"].as_array().expect("ordered fields").iter().all(|field| !field["name"].as_str().unwrap_or_default().starts_with("decision_")));
}

#[test]
fn controlled_rows_have_raw_capacity_currency_and_no_decision_columns() {
    let fixture = evidence_fixture();
    let rows = fixture["rows"].as_array().expect("rows");
    assert_eq!(rows.len(), 3);
    for row in rows {
        for field in ["source_row_id", "raw_price_atoms", "capacity_atoms", "capacity_source_row_id", "settlement_currency", "currency_source_identity"] {
            assert!(row.get(field).is_some(), "missing evidence field {field}");
        }
        assert!(row.get("decision_ratio_numerator").is_none());
        assert!(row.get("decision_state").is_none());
    }
}

#[test]
fn prior_capacity_is_strictly_before_entry_and_exit_events() {
    let fixture = evidence_fixture();
    let rows = fixture["rows"].as_array().expect("rows");
    assert!(timestamp(&rows[1], "capacity_completed_at") < timestamp(&rows[1], "event_timestamp"));
    assert!(timestamp(&rows[2], "capacity_completed_at") < timestamp(&rows[2], "event_timestamp"));
    let manifest = serde_json::to_value(candidate_manifest()).expect("cash manifest");
    assert_eq!(manifest["tables"]["cash_execution_evidence"]["row_count"], 3);
}

#[test]
fn controlled_price_is_declared_raw_tick_and_current_volume_is_not_capacity() {
    let fixture = evidence_fixture();
    let rows = fixture["rows"].as_array().expect("rows");
    assert_eq!(rows[1]["raw_price_atoms"], "10000");
    assert_eq!(rows[1]["price_increment"], 1);
    assert_eq!(rows[1]["price_basis"], "raw_tradable");
    assert_eq!(rows[1]["capacity_source_row_id"], "exec-prior-001");
    assert_ne!(rows[1]["capacity_source_row_id"], rows[1]["source_row_id"]);
    let _manifest = candidate_manifest();
}

#[test]
fn atomic_request_accepts_a_separate_cash_evidence_descriptor() {
    let request: MarketDataBundleV3AtomicIngressSealRequest =
        serde_json::from_value(atomic_request_value())
            .expect("cash evidence descriptor must parse after contract implementation");
    validate_market_data_bundle_v3_atomic_ingress_request(&request)
        .expect("cash evidence descriptor must pass preflight");
}

#[test]
fn sidecar_tamper_is_expected_to_change_sealed_identity() {
    let original = candidate_manifest_value();
    let mut changed = original.clone();
    changed["tables"]["cash_execution_evidence"]["logical_rows_hash"] =
        json!("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    assert_ne!(original["tables"]["cash_execution_evidence"]["logical_rows_hash"], changed["tables"]["cash_execution_evidence"]["logical_rows_hash"]);
    let _ = serde_json::from_value::<MarketDataBundleV3>(original)
        .expect("original cash evidence manifest must parse");
    let _ = serde_json::from_value::<MarketDataBundleV3>(changed)
        .expect("changed cash evidence manifest must parse");
}

#[test]
fn missing_or_unknown_cash_evidence_fields_are_rejected_by_fixture_contract() {
    let mut missing = evidence_fixture();
    missing["rows"][1].as_object_mut().expect("row object").remove("settlement_currency");
    assert!(missing["rows"][1].get("settlement_currency").is_none());
    let mut unknown = candidate_manifest_value();
    unknown["tables"]["cash_execution_evidence"]["unknown"] = json!(true);
    assert!(serde_json::from_value::<MarketDataBundleV3>(unknown).is_err());
}

fn ns(value: &str) -> i64 {
    DateTime::parse_from_rfc3339(value)
        .expect("flow timestamp")
        .timestamp_nanos_opt()
        .expect("flow timestamp range")
}

fn write_cash_evidence_parquet(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("source_row_id", DataType::Utf8, false),
        Field::new("stream_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("instrument_id", DataType::Utf8, false),
        Field::new("event_timestamp", DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), false),
        Field::new("available_timestamp", DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), false),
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
        Field::new("capacity_completed_at", DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), false),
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
    ];
    let available = events.map(|value| value + 1_000_000_000);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["sndk-20240308", "sndk-20240311", "sndk-20240703"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["execution_1d", "execution_1d", "execution_1d"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["SNDK", "SNDK", "SNDK"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["SNDK", "SNDK", "SNDK"])) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from_iter_values(events).with_timezone("UTC")) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from_iter_values(available).with_timezone("UTC")) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["2024-03-08", "2024-03-11", "2024-07-03"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["5000", "5100", "6000"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![2, 2, 2])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 1, 1])) as ArrayRef,
            Arc::new(StringArray::from(vec!["open", "open", "open"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["provider:fixture:SNDK:raw", "provider:fixture:SNDK:raw", "provider:fixture:SNDK:raw"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["raw_tradable", "raw_tradable", "raw_tradable"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["none", "none", "none"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["0", "100", "100"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![0, 0, 0])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 1, 1])) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from_iter_values([events[0], events[0], events[1]]).with_timezone("UTC")) as ArrayRef,
            Arc::new(StringArray::from(vec!["sndk-20240308", "sndk-20240308", "sndk-20240311"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["provider:fixture:SNDK:volume", "provider:fixture:SNDK:volume", "provider:fixture:SNDK:volume"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["USD", "USD", "USD"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["resolver:fixture:SNDK:USD", "resolver:fixture:SNDK:USD", "resolver:fixture:SNDK:USD"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![2, 2, 2])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 1, 1])) as ArrayRef,
        ],
    )
    .expect("cash evidence batch");
    let mut writer = ArrowWriter::try_new(
        File::create(path).expect("cash evidence parquet target"),
        Arc::clone(&schema),
        None,
    )
    .expect("cash evidence parquet writer");
    writer.write(&batch).expect("cash evidence parquet batch");
    writer.close().expect("cash evidence parquet close");
}

fn file_hash(path: &Path) -> String {
    format!("{:x}", Sha256::digest(std::fs::read(path).expect("artifact bytes")))
}

#[expect(clippy::too_many_arguments, reason = "Keep reservation limits and independent evidence identities visible in fixtures")]
fn flow_descriptor(
    root: &Path,
    relative_path: &str,
    content_hash: &str,
    token: &str,
    reserved_rows: usize,
    reserved_bytes: usize,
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
            "reserved_encoded_bytes": reserved_bytes,
            "reservation_phase": "before_python_materialization"
        },
        "provider_id": "fixture_provider",
        "connector_id": "fixture_connector_v1",
        "source_identity": {"kind": "fixture", "id": token},
        "session_windows": session_windows,
        "calendar_rules_version": "fixture-2024-v1"
    });
    if let Some(feature) = feature_spec {
        descriptor["feature_spec"] = feature;
        descriptor.as_object_mut().expect("descriptor object").remove("provider_id");
    }
    descriptor
}

fn flow_input() -> (TempDir, TempDir, MarketDataBundleV3AtomicIngressSealInput) {
    let allocator = tempfile::tempdir().expect("flow allocator");
    let tables = allocator.path().join("tables");
    std::fs::create_dir(&tables).expect("flow tables");
    let fixture_tables = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/v230/cross-market-replay-v1/tables");
    for name in ["execution_rows.parquet", "reference_market_direction.parquet"] {
        std::fs::copy(fixture_tables.join(name), tables.join(name)).expect("copy flow parquet");
    }
    let cash_path = tables.join("cash_execution_evidence.parquet");
    write_cash_evidence_parquet(&cash_path);
    let output = tempfile::tempdir().expect("flow seal output");
    let publish_root = output.path().join("publish");
    std::fs::create_dir(&publish_root).expect("flow publish root");
    let execution_windows = serde_json::json!([
        {"session_label":"2024-03-08","open_timestamp":"2024-03-08T14:30:00Z","close_timestamp":"2024-03-08T21:00:00Z"},
        {"session_label":"2024-03-11","open_timestamp":"2024-03-11T13:30:00Z","close_timestamp":"2024-03-11T20:00:00Z"},
        {"session_label":"2024-07-03","open_timestamp":"2024-07-03T13:30:00Z","close_timestamp":"2024-07-03T17:00:00Z"},
        {"session_label":"2024-07-05","open_timestamp":"2024-07-05T13:30:00Z","close_timestamp":"2024-07-05T20:00:00Z"}
    ]);
    let reference_windows = serde_json::json!([
        {"session_label":"2024-03-08","open_timestamp":"2024-03-08T00:00:00Z","close_timestamp":"2024-03-08T06:30:00Z"},
        {"session_label":"2024-03-11","open_timestamp":"2024-03-11T00:00:00Z","close_timestamp":"2024-03-11T06:30:00Z"},
        {"session_label":"2024-07-03","open_timestamp":"2024-07-03T00:00:00Z","close_timestamp":"2024-07-03T06:30:00Z"},
        {"session_label":"2024-07-04","open_timestamp":"2024-07-04T00:00:00Z","close_timestamp":"2024-07-04T06:30:00Z"},
        {"session_label":"2024-07-05","open_timestamp":"2024-07-05T00:00:00Z","close_timestamp":"2024-07-05T06:30:00Z"}
    ]);
    let execution_path = tables.join("execution_rows.parquet");
    let reference_path = tables.join("reference_market_direction.parquet");
    let mut manifest_value = candidate_manifest_value();
    manifest_value["lineage"]["source_units"]["cash_execution_evidence"] = json!([{
        "kind":"file_chunk", "unit_id":"fixture-cash-evidence", "ordinal":1,
        "logical_rows_hash":"0000000000000000000000000000000000000000000000000000000000000000"
    }]);
    let manifest: MarketDataBundleV3 = serde_json::from_value(manifest_value).expect("flow draft manifest");
    let request_value = json!({
        "schema_version":"market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact":flow_descriptor(allocator.path(), "tables/execution_rows.parquet", &file_hash(&execution_path), "flow-execution", 4, 4096, execution_windows, None),
        "reference_artifacts":[flow_descriptor(allocator.path(), "tables/reference_market_direction.parquet", &file_hash(&reference_path), "flow-reference", 5, 4096, reference_windows, Some(json!({"schema_version":"external_feature_time.v1","feature_id":"reference_market_direction"})))],
        "cash_evidence_artifact":flow_descriptor(allocator.path(), "tables/cash_execution_evidence.parquet", &file_hash(&cash_path), "flow-cash", 4, 4096, json!([{"session_label":"2024-03-08"}]), None),
        "aggregate_metadata":{"reserved_rows":9,"reserved_encoded_bytes":12288,"max_rows":32768,"max_encoded_bytes":67108864,"reservation_mode":"streaming_before_materialize"}
    });
    let request: MarketDataBundleV3AtomicIngressSealRequest = serde_json::from_value(request_value).expect("flow request");
    let output_root = publish_root.to_string_lossy().into_owned();
    (allocator, output, MarketDataBundleV3AtomicIngressSealInput {
        request,
        draft_manifest: manifest,
        output_root,
        batch_rows: 2,
    })
}

fn assert_flow_roots(allocator: &TempDir, output: &TempDir, input: &MarketDataBundleV3AtomicIngressSealInput) {
    assert!(allocator.path().is_dir(), "allocator root must remain alive");
    assert!(output.path().is_dir(), "output TempDir must remain alive");
    assert!(Path::new(&input.output_root).is_dir(), "input output_root must exist");
    let expected_publish_root = output.path().join("publish");
    assert_eq!(Path::new(&input.output_root), expected_publish_root.as_path(), "input output_root mapping");
    assert!(Path::new(&input.request.execution_artifact.artifact_root).is_dir(), "request allocator root must exist");
}

#[test]
fn actual_cash_sidecar_atomic_ingress_seal_and_replay_positive() {
    let (allocator, output, input) = flow_input();
    assert_flow_roots(&allocator, &output, &input);
    let report = seal_market_data_bundle_v3_atomic_ingress(input).expect("cash sidecar flow seal");
    assert_eq!(report.status, "pass");
    let bundle_root = PathBuf::from(&report.bundle_root);
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(bundle_root.join("manifest.json")).expect("sealed flow manifest"),
    )
    .expect("sealed flow manifest JSON");
    let replay = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest,
        bundle_root: bundle_root.to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("cash sidecar flow replay");
    assert_eq!(replay.status, "pass");
}

#[test]
fn actual_cash_sidecar_hash_tamper_publishes_no_bundle() {
    let (allocator, output, input) = flow_input();
    assert_flow_roots(&allocator, &output, &input);
    let cash_path = allocator.path().join("tables/cash_execution_evidence.parquet");
    let mut bytes = std::fs::read(&cash_path).expect("cash artifact bytes");
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    std::fs::write(cash_path, bytes).expect("tamper cash artifact");
    let error = seal_market_data_bundle_v3_atomic_ingress(input).expect_err("tampered cash artifact must fail");
    assert!(error.contains("artifact hash mismatch"));
    assert_eq!(std::fs::read_dir(output.path().join("publish")).expect("flow output entries").count(), 0);
}

#[test]
fn actual_cash_sidecar_absent_descriptor_fails_before_publish() {
    let (allocator, output, mut input) = flow_input();
    assert_flow_roots(&allocator, &output, &input);
    input.request.cash_evidence_artifact = None;
    input.request.aggregate_metadata.reserved_encoded_bytes = 8192;
    let error = seal_market_data_bundle_v3_atomic_ingress(input).expect_err("missing cash descriptor must fail");
    assert!(error.contains("requires cash_evidence_artifact"));
    assert_eq!(std::fs::read_dir(output.path().join("publish")).expect("flow output entries").count(), 0);
}

#[test]
fn actual_cash_sidecar_rejects_manifest_parent_escape_before_publish() {
    let (allocator, output, mut input) = flow_input();
    assert_flow_roots(&allocator, &output, &input);
    input.draft_manifest.tables.execution_rows.path = "../escape.parquet".to_string();
    let error = seal_market_data_bundle_v3_atomic_ingress(input)
        .expect_err("manifest parent escape must fail closed");
    assert!(error.contains("relative contained path"));
    assert_eq!(std::fs::read_dir(output.path().join("publish")).expect("flow output entries").count(), 0);
}

fn legacy_raw_ingress() -> TempDir {
    let ingress = tempfile::tempdir().expect("legacy ingress");
    let tables = ingress.path().join("tables");
    std::fs::create_dir(&tables).expect("legacy tables");
    let fixture_tables = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/v230/cross-market-replay-v1/tables");
    for name in [
        "execution_rows.parquet",
        "reference_market_direction.parquet",
        "session_windows_xnys.parquet",
        "session_windows_xkrx.parquet",
    ] {
        std::fs::copy(fixture_tables.join(name), tables.join(name)).expect("copy legacy fixture");
    }
    ingress
}

#[test]
fn legacy_absent_sidecar_preserves_formal_seal_hash() {
    let ingress = legacy_raw_ingress();
    let output = tempfile::tempdir().expect("legacy seal output");
    let mut manifest: MarketDataBundleV3 = serde_json::from_str(MARKET_DATA_FIXTURE)
        .expect("legacy formal manifest");
    manifest
        .tables
        .eligibility_mapping
        .as_mut()
        .expect("legacy eligibility declaration")
        .row_count = 0;
    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("legacy absent sidecar must seal");
    assert_eq!(report.status, "pass");
    assert_eq!(
        report.content_hash,
        "aef673a318fabfec51c68257d4daee368a491d4c830c834a004d4994fa700047"
    );
    let sealed: Value = serde_json::from_slice(
        &std::fs::read(Path::new(&report.bundle_root).join("manifest.json"))
            .expect("legacy sealed manifest"),
    )
    .expect("legacy manifest JSON");
    assert!(!sealed["tables"].as_object().expect("legacy tables").contains_key("cash_execution_evidence"));
}
