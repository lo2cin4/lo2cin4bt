use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use lo2cin4bt_core::market_data_kernel::{
    replay_market_data_bundle_v3, seal_market_data_bundle_v3, AvailabilityIdentity,
    ExternalFeatureSourceIdentity, MarketDataBundleV3, MarketDataBundleV3ReplayInput,
    MarketDataBundleV3SealInput, ReferenceSource, TableSpec,
};
use lo2cin4bt_core::{
    handle_engine_service_request, EngineRequestV2, EngineResourceBudget, EngineServiceCommand,
    EngineServiceRequest, EngineServiceStatus, ENGINE_SERVICE_PROTOCOL_VERSION,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

const MANIFEST_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const ENGINE_REQUEST_FIXTURES: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const LOGICAL_ROW_DOMAIN: &[u8] = b"lo2cin4bt.arrow-logical-row-sha256.v1\0";
const NS_PER_SECOND: i64 = 1_000_000_000;
const MAX_AGE_MALFORMED: &str = "reference_max_age_duration_malformed";
const MAX_AGE_ZERO: &str = "reference_max_age_duration_zero";
const MAX_AGE_OVERFLOW: &str = "reference_max_age_duration_overflow";

#[derive(Clone, Copy, Debug)]
enum ReferenceSourceKind {
    Provider,
    LocalFile,
}

#[derive(Clone, Copy, Debug)]
enum MappingMutation {
    Eligible,
    Reason,
    EligibleReason,
    SelectedAvailableTimestamp,
}

#[derive(Debug)]
struct MappingEvidence {
    source_row_id: String,
    selected_available_ns: i64,
    destination_open_ns: Option<i64>,
    eligible: bool,
    reason: String,
}

#[derive(Debug)]
struct SealedBundle {
    _output: TempDir,
    manifest: MarketDataBundleV3,
    root: PathBuf,
    peak_batch_rows: usize,
}

fn fixture_tables() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1/tables")
}

fn raw_ingress() -> TempDir {
    let ingress = tempfile::tempdir().expect("raw ingress tempdir");
    let target = ingress.path().join("tables");
    std::fs::create_dir(&target).expect("raw ingress tables");
    for name in [
        "execution_rows.parquet",
        "reference_market_direction.parquet",
        "session_windows_xnys.parquet",
        "session_windows_xkrx.parquet",
    ] {
        std::fs::copy(fixture_tables().join(name), target.join(name))
            .expect("copy raw ingress table");
    }
    assert!(
        !target.join("eligibility_mapping.parquet").exists(),
        "the freshness contract must not receive a Python-produced mapping"
    );
    ingress
}

fn draft_manifest() -> MarketDataBundleV3 {
    let mut manifest: MarketDataBundleV3 =
        serde_json::from_str(MANIFEST_FIXTURE).expect("v3 draft manifest");
    manifest
        .tables
        .eligibility_mapping
        .as_mut()
        .expect("eligibility declaration")
        .row_count = 0;
    manifest
}

fn rehash_engine_request(mut request: Value) -> Value {
    request["request_hash"] = json!("");
    let mut typed: EngineRequestV2 =
        serde_json::from_value(request).expect("freshness EngineRequest must deserialize");
    typed.request_hash = typed.computed_hash().expect("freshness request hash");
    serde_json::to_value(typed).expect("freshness EngineRequest serialization")
}

fn freshness_engine_request(manifest: &MarketDataBundleV3) -> Value {
    let fixture: Value =
        serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("EngineRequest fixture");
    let mut request = fixture["requests"][0].clone();
    if let Some(simulation) = request["simulation"].as_object_mut() {
        simulation.remove("cash_quantity_capability");
        simulation.remove("instrument_terms");
    }
    if let Some(account) = request["simulation"]["account"].as_object_mut() {
        account.insert("starting_balance".to_string(), json!(100.0));
        account.remove("starting_balance_atoms");
        account.remove("dividend_settlement_policy");
        account.remove("dividend_reinvestment_policy");
    }
    let strategy_id = "reference-freshness-review:single_backtest:fixed";
    request["request_id"] = json!(strategy_id);
    request["strategy"]["base_strategy_id"] = json!("reference-freshness-review");
    request["strategy"]["strategy_id"] = json!(strategy_id);
    request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    request["strategy"]["profile_contract"]["holdings_cap"] = json!(1);
    request["strategy"]["profile_contract"]["ranking_key"] = json!("reference_market_direction");
    request["strategy"]["decision_plan"]["computed_fields"] = json!([]);
    request["strategy"]["decision_plan"]["selection"] = json!({
        "eligible": {"field": "close", "op": "gt", "value": 0.0},
        "rank_by": "reference_market_direction",
        "top_n": 1,
        "rank_order": "desc"
    });
    request["strategy"]["decision_plan"]["allocation"]["position_limit"] = json!(1.0);
    request["strategy"]["decision_plan"]["required_operations"] =
        json!(["calendar.every_session", "gt"]);
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["universe_config"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    let mut feature_identity = serde_json::to_value(
        &manifest
            .reference_streams
            .first()
            .expect("reference stream")
            .feature_identity,
    )
    .expect("reference feature identity");
    feature_identity["availability"]["display_value"] = json!("Freshness review explicit max_age");
    request["data_requirements"]["external_features"] = json!([feature_identity]);
    request["simulation"]["risk"]["max_positions"] = json!(1);
    rehash_engine_request(request)
}

fn execute_freshness_request(manifest: &MarketDataBundleV3, root: &Path) -> Value {
    let response = handle_engine_service_request(EngineServiceRequest {
        protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
        request_id: "reference-freshness-review-service".to_string(),
        command: EngineServiceCommand::ExecuteEngineRequest,
        operation: None,
        payload: json!({
            "engine_request": freshness_engine_request(manifest),
            "market_data_bundle": manifest,
            "market_data_bundle_root": root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
        deadline_unix_ms: None,
        resource_budget: EngineResourceBudget {
            max_payload_bytes: None,
            max_operation_ms: None,
        },
    });
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "public freshness execution failed: {:?}",
        response.error
    );
    response.result.expect("public freshness result")
}

fn set_max_age(identity: &mut AvailabilityIdentity, value: &str) {
    match identity {
        AvailabilityIdentity::ProviderSessionClosePlusAssumedLag { max_age, .. }
        | AvailabilityIdentity::ProviderBarClosePlusAssumedLag { max_age, .. }
        | AvailabilityIdentity::ExplicitColumn { max_age, .. } => {
            *max_age = value.to_string();
        }
    }
}

fn set_stream_max_age(manifest: &mut MarketDataBundleV3, index: usize, value: &str) {
    let stream = manifest
        .reference_streams
        .get_mut(index)
        .expect("reference stream");
    set_max_age(&mut stream.availability_identity, value);
    set_max_age(&mut stream.feature_identity.availability, value);
}

fn configure_local_file(manifest: &mut MarketDataBundleV3) {
    let stream = manifest
        .reference_streams
        .first_mut()
        .expect("one reference stream");
    stream.source = ReferenceSource::LocalFile {
        path: "reference_market_direction.csv".to_string(),
        event_time_column: "event_timestamp".to_string(),
        available_time_column: "available_timestamp".to_string(),
    };
    stream.feature_identity.source = ExternalFeatureSourceIdentity::LocalFile {
        path: "reference_market_direction.csv".to_string(),
        event_time_column: "event_timestamp".to_string(),
        available_time_column: "available_timestamp".to_string(),
    };
    stream.availability_identity = AvailabilityIdentity::ExplicitColumn {
        lag: "PT0S".to_string(),
        lag_semantics: "not_applicable_explicit_column".to_string(),
        identity_component: "explicit_available_time".to_string(),
        event_time_field: "event_timestamp".to_string(),
        available_time_field: "available_timestamp".to_string(),
        max_age: "P1D".to_string(),
    };
    stream.feature_identity.availability = stream.availability_identity.clone();
    stream.connector_id = "csv_rust_v1".to_string();
    let lineage = manifest
        .lineage
        .references
        .get_mut(&stream.feature_id)
        .expect("reference lineage");
    lineage.connector_id = "csv_rust_v1".to_string();
    lineage.availability_model = "explicit_column:PT0S:explicit_available_time".to_string();
}

fn timestamp_ns(value: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(value)
        .expect("RFC3339 timestamp")
        .timestamp_nanos_opt()
        .expect("nanosecond timestamp")
}

fn rewrite_reference_available_timestamp(
    ingress: &TempDir,
    source_session_label: &str,
    replacement_ns: i64,
) {
    let path = ingress
        .path()
        .join("tables/reference_market_direction.parquet");
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(&path).expect("reference source"))
            .expect("reference reader");
    let schema = builder.schema().clone();
    let session_index = schema
        .index_of("source_session_label")
        .expect("source session field");
    let available_index = schema
        .index_of("available_timestamp")
        .expect("available timestamp field");
    let mut found = false;
    let mut batches = builder
        .build()
        .expect("reference batches")
        .collect::<Result<Vec<_>, _>>()
        .expect("read reference batches");
    for batch in &mut batches {
        let sessions = batch
            .column(session_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("session strings");
        let available = batch
            .column(available_index)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("available timestamps");
        let replacements = (0..batch.num_rows())
            .map(|row| {
                if sessions.value(row) == source_session_label {
                    found = true;
                    replacement_ns
                } else {
                    available.value(row)
                }
            })
            .collect::<Vec<_>>();
        let mut columns = batch.columns().to_vec();
        columns[available_index] =
            Arc::new(TimestampNanosecondArray::from_iter_values(replacements).with_timezone("UTC"))
                as ArrayRef;
        *batch =
            RecordBatch::try_new(Arc::clone(&schema), columns).expect("rewritten reference batch");
    }
    assert!(found, "target source session must exist");
    let mut writer = ArrowWriter::try_new(
        File::create(&path).expect("reference target"),
        Arc::clone(&schema),
        None,
    )
    .expect("reference writer");
    for batch in batches {
        writer.write(&batch).expect("write reference batch");
    }
    writer.close().expect("close reference writer");
}

fn append_local_reference_candidate(
    ingress: &TempDir,
    source_session_label: &str,
    source_row_id: &str,
    event_ns: i64,
    available_ns: i64,
) {
    let path = ingress
        .path()
        .join("tables/reference_market_direction.parquet");
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(&path).expect("reference source"))
            .expect("reference reader");
    let schema = builder.schema().clone();
    let mut feature_ids = Vec::new();
    let mut symbols = Vec::new();
    let mut values = Vec::new();
    let mut events = Vec::new();
    let mut available = Vec::new();
    let mut sessions = Vec::new();
    let mut row_ids = Vec::new();
    for batch in builder.build().expect("reference batches") {
        let batch = batch.expect("reference batch");
        let strings = |name: &str| {
            batch
                .column(schema.index_of(name).expect("string field"))
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("string values")
        };
        let timestamps = |name: &str| {
            batch
                .column(schema.index_of(name).expect("timestamp field"))
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("timestamp values")
        };
        feature_ids.extend(
            strings("feature_id")
                .iter()
                .map(|value| value.expect("feature_id").to_string()),
        );
        symbols.extend(
            strings("symbol")
                .iter()
                .map(|value| value.expect("symbol").to_string()),
        );
        values.extend(
            batch
                .column(schema.index_of("value").expect("value field"))
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("feature values")
                .iter()
                .map(|value| value.expect("feature value")),
        );
        events.extend(
            timestamps("event_timestamp")
                .iter()
                .map(|value| value.expect("event timestamp")),
        );
        available.extend(
            timestamps("available_timestamp")
                .iter()
                .map(|value| value.expect("available timestamp")),
        );
        sessions.extend(
            strings("source_session_label")
                .iter()
                .map(|value| value.expect("source session").to_string()),
        );
        row_ids.extend(
            strings("source_row_id")
                .iter()
                .map(|value| value.expect("source row id").to_string()),
        );
    }
    feature_ids.push("reference_market_direction".to_string());
    symbols.push("^KS11".to_string());
    values.push(1.0);
    events.push(event_ns);
    available.push(available_ns);
    sessions.push(source_session_label.to_string());
    row_ids.push(source_row_id.to_string());

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(feature_ids)) as ArrayRef,
            Arc::new(StringArray::from(symbols)) as ArrayRef,
            Arc::new(Float64Array::from(values)) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from_iter_values(events).with_timezone("UTC"))
                as ArrayRef,
            Arc::new(TimestampNanosecondArray::from_iter_values(available).with_timezone("UTC"))
                as ArrayRef,
            Arc::new(StringArray::from(sessions)) as ArrayRef,
            Arc::new(StringArray::from(row_ids)) as ArrayRef,
        ],
    )
    .expect("reference rows with cutoff-conflict candidate");
    let mut writer = ArrowWriter::try_new(
        File::create(&path).expect("reference target"),
        Arc::clone(&schema),
        None,
    )
    .expect("reference writer");
    writer.write(&batch).expect("write reference batch");
    writer.close().expect("close reference writer");
}

fn add_second_reference(ingress: &TempDir, manifest: &mut MarketDataBundleV3, max_age: &str) {
    let source_path = ingress
        .path()
        .join("tables/reference_market_direction.parquet");
    let target_path = ingress
        .path()
        .join("tables/reference_market_direction_alt.parquet");
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(source_path).expect("first reference source"),
    )
    .expect("first reference reader");
    let schema = builder.schema().clone();
    let feature_index = schema.index_of("feature_id").expect("feature id field");
    let mut writer = ArrowWriter::try_new(
        File::create(target_path).expect("second reference target"),
        Arc::clone(&schema),
        None,
    )
    .expect("second reference writer");
    for batch in builder.build().expect("first reference batches") {
        let batch = batch.expect("first reference batch");
        let mut columns = batch.columns().to_vec();
        columns[feature_index] = Arc::new(StringArray::from_iter_values(
            (0..batch.num_rows()).map(|_| "reference_market_direction_alt"),
        )) as ArrayRef;
        writer
            .write(
                &RecordBatch::try_new(Arc::clone(&schema), columns)
                    .expect("second reference batch"),
            )
            .expect("write second reference");
    }
    writer.close().expect("close second reference");

    let mut stream = manifest.reference_streams[0].clone();
    stream.feature_id = "reference_market_direction_alt".to_string();
    stream.feature_identity.feature_id = stream.feature_id.clone();
    stream.table = stream.feature_id.clone();
    set_max_age(&mut stream.availability_identity, max_age);
    set_max_age(&mut stream.feature_identity.availability, max_age);
    manifest.reference_streams.push(stream);

    let mut table = manifest.tables.reference_rows["reference_market_direction"].clone();
    table.table_id = "reference_rows.reference_market_direction_alt".to_string();
    table.path = "tables/reference_market_direction_alt.parquet".to_string();
    manifest
        .tables
        .reference_rows
        .insert("reference_market_direction_alt".to_string(), table);
    let lineage = manifest.lineage.references["reference_market_direction"].clone();
    manifest
        .lineage
        .references
        .insert("reference_market_direction_alt".to_string(), lineage);
    let mut source_units =
        manifest.lineage.source_units["reference_rows.reference_market_direction"].clone();
    source_units[0].unit_id = "fixture-reference-market-direction-alt".to_string();
    manifest.lineage.source_units.insert(
        "reference_rows.reference_market_direction_alt".to_string(),
        source_units,
    );
}

fn seal(manifest: MarketDataBundleV3, ingress: &TempDir) -> SealedBundle {
    let output = tempfile::tempdir().expect("seal output tempdir");
    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("freshness fixture must seal");
    let root = PathBuf::from(&report.bundle_root);
    let manifest = serde_json::from_slice(
        &std::fs::read(root.join("manifest.json")).expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    SealedBundle {
        _output: output,
        manifest,
        root,
        peak_batch_rows: report.peak_batch_rows,
    }
}

fn mapping_evidence(
    manifest: &MarketDataBundleV3,
    root: &Path,
    feature_id: &str,
    source_session_label: &str,
) -> MappingEvidence {
    let mapping = manifest
        .tables
        .eligibility_mapping
        .as_ref()
        .expect("sealed eligibility mapping");
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(root.join(&mapping.path)).expect("mapping table"),
    )
    .expect("mapping reader");
    let schema = builder.schema().clone();
    let feature_index = schema.index_of("feature_id").expect("feature id");
    let source_id_index = schema.index_of("source_row_id").expect("source row id");
    let source_session_index = schema
        .index_of("source_session_label")
        .expect("source session");
    let available_index = schema
        .index_of("selected_available_timestamp")
        .expect("selected available timestamp");
    let open_index = schema
        .index_of("destination_open_timestamp")
        .expect("destination open timestamp");
    let eligible_index = schema.index_of("eligible").expect("eligible");
    let reason_index = schema.index_of("reason").expect("reason");
    for batch in builder.build().expect("mapping batches") {
        let batch = batch.expect("mapping batch");
        let features = batch
            .column(feature_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("feature strings");
        let source_ids = batch
            .column(source_id_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("source row strings");
        let sessions = batch
            .column(source_session_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("session strings");
        let available = batch
            .column(available_index)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("available timestamps");
        let opens = batch
            .column(open_index)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("open timestamps");
        let eligible = batch
            .column(eligible_index)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("eligibility booleans");
        let reasons = batch
            .column(reason_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("reason strings");
        for row in 0..batch.num_rows() {
            if features.value(row) == feature_id && sessions.value(row) == source_session_label {
                return MappingEvidence {
                    source_row_id: source_ids.value(row).to_string(),
                    selected_available_ns: available.value(row),
                    destination_open_ns: (!opens.is_null(row)).then(|| opens.value(row)),
                    eligible: eligible.value(row),
                    reason: reasons.value(row).to_string(),
                };
            }
        }
    }
    panic!("mapping evidence missing for {feature_id} {source_session_label}");
}

fn replay(manifest: MarketDataBundleV3, root: &Path) {
    let report = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest,
        bundle_root: root.to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("freshness mapping must replay non-circularly");
    assert_eq!(report.status, "pass");
    assert!(report.peak_batch_rows <= 2);
}

fn assert_freshness(
    evidence: &MappingEvidence,
    expected_age_ns: i64,
    eligible: bool,
    reason: &str,
) {
    let destination_open = evidence
        .destination_open_ns
        .expect("destination session must exist");
    assert_eq!(
        destination_open
            .checked_sub(evidence.selected_available_ns)
            .expect("age must not underflow"),
        expected_age_ns,
        "age authority is destination_open - selected_available_time"
    );
    assert_eq!(evidence.eligible, eligible);
    assert_eq!(evidence.reason, reason);
}

fn published_bundle_count(output: &Path) -> usize {
    std::fs::read_dir(output)
        .expect("output entries")
        .filter_map(Result::ok)
        .filter(|entry| {
            entry.file_type().is_ok_and(|kind| kind.is_dir())
                && entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with("mdbv3-sha256-"))
        })
        .count()
}

fn assert_invalid_max_age(value: &str, expected_code: &str) {
    for source_kind in [
        ReferenceSourceKind::Provider,
        ReferenceSourceKind::LocalFile,
    ] {
        let ingress = raw_ingress();
        let output = tempfile::tempdir().expect("invalid-duration output");
        let mut manifest = draft_manifest();
        if matches!(source_kind, ReferenceSourceKind::LocalFile) {
            configure_local_file(&mut manifest);
        }
        set_stream_max_age(&mut manifest, 0, value);
        let error = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect_err("invalid max_age must fail before publication");
        assert!(
            error.contains(expected_code),
            "{source_kind:?} must return typed {expected_code}, got: {error}"
        );
        assert_eq!(
            published_bundle_count(output.path()),
            0,
            "invalid max_age must publish no final bundle"
        );
    }
}

fn flattened_tables(manifest: &MarketDataBundleV3) -> Vec<&TableSpec> {
    let mut tables = vec![&manifest.tables.execution_rows];
    tables.extend(manifest.tables.reference_rows.values());
    tables.extend(manifest.tables.session_windows.values());
    if let Some(table) = &manifest.tables.eligibility_mapping {
        tables.push(table);
    }
    tables.sort_by(|left, right| left.table_id.cmp(&right.table_id));
    tables
}

fn recompute_seal_hash(manifest: &MarketDataBundleV3) -> String {
    let mut references = manifest.reference_streams.clone();
    references.sort_by(|left, right| left.feature_id.cmp(&right.feature_id));
    let calendars: Vec<Value> = manifest
        .calendars
        .iter()
        .map(|(key, value)| {
            json!({
                "calendar_key": key,
                "calendar_id": value.calendar_id,
                "timezone": value.timezone,
                "rules_version": value.rules_version,
                "logical_rows_hash": value.logical_rows_hash,
                "session_window_table": value.session_window_table,
            })
        })
        .collect();
    let lineage_references: Vec<Value> = manifest
        .lineage
        .references
        .iter()
        .map(|(feature_id, value)| {
            json!({
                "feature_id": feature_id,
                "source_hash": value.source_hash,
                "connector_id": value.connector_id,
                "availability_model": value.availability_model,
            })
        })
        .collect();
    let lineage_source_units: Vec<Value> = manifest
        .lineage
        .source_units
        .iter()
        .map(|(table_id, units)| json!({"table_id": table_id, "units": units}))
        .collect();
    let table_identities: Vec<Value> = flattened_tables(manifest)
        .into_iter()
        .map(|table| {
            json!({
                "table_id": table.table_id,
                "role": table.role,
                "transport": table.transport,
                "row_count": table.row_count,
                "ordered_fields": table.ordered_fields,
                "logical_rows_hash_algorithm": table.logical_rows_hash_algorithm,
                "logical_rows_hash": table.logical_rows_hash,
            })
        })
        .collect();
    let descriptor = json!({
        "descriptor_version": manifest.seal.descriptor_version,
        "schema_identity": {
            "schema_version": manifest.schema_version,
            "contract_id": manifest.contract_id,
            "ingress_contract": manifest.ingress_contract,
        },
        "quality_policy": manifest.quality,
        "aggregation_policy": manifest.aggregation_policy,
        "execution_stream": manifest.execution_stream,
        "reference_streams": references,
        "calendars": calendars,
        "finalized_lineage": {
            "finalized": manifest.lineage.finalized,
            "execution": manifest.lineage.execution,
            "references": lineage_references,
            "source_units": lineage_source_units,
        },
        "mapping_derivation_policy": manifest.mapping_derivation_policy,
        "table_identities": table_identities,
        "compatibility_policy": manifest.compatibility_policy,
    });
    format!(
        "{:x}",
        Sha256::digest(serde_jcs::to_vec(&descriptor).expect("seal descriptor JCS"))
    )
}

fn hash_length_prefixed(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn logical_mapping_hash(spec: &TableSpec, batches: &[RecordBatch]) -> String {
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        spec.row_count
    );
    let mut hasher = Sha256::new();
    hasher.update(LOGICAL_ROW_DOMAIN);
    hasher.update((spec.ordered_fields.len() as u32).to_be_bytes());
    for field in &spec.ordered_fields {
        for value in [&field.name, &field.arrow_type, &field.semantic_role] {
            hash_length_prefixed(&mut hasher, value.as_bytes());
        }
        hasher.update([u8::from(field.nullable)]);
    }
    hasher.update((spec.row_count as u64).to_be_bytes());
    for batch in batches {
        for row in 0..batch.num_rows() {
            for (index, field) in spec.ordered_fields.iter().enumerate() {
                let array = batch.column(index);
                if array.is_null(row) {
                    assert!(field.nullable);
                    hasher.update([0]);
                    continue;
                }
                hasher.update([1]);
                match field.arrow_type.as_str() {
                    "utf8" => {
                        let value = array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .expect("utf8 mapping field")
                            .value(row);
                        hash_length_prefixed(&mut hasher, value.as_bytes());
                    }
                    "timestamp_ns_utc" => hasher.update(
                        array
                            .as_any()
                            .downcast_ref::<TimestampNanosecondArray>()
                            .expect("timestamp mapping field")
                            .value(row)
                            .to_be_bytes(),
                    ),
                    "bool" => hasher.update([u8::from(
                        array
                            .as_any()
                            .downcast_ref::<BooleanArray>()
                            .expect("boolean mapping field")
                            .value(row),
                    )]),
                    other => panic!("unexpected mapping field type {other}"),
                }
            }
        }
    }
    format!("{:x}", hasher.finalize())
}

fn rewrite_mapping(
    manifest: &MarketDataBundleV3,
    root: &Path,
    mutation: MappingMutation,
) -> String {
    let spec = manifest
        .tables
        .eligibility_mapping
        .as_ref()
        .expect("mapping spec");
    let path = root.join(&spec.path);
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(&path).expect("mapping source"))
            .expect("mapping reader");
    let schema = builder.schema().clone();
    let mut batches = builder
        .build()
        .expect("mapping batches")
        .collect::<Result<Vec<_>, _>>()
        .expect("read mapping batches");
    assert!(!batches.is_empty());
    assert_eq!(
        logical_mapping_hash(spec, &batches),
        spec.logical_rows_hash,
        "test oracle must match the production logical-row hash before tampering"
    );

    let batch = &batches[0];
    assert!(batch.num_rows() > 0);
    let mut columns = batch.columns().to_vec();
    match mutation {
        MappingMutation::Eligible => {
            let index = schema.index_of("eligible").expect("eligible field");
            let values = batch
                .column(index)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("eligible booleans");
            columns[index] = Arc::new(BooleanArray::from(
                (0..batch.num_rows())
                    .map(|row| {
                        if row == 0 {
                            !values.value(row)
                        } else {
                            values.value(row)
                        }
                    })
                    .collect::<Vec<_>>(),
            )) as ArrayRef;
        }
        MappingMutation::Reason => {
            let index = schema.index_of("reason").expect("reason field");
            let values = batch
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("reason strings");
            columns[index] = Arc::new(StringArray::from_iter_values((0..batch.num_rows()).map(
                |row| {
                    if row == 0 {
                        "stale_by_max_age"
                    } else {
                        values.value(row)
                    }
                },
            ))) as ArrayRef;
        }
        MappingMutation::EligibleReason => {
            let index = schema.index_of("reason").expect("reason field");
            let values = batch
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("reason strings");
            columns[index] = Arc::new(StringArray::from_iter_values((0..batch.num_rows()).map(
                |row| {
                    if row == 0 {
                        "eligible_available_by_cutoff"
                    } else {
                        values.value(row)
                    }
                },
            ))) as ArrayRef;
        }
        MappingMutation::SelectedAvailableTimestamp => {
            let index = schema
                .index_of("selected_available_timestamp")
                .expect("selected available field");
            let values = batch
                .column(index)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("selected available timestamps");
            columns[index] = Arc::new(
                TimestampNanosecondArray::from_iter_values((0..batch.num_rows()).map(|row| {
                    if row == 0 {
                        values
                            .value(row)
                            .checked_add(1)
                            .expect("timestamp mutation")
                    } else {
                        values.value(row)
                    }
                }))
                .with_timezone("UTC"),
            ) as ArrayRef;
        }
    }
    batches[0] =
        RecordBatch::try_new(Arc::clone(&schema), columns).expect("tampered mapping batch");

    let mut writer = ArrowWriter::try_new(
        File::create(&path).expect("mapping target"),
        Arc::clone(&schema),
        None,
    )
    .expect("mapping writer");
    for batch in &batches {
        writer.write(batch).expect("write mapping batch");
    }
    writer.close().expect("close mapping writer");
    logical_mapping_hash(spec, &batches)
}

fn reseal_mapping_identity(manifest: &mut MarketDataBundleV3, mapping_hash: String) {
    manifest
        .tables
        .eligibility_mapping
        .as_mut()
        .expect("mapping spec")
        .logical_rows_hash = mapping_hash.clone();
    for unit in manifest
        .lineage
        .source_units
        .get_mut("eligibility_mapping")
        .expect("mapping lineage")
    {
        unit.logical_rows_hash = mapping_hash.clone();
    }
    let seal_hash = recompute_seal_hash(manifest);
    manifest.seal.content_hash = seal_hash.clone();
    manifest.bundle_id = format!("mdbv3-sha256-{seal_hash}");
}

#[test]
fn provider_p1d_kospi_to_xnys_is_fresh_and_replays_in_bounded_batches() {
    let ingress = raw_ingress();
    let mut manifest = draft_manifest();
    set_stream_max_age(&mut manifest, 0, "P1D");
    let sealed = seal(manifest, &ingress);
    assert!(sealed.peak_batch_rows <= 2);
    let evidence = mapping_evidence(
        &sealed.manifest,
        &sealed.root,
        "reference_market_direction",
        "2024-07-05",
    );
    assert_eq!(evidence.source_row_id, "ks11-20240705");
    assert_freshness(
        &evidence,
        25_199 * NS_PER_SECOND,
        true,
        "eligible_available_by_cutoff",
    );
    replay(sealed.manifest, &sealed.root);
}

#[test]
fn public_schema_supported_duration_units_are_accepted_by_rust() {
    for max_age in ["PT1S", "PT1M", "PT1H", "P1D"] {
        let ingress = raw_ingress();
        let mut manifest = draft_manifest();
        set_stream_max_age(&mut manifest, 0, max_age);
        let sealed = seal(manifest, &ingress);
        replay(sealed.manifest, &sealed.root);
    }
}

#[test]
fn local_file_equal_max_age_boundary_is_inclusive_and_replays() {
    let ingress = raw_ingress();
    rewrite_reference_available_timestamp(
        &ingress,
        "2024-07-05",
        timestamp_ns("2024-07-05T12:30:00Z"),
    );
    let mut manifest = draft_manifest();
    configure_local_file(&mut manifest);
    set_stream_max_age(&mut manifest, 0, "PT1H");
    let sealed = seal(manifest, &ingress);
    let evidence = mapping_evidence(
        &sealed.manifest,
        &sealed.root,
        "reference_market_direction",
        "2024-07-05",
    );
    assert_eq!(evidence.source_row_id, "ks11-20240705");
    assert_freshness(
        &evidence,
        3_600 * NS_PER_SECOND,
        true,
        "eligible_available_by_cutoff",
    );
    replay(sealed.manifest, &sealed.root);
}

#[test]
fn resealed_mapping_tamper_is_rejected_by_public_non_circular_replay() {
    for mutation in [
        MappingMutation::Eligible,
        MappingMutation::Reason,
        MappingMutation::SelectedAvailableTimestamp,
    ] {
        let ingress = raw_ingress();
        let SealedBundle {
            _output,
            mut manifest,
            root,
            ..
        } = seal(draft_manifest(), &ingress);
        assert_eq!(
            recompute_seal_hash(&manifest),
            manifest.seal.content_hash,
            "test reseal oracle must match the production seal"
        );
        let mapping_hash = rewrite_mapping(&manifest, &root, mutation);
        reseal_mapping_identity(&mut manifest, mapping_hash);
        assert_eq!(recompute_seal_hash(&manifest), manifest.seal.content_hash);
        let error = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
            manifest,
            bundle_root: root.to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect_err("rehashed mapping tamper must fail independent replay");
        assert!(
            error.contains("eligibility mapping mismatch"),
            "{mutation:?} must fail non-circular recomputation, got: {error}"
        );
    }
}

#[test]
fn mapping_tamper_without_rehash_fails_logical_hash_validation() {
    let ingress = raw_ingress();
    let SealedBundle {
        _output,
        manifest,
        root,
        ..
    } = seal(draft_manifest(), &ingress);
    rewrite_mapping(&manifest, &root, MappingMutation::Reason);
    let error = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest,
        bundle_root: root.to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect_err("unhashed mapping tamper must fail");
    assert!(
        error.contains("eligibility_mapping canonical logical_rows_hash mismatch"),
        "unexpected hash failure: {error}"
    );
}

#[test]
fn provider_pt1h_kospi_to_xnys_is_stale_after_cutoff_validation() {
    let ingress = raw_ingress();
    let mut manifest = draft_manifest();
    set_stream_max_age(&mut manifest, 0, "PT1H");
    let sealed = seal(manifest, &ingress);
    let evidence = mapping_evidence(
        &sealed.manifest,
        &sealed.root,
        "reference_market_direction",
        "2024-07-05",
    );
    assert_eq!(evidence.source_row_id, "ks11-20240705");
    assert_freshness(&evidence, 25_199 * NS_PER_SECOND, false, "stale_by_max_age");
    replay(sealed.manifest, &sealed.root);
}

fn assert_local_file_stale(available_timestamp: &str, expected_age_ns: i64) {
    let ingress = raw_ingress();
    rewrite_reference_available_timestamp(
        &ingress,
        "2024-07-05",
        timestamp_ns(available_timestamp),
    );
    let mut manifest = draft_manifest();
    configure_local_file(&mut manifest);
    set_stream_max_age(&mut manifest, 0, "PT1H");
    let sealed = seal(manifest, &ingress);
    let evidence = mapping_evidence(
        &sealed.manifest,
        &sealed.root,
        "reference_market_direction",
        "2024-07-05",
    );
    assert_eq!(
        evidence.source_row_id, "ks11-20240705",
        "stale evidence must not carry, fill, or substitute another session"
    );
    assert_freshness(&evidence, expected_age_ns, false, "stale_by_max_age");
    replay(sealed.manifest, &sealed.root);
}

#[test]
fn local_file_one_nanosecond_over_max_age_is_stale_without_fill() {
    assert_local_file_stale("2024-07-05T12:29:59.999999999Z", 3_600 * NS_PER_SECOND + 1);
}

#[test]
fn local_file_one_second_over_max_age_is_stale_without_fill() {
    assert_local_file_stale("2024-07-05T12:29:59Z", 3_601 * NS_PER_SECOND);
}

#[test]
fn multiple_features_apply_distinct_max_age_without_cross_feature_state() {
    let ingress = raw_ingress();
    let mut manifest = draft_manifest();
    set_stream_max_age(&mut manifest, 0, "P1D");
    add_second_reference(&ingress, &mut manifest, "PT1H");
    let sealed = seal(manifest, &ingress);
    assert!(sealed.peak_batch_rows <= 2);
    assert_eq!(
        sealed
            .manifest
            .tables
            .eligibility_mapping
            .as_ref()
            .expect("mapping")
            .row_count,
        10
    );
    let fresh = mapping_evidence(
        &sealed.manifest,
        &sealed.root,
        "reference_market_direction",
        "2024-07-05",
    );
    let stale = mapping_evidence(
        &sealed.manifest,
        &sealed.root,
        "reference_market_direction_alt",
        "2024-07-05",
    );
    assert_freshness(
        &fresh,
        25_199 * NS_PER_SECOND,
        true,
        "eligible_available_by_cutoff",
    );
    assert_freshness(&stale, 25_199 * NS_PER_SECOND, false, "stale_by_max_age");
    replay(sealed.manifest, &sealed.root);
}

#[test]
fn malformed_max_age_is_typed_rejected_for_provider_and_local_file() {
    assert_invalid_max_age("P1W", MAX_AGE_MALFORMED);
}

#[test]
fn public_schema_rejected_duration_forms_are_typed_malformed_in_rust() {
    for max_age in ["", "P1W", "PT1.5H", "PT", "1D", "p1d"] {
        assert_invalid_max_age(max_age, MAX_AGE_MALFORMED);
    }
}

#[test]
fn zero_max_age_is_typed_rejected_for_provider_and_local_file() {
    assert_invalid_max_age("PT0S", MAX_AGE_ZERO);
}

#[test]
fn overflowing_max_age_is_typed_rejected_for_provider_and_local_file() {
    assert_invalid_max_age("P106752D", MAX_AGE_OVERFLOW);
}

#[test]
fn public_engine_request_and_atomic_seal_share_exact_i64_nanosecond_boundaries() {
    for (maximum, overflow) in [
        ("PT9223372036S", "PT9223372037S"),
        ("PT153722867M", "PT153722868M"),
        ("PT2562047H", "PT2562048H"),
        ("P106751D", "P106752D"),
    ] {
        let mut valid_manifest = draft_manifest();
        set_stream_max_age(&mut valid_manifest, 0, maximum);
        let valid_request = freshness_engine_request(&valid_manifest);
        let typed: EngineRequestV2 =
            serde_json::from_value(valid_request.clone()).expect("maximum request type");
        typed
            .validate()
            .unwrap_or_else(|error| panic!("{maximum} must remain valid: {error}"));
        let response = handle_engine_service_request(EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: format!("max-age-valid-{maximum}"),
            command: EngineServiceCommand::ValidateEngineRequest,
            operation: None,
            payload: valid_request,
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget::default(),
        });
        assert_eq!(response.status, EngineServiceStatus::Ok, "{maximum}");
        let ingress = raw_ingress();
        let sealed = seal(valid_manifest, &ingress);
        replay(sealed.manifest, &sealed.root);

        let mut invalid_manifest = draft_manifest();
        set_stream_max_age(&mut invalid_manifest, 0, overflow);
        let invalid_request = freshness_engine_request(&invalid_manifest);
        let typed: EngineRequestV2 =
            serde_json::from_value(invalid_request.clone()).expect("overflow request type");
        let error = typed
            .validate()
            .expect_err("overflowing EngineRequest max_age must fail");
        assert!(
            error.to_string().contains(MAX_AGE_OVERFLOW),
            "{overflow} lost its typed error: {error}"
        );
        let response = handle_engine_service_request(EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: format!("max-age-overflow-{overflow}"),
            command: EngineServiceCommand::ValidateEngineRequest,
            operation: None,
            payload: invalid_request,
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget::default(),
        });
        assert_eq!(response.status, EngineServiceStatus::Error, "{overflow}");
        assert!(
            response
                .error
                .as_ref()
                .is_some_and(|error| error.message.contains(MAX_AGE_OVERFLOW)),
            "{overflow} service error lost its typed code: {:?}",
            response.error
        );
        assert_invalid_max_age(overflow, MAX_AGE_OVERFLOW);
    }

    for (value, expected) in [("PT0S", MAX_AGE_ZERO), ("P1W", MAX_AGE_MALFORMED)] {
        let mut manifest = draft_manifest();
        set_stream_max_age(&mut manifest, 0, value);
        let request = freshness_engine_request(&manifest);
        let typed: EngineRequestV2 =
            serde_json::from_value(request.clone()).expect("invalid request type");
        let error = typed
            .validate()
            .expect_err("invalid EngineRequest max_age must fail");
        assert!(
            error.to_string().contains(expected),
            "{value} lost {expected}: {error}"
        );
        let response = handle_engine_service_request(EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: format!("max-age-invalid-{value}"),
            command: EngineServiceCommand::ValidateEngineRequest,
            operation: None,
            payload: request,
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget::default(),
        });
        assert_eq!(response.status, EngineServiceStatus::Error, "{value}");
        assert!(
            response
                .error
                .as_ref()
                .is_some_and(|error| error.message.contains(expected)),
            "{value} service error lost {expected}: {:?}",
            response.error
        );
    }
}

fn assert_service_surfaces_exact_max_age_error_codes(command: EngineServiceCommand) {
    for (value, expected) in [
        ("PT0S", MAX_AGE_ZERO),
        ("P1W", MAX_AGE_MALFORMED),
        ("PT9223372037S", MAX_AGE_OVERFLOW),
        ("PT153722868M", MAX_AGE_OVERFLOW),
        ("PT2562048H", MAX_AGE_OVERFLOW),
        ("P106752D", MAX_AGE_OVERFLOW),
    ] {
        let mut manifest = draft_manifest();
        set_stream_max_age(&mut manifest, 0, value);
        let engine_request = freshness_engine_request(&manifest);
        let guard = tempfile::tempdir().expect("public typed-code guard root");
        let missing_root = guard.path().join("must-not-read-before-max-age-validation");
        let publish_root = guard.path().join("must-not-publish-invalid-max-age");
        let payload = if matches!(command, EngineServiceCommand::ValidateEngineRequest) {
            engine_request
        } else {
            json!({
                "engine_request": engine_request,
                "market_data_bundle": manifest,
                "market_data_bundle_root": missing_root,
                "artifact_output_dir": publish_root,
                "artifact_run_id": "invalid-max-age-must-not-publish"
            })
        };
        let response = handle_engine_service_request(EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: format!("review-max-age-{command:?}-{value}"),
            command,
            operation: None,
            payload,
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget::default(),
        });
        assert_eq!(
            response.status,
            EngineServiceStatus::Error,
            "{command:?} {value}"
        );
        let error = response.error.expect("typed max_age service error");
        assert_eq!(
            error.code, expected,
            "{command:?} {value} must expose the stable typed code, got: {error:?}"
        );
        let expected_message = if matches!(command, EngineServiceCommand::ValidateEngineRequest) {
            format!("invalid engine request: {expected}")
        } else {
            format!("invalid EngineRequest: invalid engine request: {expected}")
        };
        assert_eq!(
            error.message, expected_message,
            "{command:?} {value} changed its public message: {error:?}"
        );
        assert!(
            !publish_root.exists(),
            "{command:?} {value} published before typed max_age rejection"
        );
    }
}

#[test]
fn review_validate_surfaces_exact_max_age_error_codes() {
    assert_service_surfaces_exact_max_age_error_codes(EngineServiceCommand::ValidateEngineRequest);
}

#[test]
fn review_execute_surfaces_exact_max_age_error_codes_before_bundle_io() {
    assert_service_surfaces_exact_max_age_error_codes(EngineServiceCommand::ExecuteEngineRequest);
}

#[test]
fn review_batch_validates_every_candidate_before_bundle_io_or_publish() {
    for (value, expected) in [
        ("PT0S", MAX_AGE_ZERO),
        ("P1W", MAX_AGE_MALFORMED),
        ("PT9223372037S", MAX_AGE_OVERFLOW),
        ("PT153722868M", MAX_AGE_OVERFLOW),
        ("PT2562048H", MAX_AGE_OVERFLOW),
        ("P106752D", MAX_AGE_OVERFLOW),
    ] {
        let valid_manifest = draft_manifest();
        let valid_request = freshness_engine_request(&valid_manifest);
        let mut invalid_manifest = valid_manifest.clone();
        set_stream_max_age(&mut invalid_manifest, 0, value);
        let invalid_request = freshness_engine_request(&invalid_manifest);
        let guard = tempfile::tempdir().expect("batch typed-code guard root");
        let missing_root = guard.path().join("must-not-read-before-batch-validation");
        let publish_root = guard.path().join("must-not-publish-invalid-batch");

        let response = handle_engine_service_request(EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: format!("review-max-age-batch-{value}"),
            command: EngineServiceCommand::ExecuteEngineRequestBatch,
            operation: None,
            payload: json!({
                "engine_requests": [valid_request, invalid_request],
                "market_data_bundle": valid_manifest,
                "market_data_bundle_root": missing_root,
                "artifact_output_dir": publish_root,
                "artifact_run_id": "invalid-max-age-batch-must-not-publish"
            }),
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget::default(),
        });

        assert_eq!(response.status, EngineServiceStatus::Error, "batch {value}");
        let error = response.error.expect("typed batch max_age service error");
        assert_eq!(
            error.code, expected,
            "batch {value} must expose the stable typed code, got: {error:?}"
        );
        assert_eq!(
            error.message,
            format!("invalid EngineRequest: invalid engine request: {expected}"),
            "batch {value} changed its public message: {error:?}"
        );
        assert!(
            !publish_root.exists(),
            "batch {value} published before validating every candidate"
        );
    }
}

#[test]
fn review_cutoff_selection_precedes_freshness_for_conflicting_candidates() {
    let ingress = raw_ingress();
    rewrite_reference_available_timestamp(
        &ingress,
        "2024-07-05",
        timestamp_ns("2024-07-05T12:29:59.999999999Z"),
    );
    append_local_reference_candidate(
        &ingress,
        "2024-07-05",
        "ks11-20240705-after-cutoff",
        timestamp_ns("2024-07-05T06:30:00Z"),
        timestamp_ns("2024-07-05T13:29:59.500000000Z"),
    );
    let mut manifest = draft_manifest();
    configure_local_file(&mut manifest);
    set_stream_max_age(&mut manifest, 0, "PT1H");
    manifest
        .tables
        .reference_rows
        .get_mut("reference_market_direction")
        .expect("reference table")
        .row_count = 6;

    let sealed = seal(manifest, &ingress);
    let evidence = mapping_evidence(
        &sealed.manifest,
        &sealed.root,
        "reference_market_direction",
        "2024-07-05",
    );
    assert_eq!(
        evidence.source_row_id, "ks11-20240705",
        "the newer fresh row is after the order cutoff and must never replace the selected cutoff-eligible row"
    );
    assert_freshness(
        &evidence,
        3_600 * NS_PER_SECOND + 1,
        false,
        "stale_by_max_age",
    );
    replay(sealed.manifest, &sealed.root);
}

#[test]
fn review_resealed_stale_mapping_tamper_is_rejected_by_freshness_recompute() {
    for mutation in [
        MappingMutation::Eligible,
        MappingMutation::EligibleReason,
        MappingMutation::SelectedAvailableTimestamp,
    ] {
        let ingress = raw_ingress();
        let mut draft = draft_manifest();
        set_stream_max_age(&mut draft, 0, "PT1H");
        let SealedBundle {
            _output,
            mut manifest,
            root,
            ..
        } = seal(draft, &ingress);
        let evidence =
            mapping_evidence(&manifest, &root, "reference_market_direction", "2024-03-08");
        assert!(
            !evidence.eligible,
            "the tamper target must be genuinely stale"
        );
        assert_eq!(evidence.reason, "stale_by_max_age");

        let mapping_hash = rewrite_mapping(&manifest, &root, mutation);
        reseal_mapping_identity(&mut manifest, mapping_hash);
        let error = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
            manifest,
            bundle_root: root.to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect_err("rehashed stale-row tamper must fail independent freshness replay");
        assert!(
            error.contains("eligibility mapping mismatch"),
            "{mutation:?} must fail freshness recomputation, got: {error}"
        );
    }
}

#[test]
fn review_rehashed_resealed_freshness_policy_tamper_is_rejected() {
    let ingress = raw_ingress();
    let SealedBundle {
        _output,
        mut manifest,
        root,
        ..
    } = seal(draft_manifest(), &ingress);

    manifest.mapping_derivation_policy.freshness.comparison = "less_than".to_string();
    let seal_hash = recompute_seal_hash(&manifest);
    manifest.seal.content_hash = seal_hash.clone();
    manifest.bundle_id = format!("mdbv3-sha256-{seal_hash}");

    let error = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest,
        bundle_root: root.to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect_err("a rehashed and resealed freshness-policy tamper must fail replay");
    assert!(
        error.contains("cross-market eligibility policy is invalid"),
        "freshness policy is authoritative and must not be normalized or ignored: {error}"
    );
}

#[test]
fn review_public_v3_service_projects_stale_values_as_null_without_trades_or_costs() {
    let ingress = raw_ingress();
    let mut draft = draft_manifest();
    set_stream_max_age(&mut draft, 0, "PT1H");
    let sealed = seal(draft, &ingress);
    let result = execute_freshness_request(&sealed.manifest, &sealed.root);
    let candidate = &result["results"][0];
    let equity_rows = candidate["summary"]["result_tables"]["equity_curve"]
        .as_array()
        .expect("equity rows");
    assert!(!equity_rows.is_empty());
    for row in equity_rows {
        assert_eq!(row["Equity_value"], json!(100.0));
        assert_eq!(row["Portfolio_return"], json!(0.0));
        assert_eq!(row["Turnover"], json!(0.0));
        assert_eq!(row["Trade_cost"], json!(0.0));
        assert_eq!(row["Selected_count"], json!(0));
        assert_eq!(row["Weight_SNDK"], json!(0.0));
        assert_eq!(row["Cash_weight"], json!(1.0));
    }
    assert_eq!(
        candidate["summary"]["result_tables"]["holdings"],
        json!([]),
        "stale reference values must be null and cannot be carried into a later session"
    );
}
