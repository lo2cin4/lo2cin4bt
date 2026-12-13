use super::*;
use crate::engine_request::{
    BarAggregationKindV1, BarAvailabilityPolicyV1, BarIntervalBoundaryV1, BarPriceTypeV1,
    BarSessionScopeV1, BarStreamRoleV1, BarStreamSourceV1, BarStreamV1,
    BarTimestampSemanticsV1, CalendarIdentityV1, ContractBarAlignmentV1,
    ExternalFeatureAlignmentPolicyV1, MaterializedCoverageV1, RequestCoverageContractV1,
    StreamRequestCoverageV1, WindowIdentityBoundaryV1, WindowIdentityKindV1, WindowIdentityV1,
};
use crate::engine_runtime::{
    execute_engine_request_batch_v3, execute_engine_request_v3,
    EngineRequestBatchExecutionV3Input, EngineRequestExecutionV3Input, ResultMaterializationV1,
};
use crate::engine_service::{
    handle_engine_service_request, EngineOperation, EngineResourceBudget, EngineServiceCommand,
    EngineServiceRequest, EngineServiceStatus, ENGINE_SERVICE_PROTOCOL_VERSION,
};
use crate::market_data_kernel::{
    seal_market_data_bundle_v3, AvailabilityIdentity, BarSpec,
    ExecutionStream as SealedExecutionStream, ExecutionTimestampSemantics,
    ExternalFeatureSourceIdentity, MarketDataBundleV3SealInput, ReferenceSource,
    ReferenceStream,
};
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use arrow_schema::{DataType as ArrowDataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

const XM2A_MANIFEST_FIXTURE: &str = include_str!(
    "../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const XM2A_ENGINE_REQUEST_FIXTURE: &str = include_str!(
    "../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);

fn xm2a_fixture_tables() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1/tables")
}

fn xm2a_raw_ingress() -> TempDir {
    let ingress = tempfile::tempdir().expect("XM-2A raw ingress tempdir");
    let target = ingress.path().join("tables");
    std::fs::create_dir(&target).expect("XM-2A raw ingress tables");
    for name in [
        "execution_rows.parquet",
        "reference_market_direction.parquet",
        "session_windows_xnys.parquet",
        "session_windows_xkrx.parquet",
    ] {
        std::fs::copy(xm2a_fixture_tables().join(name), target.join(name))
            .expect("XM-2A copy raw ingress table");
    }
    assert!(!target.join("eligibility_mapping.parquet").exists());
    ingress
}

fn xm2d_write_five_destination_ingress(ingress: &TempDir) {
    let tables = ingress.path().join("tables");
    let utc: Option<Arc<str>> = Some(Arc::from("UTC"));
    let execution_schema = Arc::new(Schema::new(vec![
        Field::new("source_row_id", ArrowDataType::Utf8, false),
        Field::new("execution_stream_id", ArrowDataType::Utf8, false),
        Field::new("symbol", ArrowDataType::Utf8, false),
        Field::new("session_label", ArrowDataType::Utf8, false),
        Field::new(
            "event_timestamp",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
            false,
        ),
        Field::new(
            "available_timestamp",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
            false,
        ),
        Field::new("open", ArrowDataType::Float64, false),
        Field::new("high", ArrowDataType::Float64, false),
        Field::new("low", ArrowDataType::Float64, false),
        Field::new("close", ArrowDataType::Float64, false),
        Field::new("volume", ArrowDataType::Float64, false),
    ]));
    let labels = [
        "2024-03-08",
        "2024-03-11",
        "2024-07-03",
        "2024-07-05",
        "2024-07-08",
    ];
    let events = [
        "2024-03-08T21:00:00Z",
        "2024-03-11T20:00:00Z",
        "2024-07-03T20:00:00Z",
        "2024-07-05T20:00:00Z",
        "2024-07-08T20:00:00Z",
    ];
    let event_nanos = events
        .iter()
        .map(|value| parse_utc_nanos(value).expect("XM-2D J1 execution event"))
        .collect::<Vec<_>>();
    let available_nanos = event_nanos
        .iter()
        .map(|value| value + 1_000_000_000)
        .collect::<Vec<_>>();
    let execution_batch = RecordBatch::try_new(
        Arc::clone(&execution_schema),
        vec![
            Arc::new(StringArray::from(
                [
                    "sndk-20240308",
                    "sndk-20240311",
                    "sndk-20240703",
                    "sndk-20240705",
                    "sndk-20240708",
                ]
                .to_vec(),
            )) as ArrayRef,
            Arc::new(StringArray::from(vec!["execution_1d"; 5])) as ArrayRef,
            Arc::new(StringArray::from(vec!["SNDK"; 5])) as ArrayRef,
            Arc::new(StringArray::from(labels.to_vec())) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from(event_nanos).with_timezone("UTC"))
                as ArrayRef,
            Arc::new(TimestampNanosecondArray::from(available_nanos).with_timezone("UTC"))
                as ArrayRef,
            Arc::new(Float64Array::from(vec![50.0, 51.0, 52.0, 53.0, 54.0])) as ArrayRef,
            Arc::new(Float64Array::from(vec![51.0, 52.0, 53.0, 54.0, 55.0])) as ArrayRef,
            Arc::new(Float64Array::from(vec![49.0, 50.0, 51.0, 52.0, 53.0])) as ArrayRef,
            Arc::new(Float64Array::from(vec![50.5, 51.5, 52.5, 53.5, 54.5])) as ArrayRef,
            Arc::new(Float64Array::from(vec![100.0; 5])) as ArrayRef,
        ],
    )
    .expect("XM-2D J1 five execution rows");
    let mut execution_writer = ArrowWriter::try_new(
        File::create(tables.join("execution_rows.parquet")).expect("XM-2D J1 execution target"),
        Arc::clone(&execution_schema),
        None,
    )
    .expect("XM-2D J1 execution writer");
    execution_writer
        .write(&execution_batch)
        .expect("XM-2D J1 execution write");
    execution_writer.close().expect("XM-2D J1 execution close");

    let session_schema = Arc::new(Schema::new(vec![
        Field::new("calendar_id", ArrowDataType::Utf8, false),
        Field::new("session_label", ArrowDataType::Utf8, false),
        Field::new(
            "open_timestamp",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
            false,
        ),
        Field::new(
            "close_timestamp",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
            false,
        ),
        Field::new("session_kind", ArrowDataType::Utf8, false),
    ]));
    let opens = [
        "2024-03-08T14:30:00Z",
        "2024-03-11T13:30:00Z",
        "2024-07-03T13:30:00Z",
        "2024-07-05T13:30:00Z",
        "2024-07-08T13:30:00Z",
    ];
    let closes = [
        "2024-03-08T21:00:00Z",
        "2024-03-11T20:00:00Z",
        "2024-07-03T20:00:00Z",
        "2024-07-05T20:00:00Z",
        "2024-07-08T20:00:00Z",
    ];
    let open_nanos = opens
        .iter()
        .map(|value| parse_utc_nanos(value).expect("XM-2D J1 session open"))
        .collect::<Vec<_>>();
    let close_nanos = closes
        .iter()
        .map(|value| parse_utc_nanos(value).expect("XM-2D J1 session close"))
        .collect::<Vec<_>>();
    let session_batch = RecordBatch::try_new(
        Arc::clone(&session_schema),
        vec![
            Arc::new(StringArray::from(vec!["XNYS"; 5])) as ArrayRef,
            Arc::new(StringArray::from(labels.to_vec())) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from(open_nanos).with_timezone("UTC"))
                as ArrayRef,
            Arc::new(TimestampNanosecondArray::from(close_nanos).with_timezone("UTC"))
                as ArrayRef,
            Arc::new(StringArray::from(vec!["full"; 5])) as ArrayRef,
        ],
    )
    .expect("XM-2D J1 five sessions");
    let mut session_writer = ArrowWriter::try_new(
        File::create(tables.join("session_windows_xnys.parquet"))
            .expect("XM-2D J1 session target"),
        Arc::clone(&session_schema),
        None,
    )
    .expect("XM-2D J1 session writer");
    session_writer
        .write(&session_batch)
        .expect("XM-2D J1 session write");
    session_writer.close().expect("XM-2D J1 session close");
}

fn xm2a_write_before_first_destination_ingress(ingress: &TempDir) {
    let tables = ingress.path().join("tables");
    let utc: Option<Arc<str>> = Some(Arc::from("UTC"));
    let execution_schema = Arc::new(Schema::new(vec![
        Field::new("source_row_id", ArrowDataType::Utf8, false),
        Field::new("execution_stream_id", ArrowDataType::Utf8, false),
        Field::new("symbol", ArrowDataType::Utf8, false),
        Field::new("session_label", ArrowDataType::Utf8, false),
        Field::new(
            "event_timestamp",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
            false,
        ),
        Field::new(
            "available_timestamp",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
            false,
        ),
        Field::new("open", ArrowDataType::Float64, false),
        Field::new("high", ArrowDataType::Float64, false),
        Field::new("low", ArrowDataType::Float64, false),
        Field::new("close", ArrowDataType::Float64, false),
        Field::new("volume", ArrowDataType::Float64, false),
    ]));
    let before_first_event =
        parse_utc_nanos("2024-03-01T21:00:00Z").expect("before-first execution event");
    let before_first_open =
        parse_utc_nanos("2024-03-01T14:30:00Z").expect("before-first session open");
    let before_first_available = before_first_event + 1_000_000_000;
    let execution_batch = RecordBatch::try_new(
        Arc::clone(&execution_schema),
        vec![
            Arc::new(StringArray::from(vec!["sndk-before-first"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["execution_1d"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["SNDK"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["2024-03-01"])) as ArrayRef,
            Arc::new(
                TimestampNanosecondArray::from(vec![before_first_event]).with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(
                TimestampNanosecondArray::from(vec![before_first_available])
                    .with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(Float64Array::from(vec![50.0])) as ArrayRef,
            Arc::new(Float64Array::from(vec![51.0])) as ArrayRef,
            Arc::new(Float64Array::from(vec![49.0])) as ArrayRef,
            Arc::new(Float64Array::from(vec![50.5])) as ArrayRef,
            Arc::new(Float64Array::from(vec![100.0])) as ArrayRef,
        ],
    )
    .expect("before-first execution batch");
    let mut execution_writer = ArrowWriter::try_new(
        File::create(tables.join("execution_rows.parquet")).expect("before-first execution"),
        Arc::clone(&execution_schema),
        None,
    )
    .expect("before-first execution writer");
    execution_writer
        .write(&execution_batch)
        .expect("before-first execution write");
    execution_writer
        .close()
        .expect("before-first execution close");

    let session_schema = Arc::new(Schema::new(vec![
        Field::new("calendar_id", ArrowDataType::Utf8, false),
        Field::new("session_label", ArrowDataType::Utf8, false),
        Field::new(
            "open_timestamp",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
            false,
        ),
        Field::new(
            "close_timestamp",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc),
            false,
        ),
        Field::new("session_kind", ArrowDataType::Utf8, false),
    ]));
    let session_batch = RecordBatch::try_new(
        Arc::clone(&session_schema),
        vec![
            Arc::new(StringArray::from(vec!["XNYS"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["2024-03-01"])) as ArrayRef,
            Arc::new(
                TimestampNanosecondArray::from(vec![before_first_open]).with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(
                TimestampNanosecondArray::from(vec![before_first_event]).with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(StringArray::from(vec!["full"])) as ArrayRef,
        ],
    )
    .expect("before-first session batch");
    let mut session_writer = ArrowWriter::try_new(
        File::create(tables.join("session_windows_xnys.parquet"))
            .expect("before-first session"),
        Arc::clone(&session_schema),
        None,
    )
    .expect("before-first session writer");
    session_writer
        .write(&session_batch)
        .expect("before-first session write");
    session_writer.close().expect("before-first session close");
}

fn xm2a_remove_late_reference_rows(ingress: &TempDir) {
    let path = ingress
        .path()
        .join("tables/reference_market_direction.parquet");
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        File::open(&path).expect("reference source for reuse"),
    )
    .expect("reference reuse reader");
    let schema = builder.schema().clone();
    let mut reader = builder.build().expect("reference reuse batches");
    let batch = reader
        .next()
        .expect("reference reuse batch")
        .expect("reference reuse batch is valid");
    assert_eq!(batch.num_rows(), 5);
    assert!(reader.next().is_none());
    let retained_input = batch.slice(0, 3);
    let value_index = schema.index_of("value").expect("reference value");
    let mut columns = retained_input.columns().to_vec();
    let values = batch
        .column(value_index)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("reference values");
    let mut retained_values = (0..3).map(|row| values.value(row)).collect::<Vec<_>>();
    // Make the source-domain oracle non-flat: a destination-domain SMA
    // over the already filled grid would incorrectly produce -1 at the
    // final reused destination, while source-domain SMA2 stays at 0.
    retained_values[2] = -1.0;
    columns[value_index] = Arc::new(Float64Array::from(retained_values)) as ArrayRef;
    let retained_batch = RecordBatch::try_new(Arc::clone(&schema), columns)
        .expect("reference reuse retained batch");
    let mut writer = ArrowWriter::try_new(
        File::create(&path).expect("reference reuse target"),
        Arc::clone(&schema),
        None,
    )
    .expect("reference reuse writer");
    writer
        .write(&retained_batch)
        .expect("reference reuse write");
    writer.close().expect("reference reuse close");
}

fn xm2a_set_reference_available_times(ingress: &TempDir, available_times: &[i64]) {
    let path = ingress
        .path()
        .join("tables/reference_market_direction.parquet");
    let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        File::open(&path).expect("reference cutoff source"),
    )
    .expect("reference cutoff reader");
    let schema = builder.schema().clone();
    let mut reader = builder.build().expect("reference cutoff batches");
    let batch = reader
        .next()
        .expect("reference cutoff batch")
        .expect("reference cutoff batch is valid");
    assert!(reader.next().is_none());
    assert_eq!(batch.num_rows(), available_times.len());
    let index = schema
        .index_of("available_timestamp")
        .expect("reference available timestamp");
    let mut columns = batch.columns().to_vec();
    let source = batch
        .column(index)
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .expect("reference available timestamp type");
    assert_eq!(source.len(), available_times.len());
    columns[index] =
        Arc::new(TimestampNanosecondArray::from(available_times.to_vec()).with_timezone("UTC"))
            as ArrayRef;
    let replaced = RecordBatch::try_new(Arc::clone(&schema), columns)
        .expect("reference cutoff replacement batch");
    let mut writer = ArrowWriter::try_new(
        File::create(&path).expect("reference cutoff target"),
        Arc::clone(&schema),
        None,
    )
    .expect("reference cutoff writer");
    writer.write(&replaced).expect("reference cutoff write");
    writer.close().expect("reference cutoff close");
}

fn xm2a_set_max_age(identity: &mut AvailabilityIdentity, value: &str) {
    match identity {
        AvailabilityIdentity::ProviderSessionClosePlusAssumedLag { max_age, .. }
        | AvailabilityIdentity::ProviderBarClosePlusAssumedLag { max_age, .. }
        | AvailabilityIdentity::ExplicitColumn { max_age, .. } => {
            *max_age = value.to_string();
        }
    }
}

fn xm2a_use_explicit_reference_availability(manifest: &mut MarketDataBundleV3) {
    let stream = &mut manifest.reference_streams[0];
    stream.source = ReferenceSource::LocalFile {
        path: "reference_market_direction.parquet".to_string(),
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
    stream.feature_identity.source = ExternalFeatureSourceIdentity::LocalFile {
        path: "reference_market_direction.parquet".to_string(),
        event_time_column: "event_timestamp".to_string(),
        available_time_column: "available_timestamp".to_string(),
    };
    stream.feature_identity.availability = AvailabilityIdentity::ExplicitColumn {
        lag: "PT0S".to_string(),
        lag_semantics: "not_applicable_explicit_column".to_string(),
        identity_component: "explicit_available_time".to_string(),
        event_time_field: "event_timestamp".to_string(),
        available_time_field: "available_timestamp".to_string(),
        max_age: "P1D".to_string(),
    };
    manifest
        .lineage
        .references
        .get_mut(&stream.feature_id)
        .expect("reference lineage")
        .availability_model = "explicit_column:PT0S:explicit_available_time".to_string();
}

fn xm2a_asof_manifest() -> MarketDataBundleV3 {
    let mut manifest: MarketDataBundleV3 =
        serde_json::from_str(XM2A_MANIFEST_FIXTURE).expect("XM-2A v3 fixture");
    manifest
        .tables
        .eligibility_mapping
        .as_mut()
        .expect("XM-2A eligibility declaration")
        .row_count = 0;
    manifest.mapping_derivation_policy.policy_id =
        "cross_market_session_eligibility.v2".to_string();
    manifest.mapping_derivation_policy.session_relation =
        "latest_available_at_destination_cutoff".to_string();
    for stream in &mut manifest.reference_streams {
        stream.feature_identity.alignment.policy_version =
            ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
        stream.feature_identity.alignment.session_relation =
            "latest_available_at_destination_cutoff".to_string();
        stream.feature_identity.alignment.carry_policy = "bounded_by_max_age".to_string();
    }
    manifest
        .lineage
        .source_units
        .get_mut("eligibility_mapping")
        .expect("XM-2A mapping lineage")[0]
        .unit_id = "cross_market_session_eligibility.v2".to_string();
    manifest
}

#[test]
fn runtime_replay_retains_reference_calendar_for_previous_session_proof() {
    let ingress = xm2a_raw_ingress();
    let (_output, manifest, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
    let reference = &manifest.reference_streams[0];
    assert_ne!(reference.session_window_table, manifest.execution_stream.session_window_table);
    let source_table = &manifest.tables.session_windows[&reference.session_window_table];
    let plan = RuntimeReplayTables::from_manifest(&manifest, true).expect("runtime table selection");
    let mut collector = RuntimeReplayFrameCollector::new(plan.table_ids());
    replay_market_data_bundle_v3_with_consumer(
        MarketDataBundleV3ReplayInput {
            manifest: manifest.clone(),
            bundle_root: bundle_root.to_string_lossy().into_owned(),
            batch_rows: 8_192,
        },
        &mut collector,
    )
    .expect("replay sealed cross-calendar fixture");
    assert!(collector.take(&source_table.table_id).expect("source calendar").height() > 0);
}

fn xm2a_asof_request_value(manifest: &MarketDataBundleV3) -> Value {
    let fixture: Value =
        serde_json::from_str(XM2A_ENGINE_REQUEST_FIXTURE).expect("XM-2A request fixture");
    let mut request = fixture["requests"][0].clone();
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["decision_plan"]["computed_fields"] = json!([]);
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["universe_config"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    if let Some(account) = request["simulation"]["account"].as_object_mut() {
        account.insert("starting_balance".to_string(), json!(100.0));
        account.remove("starting_balance_atoms");
        account.remove("dividend_settlement_policy");
        account.remove("dividend_reinvestment_policy");
    }
    if let Some(sim) = request["simulation"].as_object_mut() {
        sim.remove("cash_quantity_capability");
        sim.remove("instrument_terms");
    }
    let mut feature_identity =
        serde_json::to_value(&manifest.reference_streams[0].feature_identity)
            .expect("XM-2A feature identity");
    feature_identity["availability"]["display_value"] = json!("XM-2A fixture availability");
    request["data_requirements"]["external_features"] = json!([feature_identity]);
    request
}

fn xm2a_asof_request(manifest: &MarketDataBundleV3) -> EngineRequestV2 {
    serde_json::from_value(xm2a_asof_request_value(manifest))
        .expect("XM-2A request must deserialize")
}

fn xm2a_asof_request_with_sma2(manifest: &MarketDataBundleV3) -> EngineRequestV2 {
    let mut request = xm2a_asof_request_value(manifest);
    request["strategy"]["decision_plan"]["computed_fields"] = json!([{
        "name": "reference_sma2",
        "op": "indicator.sma",
        "source": "reference_market_direction",
        "period": 2,
        "evaluation_domain": {
            "kind": "reference_stream",
            "feature_id": "reference_market_direction"
        }
    }]);
    serde_json::from_value(request).expect("XM-2A SMA2 request must deserialize")
}

fn xm2d_add_fixture_selection_specs(request: &mut EngineRequestV2) {
    request.strategy.decision_plan.computed_fields.extend([
        json!({
            "name": "momentum_60",
            "op": "indicator.momentum",
            "source": "close",
            "period": 60
        }),
        json!({
            "name": "sma_200",
            "op": "indicator.sma",
            "source": "close",
            "period": 200
        }),
    ]);
}

fn xm2d_seal_asof_manifest(
    manifest: MarketDataBundleV3,
    ingress: &TempDir,
) -> (TempDir, MarketDataBundleV3, PathBuf) {
    let output = tempfile::tempdir().expect("XM-2D focused seal output");
    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("XM-2D focused real raw seal");
    let bundle_root = PathBuf::from(&report.bundle_root);
    let sealed: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(bundle_root.join("manifest.json"))
            .expect("XM-2D focused sealed manifest"),
    )
    .expect("XM-2D focused sealed manifest JSON");
    (output, sealed, bundle_root)
}

fn timestamp_column(name: &str, values: &[i64]) -> ArrowColumn {
    ArrowColumn::from_values(name, values)
        .cast(&DataType::Timestamp(
            TimeUnit::Nanosecond,
            Some("UTC".into()),
        ))
        .unwrap()
}

fn optional_timestamp_column(name: &str, values: &[Option<i64>]) -> ArrowColumn {
    ArrowColumn::from_values(name, values)
        .cast(&DataType::Timestamp(
            TimeUnit::Nanosecond,
            Some("UTC".into()),
        ))
        .unwrap()
}

#[test]
fn validated_record_batch_conversion_preserves_all_sealed_logical_types() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("text", ArrowDataType::Utf8, true),
        Field::new(
            "timestamp",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        ),
        Field::new("float", ArrowDataType::Float64, true),
        Field::new("integer", ArrowDataType::Int64, true),
        Field::new("flag", ArrowDataType::Boolean, true),
    ]));
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![Some("alpha"), None])),
        Arc::new(
            TimestampNanosecondArray::from(vec![Some(1_704_153_600_000_000_000), None])
                .with_timezone("UTC"),
        ),
        Arc::new(Float64Array::from(vec![Some(1.25), None])),
        Arc::new(Int64Array::from(vec![Some(7), None])),
        Arc::new(BooleanArray::from(vec![Some(true), None])),
    ];
    let batch = RecordBatch::try_new(schema, arrays).unwrap();

    let frame = ArrowTable::from_batch(&batch);

    assert_eq!(frame.height(), 2);
    assert_eq!(
        optional_string_values(&frame, "text").unwrap(),
        vec![Some("alpha".into()), None]
    );
    assert!(matches!(
        frame.column("timestamp").unwrap().dtype(),
        DataType::Timestamp(TimeUnit::Nanosecond, timezone)
            if timezone.as_deref().is_none_or(|zone| zone == "UTC")
    ));
    assert_eq!(
        frame
            .column("float")
            .unwrap()
            .f64()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(1.25), None]
    );
    assert_eq!(
        frame
            .column("integer")
            .unwrap()
            .i64()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(7), None]
    );
    assert_eq!(
        frame
            .column("flag")
            .unwrap()
            .bool()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(true), None]
    );
}

fn execution_stream(
    timestamp_convention: BarTimestampConventionV1,
) -> MarketDataExecutionStreamV2 {
    MarketDataExecutionStreamV2 {
        stream_id: "execution_1m".to_string(),
        role: MarketDataExecutionRoleV2::Execution,
        source: MarketDataExternalSourceV2 {
            kind: MarketDataExternalSourceKindV2::External,
            provider_id: "fixture".to_string(),
        },
        session_scope: BarSessionScopeV1::Regular,
        row_key_kind: MarketDataIndexKind::EventTimestamp,
        bar_spec: ContractBarSpecV1 {
            aggregation: BarAggregationKindV1::Time,
            step: 1,
            unit: ContractBarUnitV1::Minute,
            price_type: BarPriceTypeV1::Last,
            alignment: ContractBarAlignmentV1::SessionOpen,
        },
        timestamp_semantics: MarketDataTimestampSemanticsV2 {
            timestamp_convention,
            interval_boundary: match timestamp_convention {
                BarTimestampConventionV1::BarOpen => BarIntervalBoundaryV1::LeftClosedRightOpen,
                BarTimestampConventionV1::BarClose => {
                    BarIntervalBoundaryV1::LeftOpenRightClosed
                }
            },
            external_execution_sequence_column: "external_execution_sequence".to_string(),
            bar_open_time_column: "bar_open_timestamp".to_string(),
            bar_close_time_column: "bar_close_timestamp".to_string(),
            available_time_column: "available_timestamp".to_string(),
            session_label_column: "session_label".to_string(),
            availability_policy: BarAvailabilityPolicyV1::ExplicitTimestamp,
        },
        timeline_table: "execution_timeline".to_string(),
        ohlcv_tables: MarketDataOhlcvBindingsV2 {
            open: "open".to_string(),
            high: "high".to_string(),
            low: "low".to_string(),
            close: "close".to_string(),
            volume: "volume".to_string(),
        },
    }
}

fn request_execution_stream() -> BarStreamV1 {
    BarStreamV1 {
        stream_id: "execution_1m".to_string(),
        role: BarStreamRoleV1::Execution,
        source: BarStreamSourceV1::External {
            provider_id: "fixture".to_string(),
        },
        bar_spec: ContractBarSpecV1 {
            aggregation: BarAggregationKindV1::Time,
            step: 1,
            unit: ContractBarUnitV1::Minute,
            price_type: BarPriceTypeV1::Last,
            alignment: ContractBarAlignmentV1::SessionOpen,
        },
        timestamp_semantics: BarTimestampSemanticsV1 {
            timestamp_convention: BarTimestampConventionV1::BarOpen,
            interval_boundary: BarIntervalBoundaryV1::LeftClosedRightOpen,
            bar_open_time_column: "bar_open_timestamp".to_string(),
            bar_close_time_column: "bar_close_timestamp".to_string(),
            available_time_column: "available_timestamp".to_string(),
            session_label_column: "session_label".to_string(),
            availability_policy: BarAvailabilityPolicyV1::ExplicitTimestamp,
        },
    }
}

fn sealed_execution_stream() -> SealedExecutionStream {
    SealedExecutionStream {
        archived_contract_spec_sha256: None,
        account_inputs: None,
        market_type: None,
        stream_id: "execution_1m".to_string(),
        role: "execution".to_string(),
        symbols: vec!["AAA".to_string()],
        provider_id: "fixture".to_string(),
        connector_id: "fixture_rust_v1".to_string(),
        calendar_id: "XNYS".to_string(),
        timezone: "America/New_York".to_string(),
        session_scope: BarSessionScopeV1::Regular,
        price_basis: BarPriceBasisV1::Raw,
        bar_spec: BarSpec {
            aggregation: "time".to_string(),
            step: 1,
            unit: "minute".to_string(),
            price_type: "last".to_string(),
            partial_final_bar_policy: "omit".to_string(),
        },
        timestamp_semantics: ExecutionTimestampSemantics {
            timestamp_convention: BarTimestampConventionV1::BarOpen,
            interval_boundary: BarIntervalBoundaryV1::LeftClosedRightOpen,
            availability_policy: BarAvailabilityPolicyV1::ExplicitTimestamp,
        },
        table: "execution_rows".to_string(),
        session_window_table: "XNYS".to_string(),
        request_coverage: None,
    }
}

fn reference_stream() -> ReferenceStream {
    let availability_identity = AvailabilityIdentity::ExplicitColumn {
        lag: "PT0S".to_string(),
        lag_semantics: "not_applicable_explicit_column".to_string(),
        identity_component: "explicit_available_time".to_string(),
        event_time_field: "event_timestamp".to_string(),
        available_time_field: "available_timestamp".to_string(),
        max_age: "P1D".to_string(),
    };
    let feature_identity = serde_json::from_value(serde_json::json!({
        "schema_version": "external_feature_time.v1",
        "contract_id": "lo2cin4bt.external_feature_time.v1",
        "feature_id": "reference_market_direction",
        "source": {
            "kind": "local_file",
            "path": "reference.csv",
            "event_time_column": "event_timestamp",
            "available_time_column": "available_timestamp"
        },
        "field": "value",
        "bar_spec": {
            "aggregation": "time",
            "step": 1,
            "unit": "day",
            "price_type": "last",
            "partial_final_bar_policy": "omit"
        },
        "calendar_id": "XKRX",
        "timezone": "Asia/Seoul",
        "availability": {
            "model": "explicit_column",
            "lag": "PT0S",
            "lag_semantics": "not_applicable_explicit_column",
            "identity_component": "explicit_available_time",
            "event_time_field": "event_timestamp",
            "available_time_field": "available_timestamp",
            "max_age": "P1D"
        },
        "alignment": {
            "destination_execution_stream_id": "execution_1m",
            "destination_calendar_id": "XNYS",
            "destination_timezone": "America/New_York",
            "session_relation": "same_official_session_label",
            "carry_policy": "forbidden",
            "order_cutoff": {
                "model": "explicit_utc_timestamp_evidence",
                "timestamp_field": "order_cutoff_timestamp",
                "destination_open_field": "destination_open_timestamp",
                "comparison": "available_time <= order_cutoff < destination_session_open"
            },
            "close_action": "pre_scheduled_destination_session_close",
            "missing_destination_close": "fail_run"
        },
        "validator_replay": {
            "source": "raw_market_data_bundle_v3_tables",
            "policy": "non_circular_recompute",
            "evidence_fields": [
                "source_row_id",
                "value",
                "event_timestamp",
                "available_timestamp",
                "source_session_label",
                "destination_session_label",
                "order_cutoff_timestamp",
                "destination_open_timestamp",
                "scheduled_close_timestamp"
            ]
        }
    }))
    .expect("test reference feature identity must deserialize");
    ReferenceStream {
        feature_id: "reference_market_direction".to_string(),
        feature_identity,
        source: ReferenceSource::LocalFile {
            path: "reference.csv".to_string(),
            event_time_column: "event_timestamp".to_string(),
            available_time_column: "available_timestamp".to_string(),
        },
        connector_id: "local_file_rust_v1".to_string(),
        availability_identity,
        calendar_id: "XKRX".to_string(),
        timezone: "Asia/Seoul".to_string(),
        bar_spec: BarSpec {
            aggregation: "time".to_string(),
            step: 1,
            unit: "day".to_string(),
            price_type: "last".to_string(),
            partial_final_bar_policy: "omit".to_string(),
        },
        event_time_field: "event_timestamp".to_string(),
        available_time_field: "available_timestamp".to_string(),
        source_row_id_field: "source_row_id".to_string(),
        table: "reference_market_direction".to_string(),
        session_window_table: "XKRX".to_string(),
        request_coverage: None,
    }
}

fn reference_rows() -> ArrowTable {
    let first_event = parse_utc_nanos("2024-03-08T06:30:00Z").unwrap();
    let first_available = parse_utc_nanos("2024-03-08T06:30:01Z").unwrap();
    let second_event = parse_utc_nanos("2024-03-08T14:29:59Z").unwrap();
    let second_available = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
    let third_event = parse_utc_nanos("2024-03-11T13:29:59Z").unwrap();
    let third_available = parse_utc_nanos("2024-03-11T13:30:00Z").unwrap();
    ArrowTable::new(
        3,
        vec![
            ArrowColumn::from_values("feature_id", vec!["reference_market_direction"; 3]),
            ArrowColumn::from_values("symbol", vec!["KOSPI"; 3]),
            ArrowColumn::from_values("value", vec![-1.0, 99.0, 1.0]),
            timestamp_column("event_timestamp", &[first_event, second_event, third_event]),
            timestamp_column(
                "available_timestamp",
                &[first_available, second_available, third_available],
            ),
            ArrowColumn::from_values(
                "source_session_label",
                vec!["2024-03-08", "2024-03-08", "2024-03-11"],
            ),
            ArrowColumn::from_values(
                "source_row_id",
                vec!["kospi-1", "kospi-2", "kospi-3"],
            ),
        ],
    )
    .unwrap()
}

fn eligibility_rows() -> ArrowTable {
    let first_event = parse_utc_nanos("2024-03-08T06:30:00Z").unwrap();
    let first_available = parse_utc_nanos("2024-03-08T06:30:01Z").unwrap();
    let third_event = parse_utc_nanos("2024-03-11T13:29:59Z").unwrap();
    let third_available = parse_utc_nanos("2024-03-11T13:30:00Z").unwrap();
    let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
    let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").unwrap();
    ArrowTable::new(
        2,
        vec![
            ArrowColumn::from_values("feature_id", vec!["reference_market_direction"; 2]),
            ArrowColumn::from_values("source_row_id", vec!["kospi-1", "kospi-3"]),
            ArrowColumn::from_values(
                "source_session_label",
                vec!["2024-03-08", "2024-03-11"],
            ),
            ArrowColumn::from_values(
                "destination_session_label",
                vec![Some("2024-03-08"), Some("2024-03-11")],
            ),
            optional_timestamp_column(
                "order_cutoff_timestamp",
                &[
                    Some(first_open - 1_000_000_000),
                    Some(second_open - 1_000_000_000),
                ],
            ),
            optional_timestamp_column(
                "destination_open_timestamp",
                &[Some(first_open), Some(second_open)],
            ),
            timestamp_column("selected_event_timestamp", &[first_event, third_event]),
            timestamp_column(
                "selected_available_timestamp",
                &[first_available, third_available],
            ),
            ArrowColumn::from_values("eligible", vec![true, false]),
            ArrowColumn::from_values(
                "reason",
                vec!["eligible_available_by_cutoff", "available_after_cutoff"],
            ),
        ],
    )
    .unwrap()
}

fn reference_execution_timeline() -> ArrowTable {
    ArrowTable::new(
        3,
        vec![
            ArrowColumn::from_values(
                "Time",
                vec![
                    "2024-03-08T14:30:00Z",
                    "2024-03-08T14:31:00Z",
                    "2024-03-11T13:30:00Z",
                ],
            ),
            ArrowColumn::from_values(
                "session_label",
                vec!["2024-03-08", "2024-03-08", "2024-03-11"],
            ),
        ],
    )
    .unwrap()
}

fn reference_destination_sessions() -> Vec<MarketDataSessionWindowV2> {
    vec![
        MarketDataSessionWindowV2 {
            session_label: "2024-03-08".to_string(),
            open_timestamp: "2024-03-08T14:30:00Z".to_string(),
            close_timestamp: "2024-03-08T21:00:00Z".to_string(),
        },
        MarketDataSessionWindowV2 {
            session_label: "2024-03-11".to_string(),
            open_timestamp: "2024-03-11T13:30:00Z".to_string(),
            close_timestamp: "2024-03-11T20:00:00Z".to_string(),
        },
    ]
}

fn execution_frame(symbols: &[&str], events: &[i64], available: &[i64]) -> ArrowTable {
    let height = symbols.len();
    ArrowTable::new(
        height,
        vec![
            ArrowColumn::from_values("symbol", symbols),
            ArrowColumn::from_values("session_label", vec!["2024-03-08"; height]),
            timestamp_column("event_timestamp", events),
            timestamp_column("available_timestamp", available),
            ArrowColumn::from_values("open", vec![100.0; height]),
            ArrowColumn::from_values("high", vec![101.0; height]),
            ArrowColumn::from_values("low", vec![99.0; height]),
            ArrowColumn::from_values("close", vec![100.5; height]),
            ArrowColumn::from_values("volume", vec![10.0; height]),
        ],
    )
    .unwrap()
}

fn session_window() -> Vec<MarketDataSessionWindowV2> {
    vec![MarketDataSessionWindowV2 {
        session_label: "2024-03-08".to_string(),
        open_timestamp: "2024-03-08T14:30:00Z".to_string(),
        close_timestamp: "2024-03-08T21:00:00Z".to_string(),
    }]
}

#[test]
fn execution_coverage_keeps_compact_metadata_and_exact_source_selection() {
    let base = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
    let events = (0..8)
        .flat_map(|i| [base + i * 60_000_000_000; 2])
        .collect::<Vec<_>>();
    let available = events
        .iter()
        .map(|value| value + 60_000_000_000)
        .collect::<Vec<_>>();
    let symbols = (0..8).flat_map(|_| ["BBB", "AAA"]).collect::<Vec<_>>();
    let ids = (0..8)
        .flat_map(|i| [format!("BBB-{i}"), format!("AAA-{i}")])
        .collect::<Vec<_>>();
    let mut source = execution_frame(&symbols, &events, &available);
    source
        .with_column(ArrowColumn::from_values("source_row_id", ids))
        .unwrap();
    let times = (0..8)
        .map(|i| format_timestamp(base + i * 60_000_000_000).unwrap())
        .collect::<Vec<_>>();
    let timeline = ArrowTable::new(
        8,
        vec![
            ArrowColumn::from_values("Time", times),
            ArrowColumn::from_values("session_label", vec!["2024-03-08"; 8]),
        ],
    )
    .unwrap();
    let facts = build_execution_coverage_facts(
        &source,
        &timeline,
        &["AAA".into(), "BBB".into()],
        &execution_stream(BarTimestampConventionV1::BarClose),
        &session_window(),
    )
    .unwrap();
    let stored = facts.source_columns.as_ref().unwrap();
    for (original_name, column) in [
        ("source_row_id", &stored.row_ids),
        ("event_timestamp", &stored.events),
        ("available_timestamp", &stored.available),
    ] {
        let source_array = &source.column(original_name).unwrap().chunks()[0];
        let projected = &column.chunks()[0];
        assert_eq!(
            source_array.to_data().buffers()[0].as_ptr(),
            projected.to_data().buffers()[0].as_ptr(),
            "coverage copied an immutable source buffer"
        );
    }
    let records = facts.materialize().unwrap();
    assert_eq!(records.len(), 8);
    for (i, record) in records.iter().enumerate() {
        assert_eq!(
            record.selected_source_row_id.as_deref(),
            Some(format!("AAA-{i}").as_str())
        );
        assert_eq!(
            record.selected_event_timestamp.as_deref(),
            Some(
                format_timestamp(base + i as i64 * 60_000_000_000)
                    .unwrap()
                    .as_str()
            )
        );
        assert_eq!(
            record.selected_available_timestamp.as_deref(),
            Some(
                format_timestamp(base + (i as i64 + 1) * 60_000_000_000)
                    .unwrap()
                    .as_str()
            )
        );
        assert_eq!(
            record.destination_open_timestamp.as_deref(),
            Some("2024-03-08T14:30:00Z")
        );
        assert_eq!(record.projection_status, "usable");
        assert_eq!(record.expectation_status, "unknown");
    }
    let mut null_id_source = source.clone();
    let ids = (0..source.height())
        .map(|i| if i == 0 { None } else { Some("present") })
        .collect::<Vec<_>>();
    null_id_source
        .with_column(ArrowColumn::from_values("source_row_id", ids))
        .unwrap();
    let error = build_execution_coverage_facts(
        &null_id_source,
        &timeline,
        &["AAA".into(), "BBB".into()],
        &execution_stream(BarTimestampConventionV1::BarClose),
        &session_window(),
    )
    .err()
    .unwrap();
    assert_eq!(error, "source_row_id contains null");
    let mut null_time_source = source.clone();
    let values = available
        .iter()
        .enumerate()
        .map(|(i, value)| if i == 0 { None } else { Some(*value) })
        .collect::<Vec<_>>();
    let times = ArrowColumn::from_values("available_timestamp", values)
        .cast(&DataType::Timestamp(
            TimeUnit::Nanosecond,
            Some("UTC".into()),
        ))
        .unwrap();
    null_time_source.with_column(times).unwrap();
    let error = build_execution_coverage_facts(
        &null_time_source,
        &timeline,
        &["AAA".into(), "BBB".into()],
        &execution_stream(BarTimestampConventionV1::BarClose),
        &session_window(),
    )
    .err()
    .unwrap();
    assert_eq!(error, "available_timestamp contains null");
    let mut missing_timeline = timeline.clone();
    missing_timeline
        .with_column(ArrowColumn::from_values("Time", vec!["absent"; 8]))
        .unwrap();
    let error = build_execution_coverage_facts(
        &source,
        &missing_timeline,
        &["AAA".into(), "BBB".into()],
        &execution_stream(BarTimestampConventionV1::BarClose),
        &session_window(),
    )
    .err()
    .unwrap();
    assert!(error.contains("execution coverage row is missing"));
    let mut noncanonical = timeline.clone();
    noncanonical
        .with_column(
            ArrowColumn::from_values("Time", vec!["2024-03-08T14:30:00.000000000Z"; 8]),
        )
        .unwrap();
    let error = build_execution_coverage_facts(
        &source,
        &noncanonical,
        &["AAA".into()],
        &execution_stream(BarTimestampConventionV1::BarClose),
        &session_window(),
    )
    .err()
    .unwrap();
    assert_eq!(
        error,
        "v3 runtime execution coverage row is missing: 2024-03-08T14:30:00.000000000Z"
    );
    // Duplicate keys across chunks retain the last selected symbol row.
    let mut chunked = source.clone();
    chunked.vstack_mut(&source).unwrap();
    let mut session_stream = execution_stream(BarTimestampConventionV1::BarClose);
    session_stream.row_key_kind = MarketDataIndexKind::SessionLabel;
    let session_timeline = ArrowTable::new(
        1,
        vec![
            ArrowColumn::from_values("Time", ["2024-03-08"]),
            ArrowColumn::from_values("session_label", ["2024-03-08"]),
        ],
    )
    .unwrap();
    let selected = build_execution_coverage_facts(
        &chunked,
        &session_timeline,
        &["AAA".into(), "BBB".into()],
        &session_stream,
        &session_window(),
    )
    .unwrap();
    assert_eq!(selected.source_rows, vec![31]);
    assert_eq!(
        selected.materialize().unwrap()[0]
            .selected_source_row_id
            .as_deref(),
        Some("AAA-7")
    );
    let selected = build_execution_coverage_facts(
        &chunked,
        &timeline,
        &["AAA".into(), "BBB".into()],
        &execution_stream(BarTimestampConventionV1::BarClose),
        &session_window(),
    )
    .unwrap();
    assert_eq!(
        selected.source_rows,
        (0..8).map(|i| 17 + 2 * i).collect::<Vec<_>>()
    );
    assert!(
        facts.resident_row_metadata_bytes() <= 512 + 32 * records.len(),
        "coverage retained a full owned record for every row"
    );
}

#[test]
fn source_reference_keys_reuse_original_ids_and_keep_feature_identity() {
    let feature = "first_feature".to_string();
    let other_feature = "second_feature".to_string();
    let row_id = "same_provider_row_123".to_string();
    let key = reference_source_key(&feature, &row_id);
    assert_eq!(key.0.as_ptr(), feature.as_ptr(), "feature id cloned");
    assert_eq!(key.1.as_ptr(), row_id.as_ptr(), "source row id cloned");
    let other_key = reference_source_key(&other_feature, &row_id);
    let rows = HashMap::from([(key, 10), (other_key, 20)]);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows.get(&reference_source_key(&feature, &row_id)),
        Some(&10)
    );
    assert_eq!(
        rows.get(&reference_source_key(&other_feature, &row_id)),
        Some(&20)
    );
    assert!(!rows.contains_key(&reference_source_key(&feature, "absent")));
}

#[test]
fn reference_native_columns_preserve_null_type_and_canonical_clock_contracts() {
    let ticks = [i64::MIN, -1, 0, 1, i64::MAX];
    let mut clocks = ArrowTable::new(3, vec![timestamp_column("clock", &ticks[..3])]).unwrap();
    clocks
        .vstack_mut(&ArrowTable::new(2, vec![timestamp_column("clock", &ticks[3..])]).unwrap())
        .unwrap();
    let native = reference_timestamp_column(&clocks, "clock").unwrap();
    assert!(native.chunks().len() > 1);
    let actual = native
        .i64()
        .unwrap()
        .iter()
        .flatten()
        .map(|ns| format_timestamp(ns).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(actual, timestamp_strings(&clocks, "clock").unwrap());
    let nullable = ArrowColumn::from_values("clock", [Some(0i64), None])
        .cast(&DataType::Timestamp(TimeUnit::Nanosecond, None))
        .unwrap();
    let nullable = ArrowTable::new(2, vec![nullable]).unwrap();
    assert_eq!(
        reference_timestamp_column(&nullable, "clock").unwrap_err(),
        timestamp_strings(&nullable, "clock").unwrap_err()
    );
    let wrong_unit = ArrowColumn::from_values("clock", [0i64])
        .cast(&DataType::Timestamp(TimeUnit::Millisecond, None))
        .unwrap();
    let wrong_unit = ArrowTable::new(1, vec![wrong_unit]).unwrap();
    assert_eq!(
        reference_timestamp_column(&wrong_unit, "clock").unwrap_err(),
        timestamp_strings(&wrong_unit, "clock").unwrap_err()
    );
    let numeric = df!("id" => &[1i64, 2]).unwrap();
    let view = reference_string_column(&numeric, "id").unwrap();
    assert_eq!(
        view.str().unwrap().iter().flatten().collect::<Vec<_>>(),
        string_values(&numeric, "id").unwrap()
    );
    let nullable = df!("id" => &[Some("ok"), None]).unwrap();
    assert_eq!(
        reference_string_column(&nullable, "id").unwrap_err(),
        string_values(&nullable, "id").unwrap_err()
    );
}

#[test]
fn reference_evidence_does_not_retain_decoded_timestamp_history() {
    // The raw index needs two native clocks, one source position and a borrowed
    // session. It must not also carry two timestamp string owners per row.
    assert!(
        std::mem::size_of::<ReferenceEvidence>() <= 48,
        "raw reference evidence still retains decoded timestamp history: {} bytes/row",
        std::mem::size_of::<ReferenceEvidence>()
    );
}

#[test]
fn reference_metadata_shares_source_columns_and_validates_time() {
    let frame = reference_rows();
    let sessions = reference_string_column(&frame, "source_session_label").unwrap();
    let events = reference_timestamp_column(&frame, "event_timestamp").unwrap();
    let available = reference_timestamp_column(&frame, "available_timestamp").unwrap();
    let session = sessions.str().unwrap().get(0).unwrap();
    let evidence = reference_evidence_from_columns(
        0,
        session,
        events.i64().unwrap().get(0).unwrap(),
        available.i64().unwrap().get(0).unwrap(),
    );
    assert_eq!(evidence.source_index, 0);
    assert_eq!(
        format_timestamp(evidence.event_ns).unwrap(),
        timestamp_strings(&frame, "event_timestamp").unwrap()[0]
    );
    assert_eq!(
        format_timestamp(evidence.available_ns).unwrap(),
        timestamp_strings(&frame, "available_timestamp").unwrap()[0]
    );
    assert_eq!(
        evidence.source_session_label.as_ptr(),
        frame
            .column("source_session_label")
            .unwrap()
            .str()
            .unwrap()
            .get(0)
            .unwrap()
            .as_ptr(),
        "session history cloned"
    );
    let physical = frame
        .column("event_timestamp")
        .unwrap()
        .cast(&DataType::Int64)
        .unwrap();
    assert_eq!(
        events.i64().unwrap().downcast_iter().next().unwrap().values().as_ptr(),
        physical.i64().unwrap().downcast_iter().next().unwrap().values().as_ptr(),
        "native clock buffer copied"
    );
    for name in ["feature_id", "source_row_id", "source_session_label"] {
        let view = reference_string_column(&frame, name).unwrap();
        assert!(
            std::ptr::eq(
                view.chunks()[0].as_ref(),
                frame
                    .column(name)
                    .unwrap()

                    .chunks()[0]
                    .as_ref()
            ),
            "{name} copied its source buffer"
        );
    }
    let invalid = df!("event_timestamp" => &["bad"]).unwrap();
    assert_eq!(
        reference_timestamp_column(&invalid, "event_timestamp").unwrap_err(),
        timestamp_strings(&invalid, "event_timestamp").unwrap_err()
    );
}

fn compact_reference_fixture(rows: &[(&str, &str, i64, i64)]) -> ArrowTable {
    df!("id" => rows.iter().map(|row| row.0).collect::<Vec<_>>(),
        "session" => rows.iter().map(|row| row.1).collect::<Vec<_>>(),
        "event" => rows.iter().map(|row| row.2).collect::<Vec<_>>(),
        "available" => rows.iter().map(|row| row.3).collect::<Vec<_>>())
    .unwrap()
}

fn compact_reference_index<'a>(
    feature: &'a str,
    frame: &'a ArrowTable,
) -> ReferenceRowIndex<'a> {
    let mut rows = ReferenceRowIndex::new_with_position_budget(
        feature,
        frame.column("id").unwrap().str().unwrap(),
        frame.column("session").unwrap().str().unwrap(),
        frame.column("event").unwrap().i64().unwrap(),
        frame.column("available").unwrap().i64().unwrap(),
        usize::MAX,
    )
    .unwrap();
    for (index, id) in rows.source_ids.iter().flatten().enumerate() {
        assert!(rows.positions.insert(id, index).is_none());
    }
    rows
}

#[test]
fn source_projection_shares_session_keys_and_preserves_cutoff_selection() {
    let fixture = compact_reference_fixture(&[
        ("z", "day1", 10, 20),
        ("a", "day1", 10, 20),
        ("future", "day1", 30, 40),
        ("other", "day2", 50, 60),
    ]);
    let raw_rows = compact_reference_index("reference", &fixture);
    assert_eq!(std::mem::size_of_val(raw_rows.iter().next().unwrap().1),
        std::mem::size_of::<usize>(),
        "raw index must retain only the row position; clocks and session belong to shared columns");
    let sessions = build_reference_session_index(&raw_rows);
    assert_eq!(sessions.len(), 2);
    assert_eq!(sessions.get("day1").unwrap().len(), 3);
    for (session, indices) in &sessions {
        assert!(
            raw_rows
                .sessions
                .iter()
                .flatten()
                .any(|value| session.as_ptr() == value.as_ptr()),
            "session index cloned session label"
        );
        for index in indices {
            let key = raw_rows.key(*index).unwrap();
            let evidence = raw_rows.evidence(*index).unwrap();
            let original_key = raw_rows.positions.get_key_value(key.1).unwrap().0;
            assert_eq!(*session, evidence.source_session_label);
            assert_eq!(
                key.1.as_ptr(),
                original_key.as_ptr(),
                "session index cloned source row id"
            );
        }
    }
    let keys = sessions.get("day1").unwrap();
    let mut observer = NoopProjectionOperationObserver;
    let (selected, _, eligible) = select_reference_evidence_with_observer(
        keys.iter().copied(),
        &raw_rows,
        Some(20),
        &mut observer,
    )
    .unwrap();
    assert_eq!(selected.1, "a");
    assert!(eligible);
    let (selected, _, eligible) = select_reference_evidence_with_observer(
        keys.iter().copied(),
        &raw_rows,
        Some(19),
        &mut observer,
    )
    .unwrap();
    assert_eq!(selected.1, "future");
    assert!(!eligible);
    let (selected, _, eligible) = select_reference_evidence_with_observer(
        keys.iter().rev().copied(),
        &raw_rows,
        Some(20),
        &mut observer,
    )
    .unwrap();
    assert_eq!(selected.1, "a");
    assert!(eligible);
}

#[test]
fn compact_reference_lookup_is_feature_bound_and_supports_chunked_native_columns() {
    let mut fixture = compact_reference_fixture(&[("same-id", "day1", -1, 0)]);
    fixture
        .vstack_mut(&compact_reference_fixture(&[("later", "day2", 10, 20)]))
        .unwrap();
    let rows = compact_reference_index("first", &fixture);
    assert!(rows.get(&("second", "same-id")).unwrap().is_none());
    assert!(rows.get(&("first", "missing")).unwrap().is_none());
    let first = rows.get(&("first", "same-id")).unwrap().unwrap();
    assert_eq!(
        (first.source_index, first.event_ns, first.available_ns),
        (0, -1, 0)
    );
    let later = rows.get(&("first", "later")).unwrap().unwrap();
    assert_eq!(
        (later.source_index, later.event_ns, later.available_ns),
        (1, 10, 20)
    );
    assert_eq!(
        later.source_session_label.as_ptr(),
        fixture
            .column("session")
            .unwrap()
            .str()
            .unwrap()
            .get(1)
            .unwrap()
            .as_ptr()
    );
    assert_eq!(rows.positions.len(), 2);
}

#[test]
fn shared_disk_reference_selection_matches_strict_and_asof_cutoffs() {
    let fixture = compact_reference_fixture(&[
        ("z", "day1", -10, -5),
        ("a", "day1", -10, -5),
        ("future", "day1", 10, 20),
        ("é", "day2", 10, 20),
        ("中", "day2", 10, 20),
        ("older", "day2", 9, 20),
    ]);
    let memory = compact_reference_index("reference", &fixture);
    let mut disk = ReferenceRowIndex::new_with_position_budget(
        "reference",
        fixture.column("id").unwrap().str().unwrap(),
        fixture.column("session").unwrap().str().unwrap(),
        fixture.column("event").unwrap().i64().unwrap(),
        fixture.column("available").unwrap().i64().unwrap(),
        0,
    )
    .unwrap();
    for (i, id) in disk.source_ids.iter().flatten().enumerate() {
        assert!(!disk.insert_position(id, i).unwrap());
    }
    disk.finish_positions().unwrap();
    let sessions = build_reference_session_index(&memory);
    for session in ["day1", "day2"] {
        for cutoff in [None, Some(-6), Some(-5), Some(19), Some(20), Some(i64::MAX)] {
            let expected = select_reference_evidence_with_observer(
                sessions[session].iter().copied(),
                &memory,
                cutoff,
                &mut NoopProjectionOperationObserver,
            )
            .unwrap();
            let actual = disk.select_disk_session(session, cutoff).unwrap().unwrap();
            assert_eq!(
                (actual.0, actual.1.source_index, actual.2),
                (expected.0, expected.1.source_index, expected.2)
            );
        }
    }
    assert!(disk
        .select_disk_session("missing", Some(0))
        .unwrap()
        .is_none());
    let sorted = build_asof_reference_index(&memory);
    for cutoff in [-20, -5, 19, 20, i64::MAX] {
        assert_eq!(
            disk.select_disk_asof(cutoff)
                .unwrap()
                .map(|r| r.source_index),
            select_asof_reference_evidence(&sorted, cutoff).map(|r| r.source_index)
        );
    }
}

#[test]
fn disk_reference_positions_preserve_feature_binding_duplicates_and_errors() {
    let fixture =
        compact_reference_fixture(&[("same", "day1", -1, 0), ("é中", "day2", 10, 20)]);
    let mut rows = ReferenceRowIndex::new_with_position_budget(
        "feature",
        fixture.column("id").unwrap().str().unwrap(),
        fixture.column("session").unwrap().str().unwrap(),
        fixture.column("event").unwrap().i64().unwrap(),
        fixture.column("available").unwrap().i64().unwrap(),
        0,
    )
    .unwrap();
    assert!(rows.positions.is_empty());
    assert!(!rows.insert_position("same", 0).unwrap());
    assert!(!rows.insert_position("é中", 1).unwrap());
    assert!(rows.insert_position("same", 1).unwrap());
    rows.finish_positions().unwrap();
    assert_eq!(rows.position(&("feature", "same")).unwrap(), Some(0));
    assert_eq!(rows.position(&("feature", "é中")).unwrap(), Some(1));
    assert_eq!(rows.position(&("other", "same")).unwrap(), None);
    assert_eq!(rows.position(&("feature", "missing")).unwrap(), None);
    let evidence = rows.get(&("feature", "é中")).unwrap().unwrap();
    assert_eq!(
        (
            evidence.source_index,
            evidence.event_ns,
            evidence.available_ns
        ),
        (1, 10, 20)
    );
    let path = rows.disk_positions.as_ref().unwrap().path();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TABLE positions")
        .unwrap();
    assert!(rows
        .position(&("feature", "same"))
        .unwrap_err()
        .contains("reference position disk index failed"));
    drop(rows);
    assert!(!path.exists());
}

#[test]
fn bounded_asof_disk_index_matches_memory_cutoffs_ties_and_cleanup() {
    let fixture = compact_reference_fixture(&[
        ("z", "day", -10, -5),
        ("a", "day", -10, -5),
        ("older-event", "day", -11, -5),
        ("future", "day", 100, 101),
        ("unicode-中", "day", 10, 20),
        ("unicode-é", "day", 10, 20),
    ]);
    let rows = compact_reference_index("reference", &fixture);
    let memory = BoundedAsOfIndex::build(&rows, usize::MAX).unwrap();
    let disk = BoundedAsOfIndex::build(&rows, 0).unwrap();
    let path = disk.disk_path().unwrap().to_path_buf();
    assert!(path.exists());
    for cutoff in [-20, -6, -5, 0, 19, 20, 100, 101, i64::MAX] {
        let expected = memory.select(&rows, cutoff).unwrap();
        let actual = disk.select(&rows, cutoff).unwrap();
        assert_eq!(
            actual
                .as_ref()
                .map(|r| (r.source_id, r.source_index, r.event_ns, r.available_ns)),
            expected.as_ref().map(|r| (
                r.source_id,
                r.source_index,
                r.event_ns,
                r.available_ns
            ))
        );
    }
    assert_eq!(disk.select(&rows, -5).unwrap().unwrap().source_id, "a");
    assert_eq!(disk.disk_cache_settings(), Some((-2048, 1, 0)));
    drop(disk);
    assert!(!path.exists(), "disk index lease did not clean up");
}

#[test]
fn bounded_asof_budget_boundary_and_disk_error_never_fall_back() {
    let fixture = compact_reference_fixture(&[("one", "day", 1, 2)]);
    let rows = compact_reference_index("reference", &fixture);
    let boundary = std::mem::size_of::<IndexedReferenceEvidence>();
    assert!(matches!(
        BoundedAsOfIndex::build(&rows, boundary).unwrap(),
        BoundedAsOfIndex::Memory(_)
    ));
    let disk = BoundedAsOfIndex::build(&rows, boundary - 1).unwrap();
    let path = disk.disk_path().unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TABLE refs")
        .unwrap();
    assert!(disk
        .select(&rows, 2)
        .unwrap_err()
        .contains("runtime as-of disk index failed"));
    drop(disk);
    assert!(!path.exists());
}

#[test]
fn source_projection_shares_sort_evidence_and_preserves_tie_order() {
    let fixture = compact_reference_fixture(&[
        (
            "z",
            "2024-03-08",
            parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
            parse_utc_nanos("2024-03-08T14:31:00Z").unwrap(),
        ),
        (
            "a",
            "2024-03-08",
            parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
            parse_utc_nanos("2024-03-08T14:31:00Z").unwrap(),
        ),
        (
            "future",
            "2024-03-08",
            parse_utc_nanos("2024-03-08T14:32:00Z").unwrap(),
            parse_utc_nanos("2024-03-08T14:33:00Z").unwrap(),
        ),
    ]);
    let raw_rows = compact_reference_index("reference", &fixture);
    let indexed = build_asof_reference_index(&raw_rows);
    assert_eq!(
        indexed
            .iter()
            .map(|item| item.source_id)
            .collect::<Vec<_>>(),
        vec!["z", "a", "future"]
    );
    let cutoff = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
    assert_eq!(
        select_asof_reference_evidence(&indexed, cutoff)
            .unwrap()
            .source_id,
        "a"
    );
    assert!(select_asof_reference_evidence(&indexed, cutoff - 1).is_none());
    assert!(std::mem::size_of::<IndexedReferenceEvidence>() <= 40);
    for item in indexed {
        let key = raw_rows.key(item.source_index).unwrap();
        let original = raw_rows.evidence(item.source_index).unwrap();
        assert_eq!(
            item.source_id.as_ptr(),
            key.1.as_ptr(),
            "sort index cloned source row id"
        );
        assert_eq!(item.event_ns, original.event_ns);
        assert_eq!(item.available_ns, original.available_ns);
    }
}

#[test]
fn validated_replay_batches_do_not_accumulate_unbounded_heap_frames() {
    let spec = TableSpec {
    source_derivation_input: None,
    stock_price_basis_policy: None,
        table_id: "wide_numeric_source".into(),
        role: "reference_rows".into(),
        transport: "parquet".into(),
        path: "unused.parquet".into(),
        row_count: 20 * 8192,
        ordered_fields: vec![],
        logical_rows_hash_algorithm: "test".into(),
        logical_rows_hash: "test".into(),
    };
    let schema = Arc::new(arrow_schema::Schema::new(
        (0..64)
            .map(|i| {
                arrow_schema::Field::new(format!("value_{i}"), ArrowDataType::Float64, false)
            })
            .collect::<Vec<_>>(),
    ));
    let mut collector =
        RuntimeReplayFrameCollector::new(BTreeSet::from([spec.table_id.clone()]));
    for number in 0..20 {
        let array: arrow_array::ArrayRef =
            Arc::new(Float64Array::from(vec![number as f64; 8192]));
        let mut batch = RecordBatch::try_new(schema.clone(), vec![array; 64]).unwrap();
        if number == 0 {
            let mut bytes = Vec::new();
            {
                let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut bytes, &schema).unwrap();
                writer.write(&batch).unwrap();
                writer.finish().unwrap();
            }
            // IPC readers may back every column with the same allocation.
            let mut reader = arrow_ipc::reader::FileReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
            batch = reader.next().unwrap().unwrap();
        }
        collector.consume_validated_batch(&spec, &batch).unwrap();
        let heap_bytes = collector
            .frames
            .values()
            .flatten()
            .map(ArrowTable::estimated_size)
            .sum::<usize>();
        assert!(
            heap_bytes <= 64 * 1024 * 1024,
            "validated batches accumulate full heap history: {heap_bytes} bytes"
        );
    }
    let frame = collector.take(&spec.table_id).unwrap();
    assert_eq!(frame.height(), spec.row_count);
    assert_eq!(
        frame.column("value_0").unwrap().f64().unwrap().get(0),
        Some(0.0)
    );
    assert_eq!(
        frame
            .column("value_63")
            .unwrap()
            .f64()
            .unwrap()
            .get(spec.row_count - 1),
        Some(19.0)
    );
}

#[test]
fn mapped_replay_transport_preserves_bits_nulls_clocks_order_and_cleanup() {
    let mut collector = RuntimeReplayFrameCollector::new(BTreeSet::from(["mixed".into()]));
    collector.retained_byte_budget = 0;
    let nan = f64::from_bits(0x7ff8_0000_0000_0042);
    let expected = ArrowTable::new(
        3,
        vec![
            ArrowColumn::from_values("number", [Some(-0.0), Some(nan), None]),
            ArrowColumn::from_values(
                "text",
                [Some("第一個長來源識別包含真實UTF8文字"), None, Some("last")],
            ),
            timestamp_column("clock", &[-1, 1, 123_456_789]),
            ArrowColumn::from_values("flag", [Some(true), None, Some(false)]),
        ],
    )
    .unwrap();
    collector
        .retain_validated_frame("mixed", expected.clone())
        .unwrap();
    assert!(collector.frames.is_empty());
    let path = collector.spill_files["mixed"][0].clone();
    let actual = collector.take("mixed").unwrap();
    assert_eq!(actual.schema(), expected.schema());
    let expected_text = expected.column("text").unwrap().str().unwrap();
    let actual_text = actual.column("text").unwrap().str().unwrap();
    assert!(actual_text.iter().eq(expected_text.iter()));
    let values = actual.column("number").unwrap().f64().unwrap();
    assert_eq!(values.get(0).unwrap().to_bits(), (-0.0f64).to_bits());
    assert_eq!(values.get(1).unwrap().to_bits(), nan.to_bits());
    assert_eq!(values.get(2), None);
    assert_eq!(
        actual
            .column("flag")
            .unwrap()
            .bool()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(true), None, Some(false)]
    );
    assert_eq!(
        reference_timestamp_column(&actual, "clock")
            .unwrap()
            .i64()
            .unwrap()
            .iter()
            .flatten()
            .collect::<Vec<_>>(),
        vec![-1, 1, 123_456_789]
    );
    assert!(path.exists());
    drop(actual);
    drop(collector);
    assert!(!path.exists(), "source scratch survived its final owner");
}

#[test]
fn timestamp_columns_are_rendered_as_canonical_utc_rfc3339() {
    let nanos = parse_utc_nanos("2024-03-08T14:30:00.123456789Z").unwrap();
    let frame = ArrowTable::new(1, vec![timestamp_column("event_timestamp", &[nanos])]).unwrap();

    assert_eq!(
        timestamp_strings(&frame, "event_timestamp").unwrap(),
        vec!["2024-03-08T14:30:00.123456789Z"]
    );
}

#[test]
fn r2_sparse_prehistory_keeps_unavailable_and_finance_complete() {
    let before = parse_utc_nanos("2024-03-07T21:00:00Z").unwrap();
    let current = parse_utc_nanos("2024-03-08T21:00:00Z").unwrap();
    let mut source = execution_frame(&["AAA", "AAA", "BBB"], &[before, current, current], &[before, current, current]);
    source.with_column(ArrowColumn::from_values("session_label", &["2024-03-07", "2024-03-08", "2024-03-08"])).unwrap();
    let symbols = vec!["AAA".into(), "BBB".into()];
    let mut stream = execution_stream(BarTimestampConventionV1::BarClose);
    stream.bar_spec.unit = ContractBarUnitV1::Day;
    stream.row_key_kind = MarketDataIndexKind::SessionLabel;
    let mut sessions = session_window();
    sessions.insert(0, MarketDataSessionWindowV2 {session_label:"2024-03-07".into(),open_timestamp:"2024-03-07T14:30:00Z".into(),close_timestamp:"2024-03-07T21:00:00Z".into()});
    assert!(build_execution_frames(&source, &symbols, &stream, &sessions).is_err());
    let (_, timeline, tables) = build_execution_frames_controlled(&source, &symbols, &stream, &sessions, None, None, Some("2024-03-08")).unwrap();
    assert_eq!(timeline.height(), 2);
    let b = tables["close"].column("BBB").unwrap().f64().unwrap();
    assert!(b.get(0).unwrap().is_nan()); assert_eq!(b.get(1), Some(100.5));
    let disk = disk_execution_order(source.column("symbol").unwrap().str().unwrap(), source.column("session_label").unwrap().str().unwrap(), reference_timestamp_column(&source,"event_timestamp").unwrap().i64().unwrap(), &symbols, true, None, Some("2024-03-08")).unwrap();
    assert_eq!(disk["BBB"].as_slice(), &[usize::MAX, 2]);
    let missing_finance=source.slice(0,2);
    assert!(build_execution_frames_controlled(&missing_finance,&symbols,&stream,&sessions,None,None,Some("2024-03-08")).is_err());
    assert!(disk_execution_order(missing_finance.column("symbol").unwrap().str().unwrap(),missing_finance.column("session_label").unwrap().str().unwrap(),reference_timestamp_column(&missing_finance,"event_timestamp").unwrap().i64().unwrap(),&symbols,true,None,Some("2024-03-08")).is_err());
}

#[test]
fn execution_wide_tables_share_one_time_buffer_and_preserve_row_identity() {
    let first = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
    let second = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
    let source = execution_frame(
        &["BBB", "AAA", "AAA", "BBB"],
        &[first, second, first, second],
        &[
            first + 60_000_000_000,
            second + 60_000_000_000,
            first + 60_000_000_000,
            second + 60_000_000_000,
        ],
    );
    let symbols = vec!["AAA".to_string(), "BBB".to_string()];
    let stream = execution_stream(BarTimestampConventionV1::BarOpen);
    let (_, timeline, tables) =
        build_execution_frames(&source, &symbols, &stream, &session_window()).unwrap();
    let expected = vec!["2024-03-08T14:31:00Z", "2024-03-08T14:30:00Z"];
    if let Ok(root) = std::env::var("LO2CIN4BT_EXECUTION_FRAME_BASELINE") {
        let snapshot = |frame: &ArrowTable| {
            serde_json::Value::Array(
            frame.columns().iter().map(|column| serde_json::json!({
                "name": column.name(), "dtype": format!("{:?}", column.dtype()),
                "values": (0..frame.height()).map(|row|
                    column.value_text(row)).collect::<Vec<_>>()
            })).collect())
        };
        let value = serde_json::json!({"timeline": snapshot(&timeline),
            "tables": tables.iter().map(|(name, frame)|
                (name.to_string(), snapshot(frame))).collect::<BTreeMap<_, _>>()});
        let path = std::path::Path::new(&root).join("original-execution-frames.json");
        if path.exists() {
            let original: serde_json::Value =
                serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(
                value, original,
                "all execution frames changed from original builder"
            );
        } else {
            std::fs::write(path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
        }
    }
    assert_eq!(string_values(&timeline, "Time").unwrap(), expected);
    let shared_chunk = timeline
        .column("Time")
        .unwrap()

        .chunks()[0]
        .as_ref();
    for (name, expected_price) in [
        ("open", 100.0),
        ("high", 101.0),
        ("low", 99.0),
        ("close", 100.5),
        ("volume", 10.0),
    ] {
        let frame = &tables[name];
        assert_eq!(string_values(frame, "Time").unwrap(), expected);
        for symbol in &symbols {
            assert_eq!(
                float_values(frame, symbol).unwrap(),
                vec![expected_price; 2]
            );
        }
        let chunk = frame
            .column("Time")
            .unwrap()

            .chunks()[0]
            .as_ref();
        assert!(
            std::ptr::eq(shared_chunk, chunk),
            "{name} copied the full Time column"
        );
    }
    let mut duplicate = source.clone();
    duplicate.vstack_mut(&source.slice(0, 1)).unwrap();
    assert!(
        build_execution_frames(&duplicate, &symbols, &stream, &session_window())
            .unwrap_err()
            .contains("duplicate symbol/time")
    );
}

#[test]
fn execution_event_and_equal_available_share_the_declared_endpoint_buffer() {
    let first = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
    let second = first + 60_000_000_000;
    for convention in [
        BarTimestampConventionV1::BarOpen,
        BarTimestampConventionV1::BarClose,
    ] {
        let lag = if convention == BarTimestampConventionV1::BarClose {
            0
        } else {
            60_000_000_000
        };
        let source = execution_frame(
            &["BBB", "AAA", "AAA", "BBB"],
            &[second, first, second, first],
            &[second + lag, first + lag, second + lag, first + lag],
        );
        let (_, timeline, _) = build_execution_frames(
            &source,
            &["AAA".into(), "BBB".into()],
            &execution_stream(convention),
            &session_window(),
        )
        .unwrap();
        let endpoint = if convention == BarTimestampConventionV1::BarOpen {
            "bar_open_timestamp"
        } else {
            "bar_close_timestamp"
        };
        let time = timeline.column("Time").unwrap().str().unwrap();
        let bound = timeline.column(endpoint).unwrap().str().unwrap();
        for row in 0..timeline.height() {
            assert_eq!(time.get(row), bound.get(row));
            assert_eq!(
                time.get(row).unwrap().as_ptr(),
                bound.get(row).unwrap().as_ptr(),
                "declared endpoint copied event strings"
            );
        }
        if lag == 0 {
            let available = timeline
                .column("available_timestamp")
                .unwrap()
                .str()
                .unwrap();
            for row in 0..timeline.height() {
                assert_eq!(
                    time.get(row).unwrap().as_ptr(),
                    available.get(row).unwrap().as_ptr(),
                    "equal available clock copied event strings"
                );
            }
        }
    }
}

#[test]
fn execution_shared_clocks_keep_late_availability_and_session_key_identity() {
    let event = parse_utc_nanos("2024-03-08T14:31:00.123456789Z").unwrap();
    for kind in [
        MarketDataIndexKind::EventTimestamp,
        MarketDataIndexKind::SessionLabel,
    ] {
        let source = execution_frame(
            &["BBB", "AAA"],
            &[event, event],
            &[event + 17_000_000_001, event + 17_000_000_001],
        );
        let mut stream = execution_stream(BarTimestampConventionV1::BarClose);
        stream.row_key_kind = kind;
        let (_, timeline, _) = build_execution_frames(
            &source,
            &["AAA".into(), "BBB".into()],
            &stream,
            &session_window(),
        )
        .unwrap();
        assert_eq!(
            string_values(&timeline, "bar_close_timestamp").unwrap(),
            vec!["2024-03-08T14:31:00.123456789Z"]
        );
        assert_eq!(
            string_values(&timeline, "available_timestamp").unwrap(),
            vec!["2024-03-08T14:31:17.123456790Z"]
        );
        let time = timeline
            .column("Time")
            .unwrap()
            .str()
            .unwrap()
            .get(0)
            .unwrap();
        let shared_name = if kind == MarketDataIndexKind::SessionLabel {
            "session_label"
        } else {
            "bar_close_timestamp"
        };
        let shared = timeline
            .column(shared_name)
            .unwrap()
            .str()
            .unwrap()
            .get(0)
            .unwrap();
        assert_eq!(time, shared);
        assert_eq!(time.as_ptr(), shared.as_ptr());
        let delayed = timeline
            .column("available_timestamp")
            .unwrap()
            .str()
            .unwrap()
            .get(0)
            .unwrap();
        assert_ne!(
            delayed, time,
            "late data availability must not be replaced by the event"
        );
    }
}

#[test]
fn execution_column_views_share_buffers_and_cross_uneven_chunks() {
    let mut strings = ArrowColumn::from_values("symbol", ["AAA", "BBB"]);
    strings
        .append(&ArrowColumn::from_values("symbol", ["CCC"]))
        .unwrap();
    let mut numbers = ArrowColumn::from_values("open", [100.0]);
    numbers
        .append(&ArrowColumn::from_values("open", [101.0, 102.0]))
        .unwrap();
    let frame = ArrowTable::new(3, vec![strings, numbers]).unwrap();
    let shared = reference_string_column(&frame, "symbol").unwrap();
    let shared = StringChunks::new(shared.str().unwrap());
    let source = frame.column("symbol").unwrap().str().unwrap();
    for i in [2, 0, 1] {
        assert_eq!(shared.at(i), source.get(i).unwrap());
        assert_eq!(shared.at(i).as_ptr(), source.get(i).unwrap().as_ptr());
    }
    let column = execution_float_column(&frame, "open").unwrap();
    let numbers = column.f64().unwrap();
    let source = frame.column("open").unwrap().f64().unwrap();
    assert_eq!(numbers.chunks().len(), source.chunks().len());
    for (original, shared) in source.downcast_iter().zip(numbers.downcast_iter()) {
        assert_eq!(original.values().as_ptr(), shared.values().as_ptr());
    }
    let indexed = NumericChunks::new(
        numbers
            .downcast_iter()
            .map(|chunk| chunk.values().as_ref()),
    );
    assert_eq!(
        [indexed.at(2), indexed.at(0), indexed.at(1)],
        [102.0, 100.0, 101.0]
    );
    for bad in [None, Some(f64::NAN), Some(f64::INFINITY)] {
        let frame = ArrowTable::new(
            3,
            vec![ArrowColumn::from_values("open", [Some(100.0), Some(101.0), bad])],
        )
        .unwrap();
        assert_eq!(
            execution_float_column(&frame, "open").unwrap_err(),
            float_values(&frame, "open").unwrap_err()
        );
    }
}

#[test]
fn contiguous_execution_prices_share_buffers_and_survive_raw_owner_release() {
    let base = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
    for names in [vec!["AAA"], vec!["BBB", "AAA"]] {
        for chunked_layout in [false, true] {
            let events = names
                .iter()
                .flat_map(|_| (0..4).map(|i| base + i * 60_000_000_000))
                .collect::<Vec<_>>();
            let available = events
                .iter()
                .map(|t| t + 60_000_000_000)
                .collect::<Vec<_>>();
            let row_symbols = names.iter().flat_map(|s| [*s; 4]).collect::<Vec<_>>();
            let mut source = execution_frame(&row_symbols, &events, &available);
            let ids = row_symbols
                .iter()
                .enumerate()
                .map(|(i, s)| format!("{s}-{i}"))
                .collect::<Vec<_>>();
            source
                .with_column(ArrowColumn::from_values("source_row_id", ids))
                .unwrap();
            for (field, delta) in [
                ("open", 0.0),
                ("high", 1.0),
                ("low", -1.0),
                ("close", 0.5),
                ("volume", 10.0),
            ] {
                let prices = (0..source.height())
                    .map(|i| 100.0 + i as f64 + delta)
                    .collect::<Vec<_>>();
                source
                    .with_column(ArrowColumn::from_values(field, prices))
                    .unwrap();
            }
            if chunked_layout {
                let mut chunked = source.slice(0, 1);
                chunked.vstack_mut(&source.slice(1, 2)).unwrap();
                chunked
                    .vstack_mut(&source.slice(3, source.height() - 3))
                    .unwrap();
                source = chunked;
            }
            let symbols = names
                .iter()
                .rev()
                .map(|s| s.to_string())
                .collect::<Vec<_>>();
            let stream = execution_stream(BarTimestampConventionV1::BarClose);
            let (_, timeline, tables) =
                build_execution_frames(&source, &symbols, &stream, &session_window()).unwrap();
            for (field, table) in &tables {
                let original = source.column(field).unwrap().f64().unwrap();
                let original_values = original.iter().flatten().collect::<Vec<_>>();
                let ranges = original
                    .downcast_iter()
                    .map(|chunk| {
                        let values = chunk.values().as_ref();
                        let start = values.as_ptr() as usize;
                        (start, start + std::mem::size_of_val(values))
                    })
                    .collect::<Vec<_>>();
                for (block, name) in names.iter().enumerate() {
                    let actual = table.column(name).unwrap().f64().unwrap();
                    assert_eq!(
                        actual.iter().flatten().collect::<Vec<_>>(),
                        original_values[block * 4..block * 4 + 4]
                    );
                    for chunk in actual.downcast_iter() {
                        let values = chunk.values().as_ref();
                        let start = values.as_ptr() as usize;
                        let end = start + std::mem::size_of_val(values);
                        assert!(
                            ranges
                                .iter()
                                .any(|&(low, high)| low <= start && end <= high),
                            "contiguous price block copied instead of shared"
                        );
                    }
                }
            }
            let facts = build_execution_coverage_facts(
                &source,
                &timeline,
                &symbols,
                &stream,
                &session_window(),
            )
            .unwrap();
            let expected_facts = facts.materialize().unwrap();
            let raw_symbol_owner =
                Arc::downgrade(&source.column("symbol").unwrap().chunks()[0]);
            drop(source);
            assert!(
                raw_symbol_owner.upgrade().is_none(),
                "unused raw symbol column survived preparation"
            );
            assert_eq!(
                facts.materialize().unwrap(),
                expected_facts,
                "coverage requires the dropped raw table"
            );
            assert_eq!(
                float_values(&tables["open"], names[0]).unwrap(),
                vec![100.0, 101.0, 102.0, 103.0]
            );
        }
    }
}

#[test]
fn execution_frame_chunking_preserves_symbol_prices_and_first_seen_order() {
    let a = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
    let b = a + 60_000_000_000;
    let mut frame = execution_frame(
        &["BBB", "AAA", "AAA", "BBB"],
        &[b, a, b, a],
        &[
            b + 60_000_000_000,
            a + 60_000_000_000,
            b + 60_000_000_000,
            a + 60_000_000_000,
        ],
    );
    frame
        .with_column(ArrowColumn::from_values("open", [200.0, 100.0, 101.0, 201.0]))
        .unwrap();
    let mut chunked = frame.slice(0, 1);
    chunked.vstack_mut(&frame.slice(1, 2)).unwrap();
    chunked.vstack_mut(&frame.slice(3, 1)).unwrap();
    let symbols = vec!["AAA".to_string(), "BBB".to_string()];
    for convention in [
        BarTimestampConventionV1::BarOpen,
        BarTimestampConventionV1::BarClose,
    ] {
        let stream = execution_stream(convention);
        let (_, original_timeline, original_tables) =
            build_execution_frames(&frame, &symbols, &stream, &session_window()).unwrap();
        let (_, timeline, tables) =
            build_execution_frames(&chunked, &symbols, &stream, &session_window()).unwrap();
        for (original, actual) in std::iter::once((&original_timeline, &timeline)).chain(
            original_tables
                .iter()
                .map(|(name, original)| (original, &tables[name])),
        ) {
            assert_eq!(original.height(), actual.height());
            assert_eq!(original.width(), actual.width());
            for (old, new) in original.columns().iter().zip(actual.columns()) {
                assert_eq!(old.name(), new.name());
                assert_eq!(old.dtype(), new.dtype());
                for row in 0..original.height() {
                    assert_eq!(old.value_text(row), new.value_text(row));
                }
            }
        }
        assert_eq!(
            float_values(&tables["open"], "AAA").unwrap(),
            vec![101.0, 100.0]
        );
        assert_eq!(
            float_values(&tables["open"], "BBB").unwrap(),
            vec![200.0, 201.0]
        );
    }
}

#[test]
fn bar_open_close_does_not_expand_to_the_later_availability_time() {
    let event = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
    let available = parse_utc_nanos("2024-03-08T14:31:01Z").unwrap();
    let source = execution_frame(&["AAA"], &[event], &[available]);

    let (_, timeline, _) = build_execution_frames(
        &source,
        &["AAA".to_string()],
        &execution_stream(BarTimestampConventionV1::BarOpen),
        &session_window(),
    )
    .unwrap();

    assert_eq!(
        string_values(&timeline, "bar_close_timestamp").unwrap(),
        vec!["2024-03-08T14:31:00Z"]
    );
    assert_eq!(
        string_values(&timeline, "available_timestamp").unwrap(),
        vec!["2024-03-08T14:31:01Z"]
    );
}

#[test]
fn symbols_must_share_identical_event_and_availability_lifecycle() {
    let event = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
    let source = execution_frame(
        &["AAA", "BBB"],
        &[event, event],
        &[
            parse_utc_nanos("2024-03-08T14:31:00Z").unwrap(),
            parse_utc_nanos("2024-03-08T14:31:01Z").unwrap(),
        ],
    );

    assert!(build_execution_frames(
        &source,
        &["AAA".to_string(), "BBB".to_string()],
        &execution_stream(BarTimestampConventionV1::BarOpen),
        &session_window(),
    )
    .unwrap_err()
    .contains("lifecycle"));
}

#[test]
fn sealed_execution_identity_must_exactly_match_the_engine_request() {
    let request = request_execution_stream();
    let sealed = sealed_execution_stream();
    let symbols = vec!["AAA".to_string()];
    assert!(runtime_execution_stream_from_v3(
        ExecutionRequestIdentity {
            stream: &request,
            provider: "fixture",
            symbols: &symbols,
            calendar: "XNYS",
            timezone: "America/New_York",
            session_scope: BarSessionScopeV1::Regular,
            price_basis: BarPriceBasisV1::Raw,
        },
        &sealed,
    )
    .is_ok());

    let mut mismatches = Vec::new();
    let mut changed = sealed.clone();
    changed.session_scope = BarSessionScopeV1::TwentyFourSeven;
    mismatches.push(changed);
    let mut changed = sealed.clone();
    changed.price_basis = BarPriceBasisV1::SplitAdjusted;
    mismatches.push(changed);
    let mut changed = sealed.clone();
    changed.timestamp_semantics.timestamp_convention = BarTimestampConventionV1::BarClose;
    mismatches.push(changed);
    let mut changed = sealed.clone();
    changed.bar_spec.step = 5;
    mismatches.push(changed);
    let mut changed = sealed;
    changed.timezone = "UTC".to_string();
    mismatches.push(changed);

    for mismatch in mismatches {
        assert!(runtime_execution_stream_from_v3(
            ExecutionRequestIdentity {
                stream: &request,
                provider: "fixture",
                symbols: &symbols,
                calendar: "XNYS",
                timezone: "America/New_York",
                session_scope: BarSessionScopeV1::Regular,
                price_basis: BarPriceBasisV1::Raw,
            },
            &mismatch,
        )
        .unwrap_err()
        .contains("identity"));
    }
}

#[test]
fn reference_projection_recomputes_session_selection_and_never_carries_ineligible_values() {
    let frame = build_reference_frame(
        &reference_rows(),
        &eligibility_rows(),
        &reference_stream(),
        &reference_execution_timeline(),
        &reference_destination_sessions(),
    )
    .unwrap();

    if let Ok(root) = std::env::var("LO2CIN4BT_REFERENCE_NS_BASELINE") {
        let value = serde_json::Value::Array(
            frame
                .columns()
                .iter()
                .map(|column| {
                    serde_json::json!({"name": column.name(),
                "dtype": format!("{:?}", column.dtype()),
                "values": (0..frame.height()).map(|row|
                    column.value_text(row)).collect::<Vec<_>>()})
                })
                .collect(),
        );
        let path = std::path::Path::new(&root).join("original-projected-frame.json");
        if path.exists() {
            let original: serde_json::Value =
                serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(
                value, original,
                "reference output changed from original kernel"
            );
        } else {
            std::fs::write(path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
        }
    }

    let values = frame
        .column("reference_market_direction")
        .unwrap()
        .f64()
        .unwrap()
        .iter()
        .collect::<Vec<_>>();
    assert_eq!(values, vec![Some(-1.0), Some(-1.0), None]);
    assert_eq!(
        bool_values(&frame, "reference_market_direction__eligible").unwrap(),
        vec![true, true, false]
    );
    assert_eq!(
        optional_string_values(&frame, "source_row_id").unwrap(),
        vec![
            Some("kospi-1".to_string()),
            Some("kospi-1".to_string()),
            None
        ]
    );
}

#[test]
fn reference_selection_matches_kernel_available_event_and_row_id_tie_break() {
    let feature = "reference_market_direction";
    let key_b = (feature, "row-b");
    let key_a = (feature, "row-a");
    let key_event = (feature, "row-event");
    let key_available = (feature, "row-available");
    let fixture = compact_reference_fixture(&[
        ("row-b", "2024-03-08", 10, 20),
        ("row-a", "2024-03-08", 10, 20),
        ("row-event", "2024-03-08", 11, 20),
        ("row-available", "2024-03-08", 1, 21),
    ]);
    let raw_rows = compact_reference_index(feature, &fixture);

    let row_id_tie = vec![key_b, key_a];
    let (selected, _, _) =
        select_reference_evidence(&row_id_tie, &raw_rows, Some(100)).unwrap();
    assert_eq!(selected, key_a);
    let event_tie = vec![key_b, key_a, key_event];
    let (selected, _, _) = select_reference_evidence(&event_tie, &raw_rows, Some(100)).unwrap();
    assert_eq!(selected, key_event);
    let availability_tie = vec![key_b, key_event, key_available];
    let (selected, _, _) =
        select_reference_evidence(&availability_tie, &raw_rows, Some(100)).unwrap();
    assert_eq!(selected, key_available);
}

#[test]
fn projection_operation_gate_walks_five_year_two_feature_reference_builders() {
    let trading_sessions = 5 * 252;
    let minutes_per_session = 390;
    let execution_rows = trading_sessions * minutes_per_session;
    let base_open = parse_utc_nanos("2020-01-01T14:30:00Z").unwrap();
    let day_ns = 86_400_000_000_000i64;
    let minute_ns = 60_000_000_000i64;
    let mut session_labels = Vec::with_capacity(trading_sessions);
    let mut session_opens = Vec::with_capacity(trading_sessions);
    let mut timeline_times = Vec::with_capacity(execution_rows);
    let mut timeline_sessions = Vec::with_capacity(execution_rows);
    let mut sessions = Vec::with_capacity(trading_sessions);
    for session in 0..trading_sessions {
        let open_ns = base_open + session as i64 * day_ns;
        let label = format_timestamp(open_ns).unwrap()[..10].to_string();
        session_labels.push(label.clone());
        session_opens.push(open_ns);
        sessions.push(MarketDataSessionWindowV2 {
            session_label: label.clone(),
            open_timestamp: format_timestamp(open_ns).unwrap(),
            close_timestamp: format_timestamp(open_ns + minutes_per_session as i64 * minute_ns)
                .unwrap(),
        });
        for minute in 0..minutes_per_session {
            timeline_times.push(format_timestamp(open_ns + minute as i64 * minute_ns).unwrap());
            timeline_sessions.push(label.clone());
        }
    }
    let timeline = ArrowTable::new(
        execution_rows,
        vec![
            ArrowColumn::from_values("Time", timeline_times),
            ArrowColumn::from_values("session_label", timeline_sessions),
        ],
    )
    .unwrap();

    let raw_rows_for = |feature_id: &str, symbol: &str, base_value: f64| {
        let raw_count = trading_sessions * 2;
        let mut features = Vec::with_capacity(raw_count);
        let mut symbols = Vec::with_capacity(raw_count);
        let mut values = Vec::with_capacity(raw_count);
        let mut events = Vec::with_capacity(raw_count);
        let mut available = Vec::with_capacity(raw_count);
        let mut labels = Vec::with_capacity(raw_count);
        let mut row_ids = Vec::with_capacity(raw_count);
        for (session, (label, open_ns)) in
            session_labels.iter().zip(session_opens.iter()).enumerate()
        {
            features.extend([feature_id.to_string(), feature_id.to_string()]);
            symbols.extend([symbol.to_string(), symbol.to_string()]);
            values.extend([base_value + session as f64, 1_000_000.0]);
            events.extend([*open_ns - 3_000_000_000, *open_ns - 1_000_000_000]);
            available.extend([*open_ns - 2_000_000_000, *open_ns]);
            labels.extend([label.clone(), label.clone()]);
            row_ids.extend([
                format!("{feature_id}-{session:04}-eligible"),
                format!("{feature_id}-{session:04}-late"),
            ]);
        }
        ArrowTable::new(
            raw_count,
            vec![
                ArrowColumn::from_values("feature_id", features),
                ArrowColumn::from_values("symbol", symbols),
                ArrowColumn::from_values("value", values),
                timestamp_column("event_timestamp", &events),
                timestamp_column("available_timestamp", &available),
                ArrowColumn::from_values("source_session_label", labels),
                ArrowColumn::from_values("source_row_id", row_ids),
            ],
        )
        .unwrap()
    };

    let feature_ids = ["reference_alpha", "reference_beta"];
    let mut mapping_features = Vec::with_capacity(trading_sessions * feature_ids.len());
    let mut mapping_row_ids = Vec::with_capacity(trading_sessions * feature_ids.len());
    let mut mapping_source_sessions = Vec::with_capacity(trading_sessions * feature_ids.len());
    let mut mapping_destinations = Vec::with_capacity(trading_sessions * feature_ids.len());
    let mut mapping_cutoffs = Vec::with_capacity(trading_sessions * feature_ids.len());
    let mut mapping_opens = Vec::with_capacity(trading_sessions * feature_ids.len());
    let mut mapping_events = Vec::with_capacity(trading_sessions * feature_ids.len());
    let mut mapping_available = Vec::with_capacity(trading_sessions * feature_ids.len());
    for feature_id in feature_ids {
        for (session, (label, open_ns)) in
            session_labels.iter().zip(session_opens.iter()).enumerate()
        {
            mapping_features.push(feature_id.to_string());
            mapping_row_ids.push(format!("{feature_id}-{session:04}-eligible"));
            mapping_source_sessions.push(label.clone());
            mapping_destinations.push(Some(label.clone()));
            mapping_cutoffs.push(Some(*open_ns - 1_000_000_000));
            mapping_opens.push(Some(*open_ns));
            mapping_events.push(*open_ns - 3_000_000_000);
            mapping_available.push(*open_ns - 2_000_000_000);
        }
    }
    let mapping_count = mapping_features.len();
    let mapping = ArrowTable::new(
        mapping_count,
        vec![
            ArrowColumn::from_values("feature_id", mapping_features),
            ArrowColumn::from_values("source_row_id", mapping_row_ids),
            ArrowColumn::from_values("source_session_label", mapping_source_sessions),
            ArrowColumn::from_values("destination_session_label", mapping_destinations),
            optional_timestamp_column("order_cutoff_timestamp", &mapping_cutoffs),
            optional_timestamp_column("destination_open_timestamp", &mapping_opens),
            timestamp_column("selected_event_timestamp", &mapping_events),
            timestamp_column("selected_available_timestamp", &mapping_available),
            ArrowColumn::from_values("eligible", vec![true; mapping_count]),
            ArrowColumn::from_values(
                "reason",
                vec!["eligible_available_by_cutoff"; mapping_count],
            ),
        ],
    )
    .unwrap();

    let mut operations = ProjectionOperationCounts::default();
    let context = build_reference_projection_context_with_observer(
        &mapping,
        &timeline,
        &sessions,
        &mut operations,
    )
    .unwrap();
    let mut alpha_reference = reference_stream();
    alpha_reference.feature_id = "reference_alpha".to_string();
    alpha_reference.table = "reference_alpha".to_string();
    let alpha = build_reference_frame_from_context_with_observer(
        &raw_rows_for("reference_alpha", "ALPHA", 1.0),
        &alpha_reference,
        &context,
        &mut operations,
    )
    .unwrap();
    assert_eq!(alpha.height(), execution_rows);
    assert_eq!(
        alpha
            .column("reference_alpha")
            .unwrap()
            .f64()
            .unwrap()
            .get(0),
        Some(1.0)
    );
    drop(alpha);

    let mut beta_reference = reference_stream();
    beta_reference.feature_id = "reference_beta".to_string();
    beta_reference.table = "reference_beta".to_string();
    let beta = build_reference_frame_from_context_with_observer(
        &raw_rows_for("reference_beta", "BETA", -1.0),
        &beta_reference,
        &context,
        &mut operations,
    )
    .unwrap();

    assert_eq!(beta.height(), execution_rows);
    assert_eq!(
        beta.column("reference_beta").unwrap().f64().unwrap().get(0),
        Some(-1.0)
    );
    assert_eq!(operations.destination_index_builds, 1);
    assert_eq!(operations.destination_rows_indexed, execution_rows);
    assert_eq!(operations.mapping_rows_read, trading_sessions * 2);
    assert_eq!(operations.mapping_rows_consumed, trading_sessions * 2);
    assert_eq!(operations.raw_rows_read, trading_sessions * 2 * 2);
    assert!(operations.raw_candidates_considered > 0);
    assert!(
        operations.raw_candidates_considered <= trading_sessions * 2 * 2,
        "reference selection must stay within the original linear scan bound"
    );
    assert_eq!(operations.destination_bucket_lookups, trading_sessions * 2);
    assert_eq!(operations.destination_rows_touched, execution_rows * 2);
}

#[test]
fn reference_projection_fails_closed_for_missing_duplicate_or_tampered_mapping() {
    let reference = reference_rows();
    let timeline = reference_execution_timeline();
    let sessions = reference_destination_sessions();
    let mapping = eligibility_rows();

    let missing = mapping.slice(0, 1);
    assert!(build_reference_frame(
        &reference,
        &missing,
        &reference_stream(),
        &timeline,
        &sessions,
    )
    .unwrap_err()
    .contains("missing reference sessions"));

    let duplicate = mapping.vstack(&mapping.slice(0, 1)).unwrap();
    assert!(build_reference_frame(
        &reference,
        &duplicate,
        &reference_stream(),
        &timeline,
        &sessions,
    )
    .unwrap_err()
    .contains("ambiguous"));

    let mut wrong_selection = mapping.clone();
    wrong_selection
        .with_column(ArrowColumn::from_values("source_row_id", vec!["kospi-2", "kospi-3"]))
        .unwrap();
    wrong_selection
        .with_column(timestamp_column(
            "selected_event_timestamp",
            &[
                parse_utc_nanos("2024-03-08T14:29:59Z").unwrap(),
                parse_utc_nanos("2024-03-11T13:29:59Z").unwrap(),
            ],
        ))
        .unwrap();
    wrong_selection
        .with_column(timestamp_column(
            "selected_available_timestamp",
            &[
                parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
            ],
        ))
        .unwrap();
    assert!(build_reference_frame(
        &reference,
        &wrong_selection,
        &reference_stream(),
        &timeline,
        &sessions,
    )
    .unwrap_err()
    .contains("deterministic raw row"));

    let mut tampered_reference = reference;
    tampered_reference
        .with_column(timestamp_column(
            "available_timestamp",
            &[
                parse_utc_nanos("2024-03-08T06:30:02Z").unwrap(),
                parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
            ],
        ))
        .unwrap();
    assert!(build_reference_frame(
        &tampered_reference,
        &mapping,
        &reference_stream(),
        &timeline,
        &sessions,
    )
    .unwrap_err()
    .contains("does not match raw reference"));
}

mod xm0d_tests {
    use super::*;

    fn zscore_spec(feature_id: &str) -> ComputedFieldSpec {
        ComputedFieldSpec {
            name: "reference_zscore".to_string(),
            op: "indicator.zscore".to_string(),
            source: Some(feature_id.to_string()),
            period: Some(250),
            evaluation_domain: Some(
                crate::computed_fields::ComputedFieldEvaluationDomain::ReferenceStream {
                    feature_id: feature_id.to_string(),
                },
            ),
            ..ComputedFieldSpec::default()
        }
    }

    fn projection_inputs(
        source_count: usize,
        execution_rows_per_session: usize,
    ) -> (
        ReferenceStream,
        ArrowTable,
        ArrowTable,
        ArrowTable,
        Vec<MarketDataSessionWindowV2>,
    ) {
        // Artificially consistent session table for projection-unit evidence only;
        // it does not prove official calendar/kernel sealing or trading E2E.
        let reference = reference_stream();
        let base_open = parse_utc_nanos("2024-01-01T14:30:00Z").unwrap();
        let day_ns = 86_400_000_000_000i64;
        let minute_ns = 60_000_000_000i64;
        let mut source_values = Vec::with_capacity(source_count);
        let mut source_events = Vec::with_capacity(source_count);
        let mut source_available = Vec::with_capacity(source_count);
        let mut source_labels = Vec::with_capacity(source_count);
        let mut source_row_ids = Vec::with_capacity(source_count);
        let mut mapping_features = Vec::with_capacity(source_count);
        let mut mapping_row_ids = Vec::with_capacity(source_count);
        let mut mapping_source_labels = Vec::with_capacity(source_count);
        let mut mapping_dest_labels = Vec::with_capacity(source_count);
        let mut mapping_cutoffs = Vec::with_capacity(source_count);
        let mut mapping_opens = Vec::with_capacity(source_count);
        let mut mapping_events = Vec::with_capacity(source_count);
        let mut mapping_available = Vec::with_capacity(source_count);
        let mut session_windows = Vec::with_capacity(source_count);
        let mut execution_times = Vec::with_capacity(source_count * execution_rows_per_session);
        let mut execution_labels =
            Vec::with_capacity(source_count * execution_rows_per_session);

        for index in 0..source_count {
            let open_ns = base_open + index as i64 * day_ns;
            let label = format_timestamp(open_ns).unwrap()[..10].to_string();
            let row_id = format!("xm0d-row-{index:03}");
            let event_ns = open_ns - 3_000_000_000;
            let available_ns = open_ns - 2_000_000_000;
            source_values.push(if index == 250 {
                1000.0
            } else {
                (index + 1) as f64
            });
            source_events.push(event_ns);
            source_available.push(available_ns);
            source_labels.push(label.clone());
            source_row_ids.push(row_id.clone());
            mapping_features.push(reference.feature_id.clone());
            mapping_row_ids.push(row_id);
            mapping_source_labels.push(label.clone());
            mapping_dest_labels.push(Some(label.clone()));
            mapping_cutoffs.push(Some(open_ns - 1_000_000_000));
            mapping_opens.push(Some(open_ns));
            mapping_events.push(event_ns);
            mapping_available.push(available_ns);
            session_windows.push(MarketDataSessionWindowV2 {
                session_label: label.clone(),
                open_timestamp: format_timestamp(open_ns).unwrap(),
                close_timestamp: format_timestamp(open_ns + 6 * 60 * 60 * 1_000_000_000)
                    .unwrap(),
            });
            for row in 0..execution_rows_per_session {
                execution_times
                    .push(format_timestamp(open_ns + row as i64 * minute_ns).unwrap());
                execution_labels.push(label.clone());
            }
        }

        let source = ArrowTable::new(
            source_count,
            vec![
                ArrowColumn::from_values(
                    "feature_id",
                    vec![reference.feature_id.clone(); source_count],
                ),
                ArrowColumn::from_values("symbol", vec!["FIXTURE"; source_count]),
                ArrowColumn::from_values("value", source_values),
                timestamp_column("event_timestamp", &source_events),
                timestamp_column("available_timestamp", &source_available),
                ArrowColumn::from_values("source_session_label", source_labels),
                ArrowColumn::from_values("source_row_id", source_row_ids),
            ],
        )
        .unwrap();
        let mapping = ArrowTable::new(
            source_count,
            vec![
                ArrowColumn::from_values("feature_id", mapping_features),
                ArrowColumn::from_values("source_row_id", mapping_row_ids),
                ArrowColumn::from_values("source_session_label", mapping_source_labels),
                ArrowColumn::from_values("destination_session_label", mapping_dest_labels),
                optional_timestamp_column("order_cutoff_timestamp", &mapping_cutoffs),
                optional_timestamp_column("destination_open_timestamp", &mapping_opens),
                timestamp_column("selected_event_timestamp", &mapping_events),
                timestamp_column("selected_available_timestamp", &mapping_available),
                ArrowColumn::from_values("eligible", vec![true; source_count]),
                ArrowColumn::from_values(
                    "reason",
                    vec!["eligible_available_by_cutoff"; source_count],
                ),
            ],
        )
        .unwrap();
        let timeline = ArrowTable::new(
            execution_times.len(),
            vec![
                ArrowColumn::from_values("Time", execution_times),
                ArrowColumn::from_values("session_label", execution_labels),
            ],
        )
        .unwrap();
        (reference, source, mapping, timeline, session_windows)
    }

    fn projected_values(frame: &ArrowTable) -> Vec<Option<f64>> {
        frame
            .column("reference_zscore")
            .unwrap()
            .f64()
            .unwrap()
            .iter()
            .collect()
    }

    fn assert_same_value(actual: Option<f64>, expected: Option<f64>) {
        match (actual, expected) {
            (None, None) => {}
            (Some(left), Some(right)) if left.is_nan() && right.is_nan() => {}
            (Some(left), Some(right)) => assert!((left - right).abs() < 1e-12),
            other => panic!("projection prefix differs: {other:?}"),
        }
    }

    #[test]
    fn projection_output_allocation_starts_only_after_raw_index_is_released() {
        #[derive(Default)]
        struct LifetimeObserver {
            raw: Option<std::sync::Weak<()>>,
            allocations: usize,
        }
        impl ProjectionOperationObserver for LifetimeObserver {
            fn raw_index_created(&mut self, raw: std::sync::Weak<()>) {
                self.raw = Some(raw);
            }
            fn projection_output_allocating(&mut self) {
                assert!(
                    self.raw.as_ref().unwrap().upgrade().is_none(),
                    "large projection outputs must not overlap the raw reference index"
                );
                self.allocations += 1;
            }
        }
        for policy in [
            ExternalFeatureAlignmentPolicyV1::LegacyStrict,
            ExternalFeatureAlignmentPolicyV1::AsofAvailableV1,
        ] {
            let (mut reference, source, mapping, timeline, sessions) = projection_inputs(3, 2);
            reference.feature_identity.alignment.policy_version = policy;
            let context =
                build_reference_projection_context(&mapping, &timeline, &sessions).unwrap();
            let mut observer = LifetimeObserver::default();
            let frames = build_reference_frames_from_context_with_observer(
                &source,
                &reference,
                &context,
                &[],
                None,
                &mut observer,
            )
            .unwrap();
            assert_eq!(observer.allocations, 1);
            assert!(frames.contains_key(&reference.feature_id));
        }
    }

    #[test]
    fn xm0d_source_rolling_is_computed_before_repeated_projection() {
        let (reference, source, mapping, timeline, sessions) = projection_inputs(251, 2);
        let mut context_observer = ProjectionOperationCounts::default();
        let context = build_reference_projection_context_with_observer(
            &mapping,
            &timeline,
            &sessions,
            &mut context_observer,
        )
        .unwrap();
        let specs = vec![zscore_spec(&reference.feature_id)];
        let mut projection_observer = ProjectionOperationCounts::default();
        let frames = build_reference_frames_from_context_with_observer(
            &source,
            &reference,
            &context,
            &specs,
            None,
            &mut projection_observer,
        )
        .unwrap();
        let base = frames.get(&reference.feature_id).unwrap();
        let derived = frames.get("reference_zscore").unwrap();
        for (base_name, derived_name) in [
            ("source_row_id".to_string(), "source_row_id".to_string()),
            ("event_timestamp".to_string(), "event_timestamp".to_string()),
            (
                "available_timestamp".to_string(),
                "available_timestamp".to_string(),
            ),
            (
                format!("{}__eligible", reference.feature_id),
                "reference_zscore__eligible".to_string(),
            ),
        ] {
            if base_name.ends_with("__eligible") {
                // Renaming creates an array wrapper; the bitmap must still be shared.
                let left = base
                    .column(&base_name)
                    .unwrap()
                    .bool()
                    .unwrap()
                    .downcast_iter()
                    .next()
                    .unwrap();
                let right = derived
                    .column(&derived_name)
                    .unwrap()
                    .bool()
                    .unwrap()
                    .downcast_iter()
                    .next()
                    .unwrap();
                assert_eq!(
                    left.values().values().as_ptr(),
                    right.values().values().as_ptr()
                );
            } else {
                let original = base
                    .column(&base_name)
                    .unwrap()

                    .chunks()[0]
                    .as_ref();
                let reused = derived
                    .column(&derived_name)
                    .unwrap()

                    .chunks()[0]
                    .as_ref();
                assert!(
                    std::ptr::eq(original, reused),
                    "derived reference fields must share identical evidence column {base_name}"
                );
            }
        }
        let values = projected_values(frames.get("reference_zscore").unwrap());

        assert_eq!(values.len(), 502);
        assert!(values[..498]
            .iter()
            .all(|value| matches!(value, Some(item) if item.is_nan())));
        assert!((values[498].unwrap() - 1.721682675483424).abs() < 1e-12);
        assert!((values[499].unwrap() - 1.721682675483424).abs() < 1e-12);
        assert!((values[500].unwrap() - 9.600139138647917).abs() < 1e-12);
        assert!((values[501].unwrap() - 9.600139138647917).abs() < 1e-12);

        let (short_reference, short_source, short_mapping, short_timeline, short_sessions) =
            projection_inputs(250, 2);
        let mut short_context_observer = ProjectionOperationCounts::default();
        let short_context = build_reference_projection_context_with_observer(
            &short_mapping,
            &short_timeline,
            &short_sessions,
            &mut short_context_observer,
        )
        .unwrap();
        let mut short_projection_observer = ProjectionOperationCounts::default();
        let short_frames = build_reference_frames_from_context_with_observer(
            &short_source,
            &short_reference,
            &short_context,
            &[zscore_spec(&short_reference.feature_id)],
            None,
            &mut short_projection_observer,
        )
        .unwrap();
        let short_values = projected_values(short_frames.get("reference_zscore").unwrap());
        assert_eq!(short_values.len(), 500);
        for (actual, expected) in values[..500].iter().zip(short_values.iter()) {
            assert_same_value(*actual, *expected);
        }

        let mut mutated_source = source.clone();
        let mut mutated_values = mutated_source
            .column("value")
            .unwrap()
            .f64()
            .unwrap()
            .iter()
            .map(|value| value.unwrap())
            .collect::<Vec<_>>();
        mutated_values[250] = -1000.0;
        mutated_source
            .with_column(ArrowColumn::from_values("value", mutated_values))
            .unwrap();
        let mut mutated_projection_observer = ProjectionOperationCounts::default();
        let mutated_frames = build_reference_frames_from_context_with_observer(
            &mutated_source,
            &reference,
            &context,
            &specs,
            None,
            &mut mutated_projection_observer,
        )
        .unwrap();
        let mutated_projected =
            projected_values(mutated_frames.get("reference_zscore").unwrap());
        assert_eq!(mutated_projected.len(), 502);
        for (actual, expected) in values[..500].iter().zip(mutated_projected.iter()) {
            assert_same_value(*actual, *expected);
        }
        assert!((values[500].unwrap() - mutated_projected[500].unwrap()).abs() > 1e-6);
        assert!((values[501].unwrap() - mutated_projected[501].unwrap()).abs() > 1e-6);
    }

    #[test]
    fn xm0d_projection_replay_respects_cutoff_and_rejects_late_source_identity() {
        let reference = reference_stream();
        let timeline = reference_execution_timeline();
        let sessions = reference_destination_sessions();
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();

        let mut at_cutoff_source = reference_rows();
        at_cutoff_source
            .with_column(timestamp_column(
                "available_timestamp",
                &[
                    first_open - 1_000_000_000,
                    parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                    parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                ],
            ))
            .unwrap();
        let mut at_cutoff_mapping = eligibility_rows();
        at_cutoff_mapping
            .with_column(timestamp_column(
                "selected_available_timestamp",
                &[
                    first_open - 1_000_000_000,
                    parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                ],
            ))
            .unwrap();
        let at_cutoff = build_reference_frame(
            &at_cutoff_source,
            &at_cutoff_mapping,
            &reference,
            &timeline,
            &sessions,
        )
        .unwrap();
        assert_eq!(
            bool_values(&at_cutoff, "reference_market_direction__eligible").unwrap(),
            vec![true, true, false]
        );

        let mut after_cutoff_source = reference_rows();
        after_cutoff_source
            .with_column(timestamp_column(
                "available_timestamp",
                &[
                    first_open,
                    first_open + 1_000_000_000,
                    parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                ],
            ))
            .unwrap();
        let mut after_cutoff_mapping = eligibility_rows();
        after_cutoff_mapping
            .with_column(ArrowColumn::from_values("source_row_id", vec!["kospi-2", "kospi-3"]))
            .unwrap();
        after_cutoff_mapping
            .with_column(timestamp_column(
                "selected_event_timestamp",
                &[
                    parse_utc_nanos("2024-03-08T14:29:59Z").unwrap(),
                    parse_utc_nanos("2024-03-11T13:29:59Z").unwrap(),
                ],
            ))
            .unwrap();
        after_cutoff_mapping
            .with_column(ArrowColumn::from_values("eligible", vec![false, false]))
            .unwrap();
        after_cutoff_mapping
            .with_column(
                ArrowColumn::from_values(
                    "reason",
                    vec!["available_after_cutoff", "available_after_cutoff"],
                ),
            )
            .unwrap();
        after_cutoff_mapping
            .with_column(timestamp_column(
                "selected_available_timestamp",
                &[
                    first_open + 1_000_000_000,
                    parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                ],
            ))
            .unwrap();
        let after_cutoff = build_reference_frame(
            &after_cutoff_source,
            &after_cutoff_mapping,
            &reference,
            &timeline,
            &sessions,
        )
        .unwrap();
        assert_eq!(
            bool_values(&after_cutoff, "reference_market_direction__eligible").unwrap(),
            vec![false, false, false]
        );
        assert_eq!(
            optional_string_values(&after_cutoff, "source_row_id").unwrap(),
            vec![None, None, None]
        );
    }

    #[test]
    fn preflight_binding_accepts_only_verified_source_bytes() {
        let ingress = xm2a_raw_ingress();
        let output = tempfile::tempdir().expect("XM-2A seal output");
        let manifest = xm2a_asof_manifest();
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2A real raw seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json")).expect("XM-2A sealed manifest"),
        )
        .expect("XM-2A sealed manifest JSON");
        let mut request = xm2a_asof_request(&sealed);
        xm2d_add_fixture_selection_specs(&mut request);
        request.data_requirements.evaluation_policy = Some(serde_json::from_value(json!({
            "contract_version": "evaluation-policy.v1", "start_mode": "cold_start"
        })).unwrap());
        request.workflow.window = Some(serde_json::from_value(json!({
            "history_start": "2024-03-08", "start": "2024-03-08", "end": "2024-07-08"
        })).unwrap());
        request.request_hash = request.computed_hash().unwrap();
        let prepared=crate::preflight::command(false,serde_json::json!({"request":request,"options":{"admission_intent":"compatibility_verification"},"rules_version":crate::preflight::RULES_VERSION}),&||false).unwrap();
        let input=serde_json::json!({"request":request,"options":{"admission_intent":"compatibility_verification"},"rules_version":crate::preflight::RULES_VERSION,
            "plan_hash":prepared["plan_hash"],"sealed_manifest":sealed,"bundle_root":bundle_root});
        let bound=crate::preflight::command(true,input.clone(),&||false).unwrap();
        assert_eq!(bound["sealed_content_hash"],sealed.seal.content_hash);
        let evidence=bundle_root.join(&sealed.tables.execution_rows.path);
        std::fs::write(evidence,b"truncated fixture").unwrap();
        let failure=crate::preflight::command(true,input,&||false).unwrap_err();
        assert_eq!(failure.code,"invalid_bundle");
    }

    #[test]
    fn xm2a_runtime_projection_consumes_the_real_sealed_asof_bundle() {
        let ingress = xm2a_raw_ingress();
        let output = tempfile::tempdir().expect("XM-2A seal output");
        let manifest = xm2a_asof_manifest();
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2A real raw seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json")).expect("XM-2A sealed manifest"),
        )
        .expect("XM-2A sealed manifest JSON");
        let request = xm2a_asof_request(&sealed);
        let runtime =
            RuntimeMarketDataBundle::from_v3(&request, &sealed, &bundle_root.to_string_lossy())
                .expect("runtime must consume the sealed bundle through replay");
        let projected = runtime
            .tables
            .get("reference_market_direction")
            .and_then(|table| table.frame.as_ref())
            .expect("projected reference frame");
        assert_eq!(
            optional_string_values(projected, "source_row_id").unwrap(),
            vec![
                Some("ks11-20240308".to_string()),
                Some("ks11-20240311".to_string()),
                Some("ks11-20240703".to_string()),
                Some("ks11-20240705".to_string()),
            ]
        );
        assert_eq!(
            bool_values(projected, "reference_market_direction__eligible").unwrap(),
            vec![true, true, true, true]
        );
        assert_eq!(
            float_values(projected, "reference_market_direction").unwrap(),
            vec![-1.0, 1.0, 1.0, 1.0]
        );
    }

    #[test]
    fn runtime_source_progress_reports_real_rows_preserves_values_and_cancels() {
        let ingress = xm2a_raw_ingress();
        let output = tempfile::tempdir().unwrap();
        let sealed_report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: serde_json::from_str(XM2A_MANIFEST_FIXTURE).unwrap(),
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .unwrap();
        let root = sealed_report.bundle_root;
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(PathBuf::from(&root).join("manifest.json")).unwrap(),
        )
        .unwrap();
        let request = xm2a_asof_request(&sealed);
        let baseline = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &root,
            &mut RuntimeMarketDataOperationCounts::default(),
        )
        .unwrap();
        let expected = crate::market_data_kernel::replay_market_data_bundle_v3(
            MarketDataBundleV3ReplayInput {
                manifest: sealed.clone(),
                bundle_root: root.clone(),
                batch_rows: 8192,
            },
        )
        .unwrap();
        let events = std::cell::RefCell::new(Vec::new());
        let never_cancel = || false;
        let phases = std::cell::RefCell::new(Vec::new());
        let phase_progress = |phase: &str, state: &str| {
            phases
                .borrow_mut()
                .push((phase.to_owned(), state.to_owned()))
        };
        let progress =
            |table: &str, rows: usize| events.borrow_mut().push((table.to_owned(), rows));
        let actual = RuntimeMarketDataBundle::from_v3_base_with_control(
            &request,
            &sealed,
            &root,
            &mut RuntimeMarketDataOperationCounts::default(),
            RuntimeReplayControl {
                canceled: &never_cancel,
                progress: &progress,
                phase_progress: &phase_progress,
            },
        )
        .unwrap();
        assert!(phases
            .borrow()
            .iter()
            .any(|(phase, state)| phase == "raw_stream_bindings" && state == "completed"));
        assert!(phases
            .borrow()
            .iter()
            .any(|(phase, state)| phase == "execution_frames" && state == "completed"));
        let cancel_phase = std::cell::Cell::new(false);
        let cancel_after_validation = |phase: &str, state: &str| {
            if phase == "raw_stream_bindings" && state == "completed" {
                cancel_phase.set(true);
            }
        };
        let canceled_view = RuntimeMarketDataBundle::from_v3_base_with_control(
            &request,
            &sealed,
            &root,
            &mut RuntimeMarketDataOperationCounts::default(),
            RuntimeReplayControl {
                canceled: &|| cancel_phase.get(),
                progress: &|_, _| {},
                phase_progress: &cancel_after_validation,
            },
        );
        assert!(canceled_view
            .err()
            .unwrap()
            .contains("runtime_source_preparation_canceled"));
        assert_eq!(actual.content_hash, baseline.content_hash);
        assert_eq!(actual.row_count, baseline.row_count);
        let symbol = &sealed.execution_stream.symbols[0];
        assert_eq!(
            float_values(actual.tables["close"].frame.as_ref().unwrap(), symbol).unwrap(),
            float_values(baseline.tables["close"].frame.as_ref().unwrap(), symbol).unwrap()
        );
        assert_eq!(events.borrow().last().unwrap().1, expected.row_count);
        assert!(events.borrow().windows(2).all(|pair| pair[0].1 < pair[1].1));
        assert!(events
            .borrow()
            .iter()
            .all(|(table, rows)| !table.is_empty() && *rows > 0));
        let seed = EvaluationSeedContext {
            mode: EvaluationStartModeV1::ColdStart,
            history_start: "2024-03-08".into(),
            scoring_start: "2024-03-08".into(),
            scoring_end: "2024-07-05".into(),
            computation_start: "2024-03-08".into(),
        };
        let context: EffectiveScoringContextV1 = serde_json::from_value(serde_json::json!({
            "schema_version":"effective_scoring_context.v1", "request_hash":request.request_hash,
            "bundle_id":sealed.bundle_id, "bundle_content_hash":sealed.seal.content_hash,
            "coverage_facts_hash":"coverage", "roles_identity_hash":"roles", "planner_identity_hash":"plan",
            "requested_start":"2024-03-08", "requested_end":"2024-07-05",
            "effective_score_start":"2024-03-08", "effective_score_end":"2024-07-05",
            "history_start":"2024-03-08", "mode":"cold_start", "computation_start":"2024-03-08",
            "removed_leading":[], "removed_trailing":[], "batch_plan_hash":null,
            "common_effective_score_start":null, "common_effective_score_end":null,
            "candidate_proposed_score_start":null, "candidate_proposed_score_end":null
        })).unwrap();
        let mut shifted = context.clone();
        shifted.effective_score_start = "2024-03-11".into();
        let mut keys = std::collections::BTreeSet::new();
        for candidate_context in [None, Some(context), Some(shifted)] {
            let mut legacy_copy = baseline.clone();
            legacy_copy.effective_scoring_context = candidate_context.clone();
            let key = baseline
                .source_domain_plan_key_for_context(
                    &request,
                    Some(&seed),
                    candidate_context.as_ref(),
                )
                .unwrap();
            assert_eq!(
                key,
                legacy_copy
                    .source_domain_plan_key(&request, Some(&seed))
                    .unwrap()
            );
            keys.insert(key);
            assert_eq!(
                baseline
                    .source_domain_plan_key_for_context(
                        &request,
                        None,
                        candidate_context.as_ref()
                    )
                    .unwrap(),
                legacy_copy.source_domain_plan_key(&request, None).unwrap()
            );
        }
        assert_eq!(
            keys.len(),
            3,
            "candidate scoring contexts must keep separate cache identities"
        );
        assert!(baseline.effective_scoring_context.is_none());
        let stop = std::cell::Cell::new(false);
        let canceled = || stop.get();
        let cancel_after_batch = |_: &str, _: usize| stop.set(true);
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let failure = RuntimeMarketDataBundle::from_v3_base_with_control(
            &request,
            &sealed,
            &root,
            &mut counts,
            RuntimeReplayControl {
                canceled: &canceled,
                progress: &cancel_after_batch,
                phase_progress: &|_, _| {},
            },
        );
        assert!(failure
            .err()
            .unwrap()
            .contains("runtime_source_preparation_canceled"));
        assert_eq!(counts.bundle_replay_count, 0);
    }

    #[test]
    fn source_projection_shares_execution_time_buffer() {
        let ingress = xm2a_raw_ingress();
        let output = tempfile::tempdir().unwrap();
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: serde_json::from_str(XM2A_MANIFEST_FIXTURE).unwrap(),
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .unwrap();
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(PathBuf::from(&report.bundle_root).join("manifest.json")).unwrap(),
        )
        .unwrap();
        let request = xm2a_asof_request(&sealed);
        let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &report.bundle_root,
            &mut RuntimeMarketDataOperationCounts::default(),
        )
        .unwrap();
        let timeline = runtime.tables["execution_timeline"].frame.as_ref().unwrap();
        let projected = runtime.tables["reference_market_direction"]
            .frame
            .as_ref()
            .unwrap();
        assert_eq!(
            string_values(projected, "Time").unwrap(),
            string_values(timeline, "Time").unwrap()
        );
        let original = timeline
            .column("Time")
            .unwrap()

            .chunks()[0]
            .as_ref();
        let projected = projected
            .column("Time")
            .unwrap()

            .chunks()[0]
            .as_ref();
        assert!(
            std::ptr::eq(original, projected),
            "reference projection copied full Time history"
        );
    }

    #[test]
    fn runtime_candidate_clones_share_immutable_coverage_and_preserve_evidence() {
        let ingress = xm2a_raw_ingress();
        let output = tempfile::tempdir().unwrap();
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: serde_json::from_str(XM2A_MANIFEST_FIXTURE).unwrap(),
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .unwrap();
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(PathBuf::from(&report.bundle_root).join("manifest.json")).unwrap(),
        )
        .unwrap();
        let request = xm2a_asof_request(&sealed);
        let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &report.bundle_root,
            &mut RuntimeMarketDataOperationCounts::default(),
        )
        .unwrap();
        let facts = runtime
            .build_coverage_facts(&request.request_hash, &sealed)
            .unwrap();
        if let Some(path) = std::env::var_os("LO2CIN4BT_SHARED_COVERAGE_BASELINE") {
            let path = PathBuf::from(path);
            let actual = serde_json::to_value(&facts).unwrap();
            if path.exists() {
                let expected: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                assert_eq!(actual, expected, "sealed coverage evidence changed");
            } else {
                std::fs::write(path, serde_json::to_vec_pretty(&actual).unwrap()).unwrap();
            }
        }
        assert!(!runtime.execution_coverage_facts.is_empty());
        let original_rows = runtime.execution_coverage_facts.materialize().unwrap();
        assert!(original_rows.len() > 1);
        let mut window = runtime.clone();
        window.slice_execution_coverage_facts(1, original_rows.len() - 1).unwrap();
        let window_rows = window.execution_coverage_facts.materialize().unwrap();
        assert_eq!(window_rows, original_rows[1..]);
        assert_eq!(runtime.execution_coverage_facts.materialize().unwrap(), original_rows);
        assert!(!Arc::ptr_eq(&window.execution_coverage_facts, &runtime.execution_coverage_facts));
        drop(window);
        let mut candidates = (0..620).map(|_| runtime.clone()).collect::<Vec<_>>();
        assert!(
            candidates.iter().all(|candidate| Arc::ptr_eq(
                &candidate.execution_coverage_facts,
                &runtime.execution_coverage_facts
            )),
            "candidate clones copied the full execution coverage history"
        );
        candidates[0].calendar = "candidate-local-identity".into();
        assert_eq!(candidates[1].calendar, runtime.calendar);
        let source_owner = Arc::downgrade(runtime.reference_materialization.as_ref().unwrap());
        drop(runtime);
        for candidate in &mut candidates {
            candidate.release_reference_source_frames();
            candidate.release_reference_source_frames();
        }
        assert!(
            source_owner.upgrade().is_none(),
            "raw reference preparation owner survived execution boundary"
        );
        assert!(candidates.iter().all(|candidate| candidate
            .reference_materialization
            .as_ref()
            .unwrap()
            .sources
            .is_empty()));
        let cloned_facts = candidates[1]
            .build_coverage_facts(&request.request_hash, &sealed)
            .unwrap();
        assert_eq!(
            cloned_facts, facts,
            "candidate clone changed coverage facts or hash"
        );
    }

    #[test]
    fn xm2d_runtime_coverage_facts_are_sealed_reproducible_and_dispatchable() {
        let ingress = xm2a_raw_ingress();
        let output = tempfile::tempdir().expect("XM-2D coverage output");
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: serde_json::from_str(XM2A_MANIFEST_FIXTURE)
                .expect("XM-2D legacy manifest"),
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2D real raw seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json")).expect("XM-2D sealed manifest"),
        )
        .expect("XM-2D sealed manifest JSON");
        let mut request = xm2a_asof_request(&sealed);
        request.strategy.decision_plan.computed_fields = vec![
            json!({"name": "momentum_60", "op": "indicator.momentum", "source": "close", "period": 60}),
            json!({"name": "sma_200", "op": "indicator.sma", "source": "close", "period": 200}),
        ];
        request.request_hash = request.computed_hash().expect("XM-2D request hash");
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &bundle_root.to_string_lossy(),
            &mut counts,
        )
        .expect("XM-2D runtime base");
        let facts = runtime
            .build_coverage_facts(&request.request_hash, &sealed)
            .expect("XM-2D coverage facts");
        let repeated = runtime
            .build_coverage_facts(&request.request_hash, &sealed)
            .expect("XM-2D repeated coverage facts");
        assert_eq!(facts, repeated);
        assert!(!facts.coverage_facts_hash.is_empty());
        let changed_identity = runtime
            .build_coverage_facts("different-canonical-request-hash", &sealed)
            .expect("XM-2D changed-identity coverage facts");
        assert_ne!(
            facts.coverage_facts_hash,
            changed_identity.coverage_facts_hash
        );
        let mut changed_self = facts.clone();
        changed_self.coverage_facts_hash = "self-must-not-be-hashed".to_string();
        assert_eq!(
            changed_self
                .finalize()
                .expect("XM-2D self-excluded canonical hash")
                .coverage_facts_hash,
            facts.coverage_facts_hash
        );
        assert_eq!(
            facts.streams.keys().cloned().collect::<Vec<_>>(),
            vec![
                "execution_1d".to_string(),
                "reference_market_direction".to_string()
            ]
        );
        assert_eq!(facts.execution_decision_grid.len(), 4);
        assert!(facts
            .execution_decision_grid
            .iter()
            .all(|fact| fact.expectation_status == "unknown"));
        let reference = facts
            .streams
            .get("reference_market_direction")
            .expect("XM-2D reference facts");
        assert_eq!(
            reference
                .records
                .iter()
                .map(|fact| fact.projection_status.as_str())
                .collect::<Vec<_>>(),
            vec!["usable", "usable", "usable", "usable"]
        );
        assert_eq!(
            reference.records[0].selected_source_row_id.as_deref(),
            Some("ks11-20240308")
        );
        assert!(reference.records.iter().all(|fact| {
            fact.selected_event_timestamp.is_some()
                && fact.selected_available_timestamp.is_some()
                && fact.expectation_status == "unknown"
        }));
        let mut json_facts = serde_json::to_value(&facts).expect("XM-2D JSON facts");
        assert!(json_facts.get("effective_start").is_none());
        assert!(json_facts.get("effective_end").is_none());
        assert!(json_facts.get("required_references").is_none());
        let reference_ids = sealed
            .reference_streams
            .iter()
            .map(|stream| stream.feature_id.clone())
            .collect();
        let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
            &request,
            &reference_ids,
            &sealed.bundle_id,
            &sealed.seal.content_hash,
        )
        .expect("XM-2D strategy input roles");
        assert_eq!(roles.analysis_status, "supported");
        assert!(!roles.roles_identity_hash.is_empty());
        json_facts["strategy_input_roles"] =
            serde_json::to_value(roles).expect("XM-2D strategy input roles JSON");
        let projection_interval_plan =
            crate::runtime_projection_interval::plan_projection_interval(
                &request,
                &facts,
                &serde_json::from_value(json_facts["strategy_input_roles"].clone())
                    .expect("XM-2D strategy input roles typed"),
            )
            .expect("XM-2D projection interval plan");
        json_facts["projection_interval_plan"] = serde_json::to_value(projection_interval_plan)
            .expect("XM-2D projection interval plan JSON");
        let response = handle_engine_service_request(EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: "xm2d-coverage-probe".to_string(),
            command: EngineServiceCommand::Execute,
            operation: Some(EngineOperation::MarketDataBundleV3CoverageProbe),
            payload: serde_json::json!({
                "engine_request": request,
                "market_data_bundle": sealed,
                "market_data_bundle_root": bundle_root.to_string_lossy(),
            }),
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget {
                max_payload_bytes: Some(8 * 1024 * 1024),
                max_operation_ms: None,
            },
        });
        assert_eq!(
            response.status,
            EngineServiceStatus::Ok,
            "XM-2D coverage probe error: {:?}",
            response.error
        );
        assert_eq!(response.result.expect("XM-2D probe result"), json_facts);

        let capabilities = handle_engine_service_request(EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: "xm2d-capabilities".to_string(),
            command: EngineServiceCommand::Capabilities,
            operation: None,
            payload: Value::Null,
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget::default(),
        });
        assert_eq!(capabilities.status, EngineServiceStatus::Ok);
        assert!(
            capabilities.result.expect("XM-2D capabilities")["operations"]
                .as_array()
                .expect("XM-2D operation list")
                .contains(&json!("market_data_bundle_v3_coverage_probe"))
        );

        let mut tampered_request = request.clone();
        tampered_request.request_hash = "0".repeat(64);
        let tampered_request_response = handle_engine_service_request(EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: "xm2d-tampered-request".to_string(),
            command: EngineServiceCommand::Execute,
            operation: Some(EngineOperation::MarketDataBundleV3CoverageProbe),
            payload: serde_json::json!({
                "engine_request": tampered_request,
                "market_data_bundle": sealed,
                "market_data_bundle_root": bundle_root.to_string_lossy(),
            }),
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget {
                max_payload_bytes: Some(8 * 1024 * 1024),
                max_operation_ms: None,
            },
        });
        assert_eq!(tampered_request_response.status, EngineServiceStatus::Error);

        let mut tampered_bundle = sealed.clone();
        tampered_bundle.tables.execution_rows.logical_rows_hash = "0".repeat(64);
        let tampered_bundle_response = handle_engine_service_request(EngineServiceRequest {
            protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
            request_id: "xm2d-tampered-bundle".to_string(),
            command: EngineServiceCommand::Execute,
            operation: Some(EngineOperation::MarketDataBundleV3CoverageProbe),
            payload: serde_json::json!({
                "engine_request": request,
                "market_data_bundle": tampered_bundle,
                "market_data_bundle_root": bundle_root.to_string_lossy(),
            }),
            deadline_unix_ms: None,
            resource_budget: EngineResourceBudget {
                max_payload_bytes: Some(8 * 1024 * 1024),
                max_operation_ms: None,
            },
        });
        assert_eq!(tampered_bundle_response.status, EngineServiceStatus::Error);
    }

    #[test]
    fn xm2d_runtime_coverage_facts_report_real_unavailable_projection() {
        let ingress = xm2a_raw_ingress();
        xm2a_write_before_first_destination_ingress(&ingress);
        let output = tempfile::tempdir().expect("XM-2D sparse coverage output");
        let mut manifest = xm2a_asof_manifest();
        manifest.tables.execution_rows.row_count = 1;
        manifest
            .tables
            .session_windows
            .get_mut("XNYS")
            .expect("XM-2D XNYS table")
            .row_count = 1;
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2D sparse real raw seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json"))
                .expect("XM-2D sparse sealed manifest"),
        )
        .expect("XM-2D sparse manifest JSON");
        let mut request = xm2a_asof_request(&sealed);
        request.request_hash = request.computed_hash().expect("XM-2D sparse request hash");
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &bundle_root.to_string_lossy(),
            &mut counts,
        )
        .expect("XM-2D sparse runtime base");
        let facts = runtime
            .build_coverage_facts(&request.request_hash, &sealed)
            .expect("XM-2D sparse coverage facts");
        let reference = facts
            .streams
            .get("reference_market_direction")
            .expect("XM-2D sparse reference facts");
        assert_eq!(reference.records.len(), 1);
        assert_eq!(reference.records[0].projection_status, "unavailable");
        assert!(reference.records[0].selected_source_row_id.is_none());
        assert!(reference.records[0].selected_event_timestamp.is_none());
        assert!(reference.records[0].selected_available_timestamp.is_none());
        assert_eq!(reference.records[0].expectation_status, "unknown");
    }

    #[test]
    fn xm2d_real_sealed_facts_preserve_cutoff_boundary_and_candidate_boundary() {
        let ingress = xm2a_raw_ingress();
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
        xm2a_set_reference_available_times(
            &ingress,
            &[
                first_open - 1_000_000_000,
                second_open,
                parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                parse_utc_nanos("2024-07-04T06:30:01Z").expect("fourth available"),
                parse_utc_nanos("2024-07-05T06:30:01Z").expect("fifth available"),
            ],
        );
        let output = tempfile::tempdir().expect("XM-2D cutoff output");
        let mut manifest = xm2a_asof_manifest();
        xm2a_use_explicit_reference_availability(&mut manifest);
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "P365D",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "P365D",
        );
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2D cutoff real seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json"))
                .expect("XM-2D cutoff sealed manifest"),
        )
        .expect("XM-2D cutoff manifest JSON");
        let mut request = xm2a_asof_request(&sealed);
        request.request_hash = request.computed_hash().expect("XM-2D cutoff request hash");
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &bundle_root.to_string_lossy(),
            &mut counts,
        )
        .expect("XM-2D cutoff runtime base");
        let facts = runtime
            .build_coverage_facts(&request.request_hash, &sealed)
            .expect("XM-2D cutoff facts");
        let reference = facts
            .streams
            .get("reference_market_direction")
            .expect("XM-2D cutoff reference facts");
        assert_eq!(
            reference.records[0].reason.as_deref(),
            Some("eligible_available_by_cutoff")
        );
        assert_eq!(reference.records[0].projection_status, "usable");
        assert_eq!(
            reference.records[0].decision_cutoff_timestamp.as_deref(),
            Some("2024-03-08T14:29:59Z")
        );
        assert_eq!(
            reference.records[0].selected_source_row_id.as_deref(),
            Some("ks11-20240308")
        );
        assert_eq!(
            reference.records[0].selected_available_timestamp.as_deref(),
            Some("2024-03-08T14:29:59Z")
        );
        assert_eq!(reference.records[0].observed_age_seconds, Some(1));
        assert_eq!(
            reference.records[1].reason.as_deref(),
            Some("eligible_available_by_cutoff")
        );

        let late_ingress = xm2a_raw_ingress();
        xm2a_set_reference_available_times(
            &late_ingress,
            &[
                second_open,
                second_open,
                parse_utc_nanos("2024-07-03T06:30:01Z").expect("late third available"),
                parse_utc_nanos("2024-07-04T06:30:01Z").expect("late fourth available"),
                parse_utc_nanos("2024-07-05T06:30:01Z").expect("late fifth available"),
            ],
        );
        let late_output = tempfile::tempdir().expect("XM-2D after-cutoff output");
        let mut late_manifest = xm2a_asof_manifest();
        xm2a_use_explicit_reference_availability(&mut late_manifest);
        xm2a_set_max_age(
            &mut late_manifest.reference_streams[0].availability_identity,
            "P365D",
        );
        xm2a_set_max_age(
            &mut late_manifest.reference_streams[0]
                .feature_identity
                .availability,
            "P365D",
        );
        let late_report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: late_manifest,
            ingress_root: late_ingress.path().to_string_lossy().into_owned(),
            output_root: late_output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2D after-cutoff real seal");
        let late_root = PathBuf::from(&late_report.bundle_root);
        let late_sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(late_root.join("manifest.json"))
                .expect("XM-2D after-cutoff sealed manifest"),
        )
        .expect("XM-2D after-cutoff manifest JSON");
        let mut late_request = xm2a_asof_request(&late_sealed);
        late_request.request_hash = late_request
            .computed_hash()
            .expect("XM-2D after-cutoff request hash");
        let mut late_counts = RuntimeMarketDataOperationCounts::default();
        let late_runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &late_request,
            &late_sealed,
            &late_root.to_string_lossy(),
            &mut late_counts,
        )
        .expect("XM-2D after-cutoff runtime base");
        let late_facts = late_runtime
            .build_coverage_facts(&late_request.request_hash, &late_sealed)
            .expect("XM-2D after-cutoff facts");
        let late_reference = late_facts
            .streams
            .get("reference_market_direction")
            .expect("XM-2D after-cutoff reference facts");
        // The sealed mapping omits a destination when no candidate is
        // cutoff-eligible; the prepared projection therefore has no
        // reason/candidate metadata to expose, rather than inventing it.
        assert_eq!(late_reference.records[0].reason, None);
        assert_eq!(late_reference.records[0].projection_status, "unavailable");
        assert!(late_reference.records[0]
            .decision_cutoff_timestamp
            .is_none());
        assert!(late_reference.records[0].selected_source_row_id.is_none());
        assert!(late_reference.records[0].selected_event_timestamp.is_none());
        assert!(late_reference.records[0]
            .selected_available_timestamp
            .is_none());
        assert_eq!(late_reference.records[0].expectation_status, "unknown");
    }

    #[test]
    fn xm2d_real_sealed_facts_preserve_stale_by_max_age_reason() {
        let ingress = xm2a_raw_ingress();
        let output = tempfile::tempdir().expect("XM-2D stale output");
        let mut manifest = xm2a_asof_manifest();
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "PT1S",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "PT1S",
        );
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2D stale real seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json"))
                .expect("XM-2D stale sealed manifest"),
        )
        .expect("XM-2D stale manifest JSON");
        let mut request = xm2a_asof_request(&sealed);
        request.request_hash = request.computed_hash().expect("XM-2D stale request hash");
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &bundle_root.to_string_lossy(),
            &mut counts,
        )
        .expect("XM-2D stale runtime base");
        let facts = runtime
            .build_coverage_facts(&request.request_hash, &sealed)
            .expect("XM-2D stale facts");
        let reference = facts
            .streams
            .get("reference_market_direction")
            .expect("XM-2D stale reference facts");
        assert_eq!(
            reference.records[0].reason.as_deref(),
            Some("stale_by_max_age")
        );
        assert_eq!(reference.records[0].projection_status, "unavailable");
        assert_eq!(
            reference.records[0].declared_max_age.as_deref(),
            Some("PT1S")
        );
        assert!(reference.records[0].selected_source_row_id.is_none());
        assert!(reference.records[0].selected_event_timestamp.is_none());
        assert!(reference.records[0].selected_available_timestamp.is_none());
        assert_eq!(reference.records[0].expectation_status, "unknown");
    }

    #[test]
    fn previous_session_proof_accepts_weekend_and_holiday_but_rejects_missing() {
        let sessions = vec!["2024-03-27".to_string(), "2024-03-28".to_string(), "2024-04-01".to_string(), "2024-04-02".to_string()];
        assert!(verify_previous_session_labels(&sessions, "2024-04-01", "2024-03-28").is_ok());
        let vix_sessions = vec!["2024-07-03".to_string(), "2024-07-04".to_string(), "2024-07-05".to_string()];
        assert!(verify_previous_session_labels(&vix_sessions, "2024-07-05", "2024-07-04").is_ok());
        assert!(verify_previous_session_labels(&vix_sessions, "2024-07-05", "2024-07-03").is_err());
        assert!(verify_previous_session_labels(&sessions, "2024-04-02", "2024-04-01").is_ok());
        assert!(verify_previous_session_labels(&sessions, "2024-04-02", "2024-03-28").is_err());
        assert!(verify_previous_session_labels(&sessions, "2024-03-27", "2024-03-26").is_err());
        assert!(verify_previous_session_labels(&sessions, "2024-04-01", "2024-04-01").is_err());
        let values = BTreeMap::from([("current".to_string(), Some(42.0)), ("upper".to_string(), None)]);
        assert!(condition_unknown_at_warmup(&json!({"field":"current","op":"gt","right_field":"upper"}), &values));
        assert!(!condition_unknown_at_warmup(&json!({"field":"current","op":"gt","value":7}), &values));
        assert!(!condition_unknown_at_warmup(&json!({"field":"unknown","op":"gt","value":7}), &values));
    }

    #[test]
    fn preopen_entry_exit_uses_original_sealed_mapping_at_open() {
        let ingress = xm2a_raw_ingress();
        let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
        let mut value = xm2a_asof_request_value(&sealed);
        value["strategy"]["strategy_profile_id"] = json!("selection_timing_portfolio");
        value["strategy"]["decision_plan"]["computed_fields"] = json!([{
            "name":"reference_signal", "op":"math.multiply", "source":"reference_market_direction", "value":1,
            "evaluation_domain":{"kind":"reference_stream","feature_id":"reference_market_direction"}
        }]);
        value["strategy"]["decision_plan"]["signals"] = json!({"entry":{"field":"reference_signal","op":"gt","value":0.0},"exit":{"field":"reference_signal","op":"le","value":0.0}});
        value["strategy"]["decision_plan"]["selection"] = json!({});
        value["strategy"]["decision_plan"]["allocation"] = json!({"method":"position_state","target_weight":1.0});
        value["strategy"]["decision_plan"]["rebalance"] = json!({});
        value["strategy"]["decision_plan"]["required_actions"] = json!(["set_target_weights"]);
        value["simulation"]["fill_model"]["actions"] = json!([
            {"signal":"entry","offset_bars":0,"price":"open","action":"set_target_weights","weights":{"SNDK":1.0}},
            {"signal":"exit","offset_bars":0,"price":"open","action":"set_target_weights","weights":{"SNDK":0.0}}
        ]);
        let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
        request.request_hash = request.computed_hash().unwrap();
        let candidate_id = request.strategy.strategy_id.clone();
        let artifacts = tempfile::tempdir().unwrap();
        let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: request, market_data_bundle: sealed,
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: Some(artifacts.path().to_string_lossy().into_owned()), artifact_run_id: Some("preopen-test".into()),
        }).expect("reference source and open action must reconcile");
        let audit = &result["preopen_reference_action_audit"];
        assert_eq!(audit["schema_version"], "preopen_reference_action_audit.v1");
        assert_eq!(audit["contract_id"], "lo2cin4bt.preopen_reference_action_audit.v1");
        assert_eq!(audit["candidate_id"], candidate_id);
        assert!(!audit["actions"].as_array().unwrap().is_empty());
        assert!(audit["actions"][0]["execution_event_timestamp"].is_string());
        assert!(result["artifact_bundle"].is_object());
    }

    #[test]
    fn asof_materialized_reference_drives_reset_timer_through_sealed_execution() {
        let ingress = xm2a_raw_ingress();
        let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
        let mut value = xm2a_asof_request_value(&sealed);
        value["strategy"]["strategy_profile_id"] = json!("calendar_event_portfolio");
        value["strategy"]["decision_plan"]["computed_fields"] = json!([{
            "name":"reference_signal", "op":"math.multiply", "source":"reference_market_direction", "value":1,
            "evaluation_domain":{"kind":"reference_stream","feature_id":"reference_market_direction"}
        }]);
        value["strategy"]["decision_plan"]["signals"] = json!({"entry":{"field":"reference_signal","op":"gt","value":0.0},"conflict_policy":"reset_timer_on_reentry_signal"});
        value["strategy"]["decision_plan"]["selection"] = json!({});
        value["strategy"]["decision_plan"]["allocation"] = json!({"method":"fixed_weights","weights":{"SNDK":0.0}});
        value["strategy"]["decision_plan"]["rebalance"] = json!({"trigger":{"op":"calendar.first_session"}});
        value["simulation"]["fill_model"]["position_policy"] = json!({"on_entry_signal_while_holding":"reset_timer"});
        value["simulation"]["fill_model"]["actions"] = json!([
            {"signal":"rebalance","offset_bars":0,"price":"open","action":"set_target_weights","weights":{"SNDK":0.0}},
            {"signal":"entry","offset_bars":0,"price":"open","action":"set_target_weights","weights":{"SNDK":1.0}},
            {"signal":"entry","offset_bars":2,"price":"open","action":"set_target_weights","weights":{"SNDK":0.0}}
        ]);
        let mut request: EngineRequestV2 = serde_json::from_value(value).expect("reset request");
        request.request_hash = request.computed_hash().expect("reset hash");
        let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: request.clone(), market_data_bundle: sealed.clone(),
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None, artifact_run_id: None,
        }).expect("sealed asof reset timer must execute");
        assert_eq!(result["results"].as_array().map(Vec::len), Some(1));
        request.simulation.risk["requires_previous_source_session_proof"] = json!(true);
        request.request_hash = request.computed_hash().expect("required proof hash");
        let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: request, market_data_bundle: sealed,
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None, artifact_run_id: None,
        }).expect_err("different source calendar cannot claim previous-session proof");
        assert!(error.to_string().contains("previous source session proof"), "{error}");
    }

    #[test]
    fn xm2d_real_sealed_stale_facts_reject_deferred_pre_session_proof() {
        let ingress = xm2a_raw_ingress();
        let output = tempfile::tempdir().expect("XM-2D deferred stale output");
        let mut manifest = xm2a_asof_manifest();
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "PT1S",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "PT1S",
        );
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2D deferred stale real seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json"))
                .expect("XM-2D deferred stale sealed manifest"),
        )
        .expect("XM-2D deferred stale manifest JSON");
        let mut request = xm2a_asof_request_with_sma2(&sealed);
        request.strategy.decision_plan.signals["position_decision"] = json!({
            "kind": "long_short_flat",
            "field": "reference_sma2",
            "positive": "long",
            "negative": "short",
            "zero": "flat",
            "missing": "no_action"
        });
        request.strategy.decision_plan.allocation["method"] = json!("position_state");
        request.strategy.decision_plan.allocation["long_weight"] = json!(1.0);
        request.strategy.decision_plan.allocation["short_weight"] = json!(-1.0);
        request.strategy.decision_plan.allocation["flat_weight"] = json!(0.0);
        request.simulation.fill_model["actions"] = json!([
            {
                "signal": "position_decision",
                "offset_bars": 0,
                "price": "open",
                "action": "apply_position_decision"
            },
            {
                "signal": "position_decision",
                "offset_bars": 0,
                "price": "close",
                "action": "flatten"
            }
        ]);
        request.request_hash = request
            .computed_hash()
            .expect("XM-2D deferred stale request hash");
        let mut runtime =
            RuntimeMarketDataBundle::from_v3(&request, &sealed, &bundle_root.to_string_lossy())
                .expect("XM-2D deferred stale runtime materialization");
        let error = runtime
            .issue_sealed_pre_session_proof(&request)
            .expect_err("stale sealed facts must not issue deferred proof");
        assert!(error.contains("missing, stale, or late mapping"), "{error}");
    }

    #[test]
    fn xm2d_real_sealed_projection_j1_common_overlap_and_optional_narrower() {
        let ingress = xm2a_raw_ingress();
        xm2d_write_five_destination_ingress(&ingress);
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
        xm2a_set_reference_available_times(
            &ingress,
            &[
                first_open + 1_000_000_000,
                second_open - 1_000_000_000,
                parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                parse_utc_nanos("2024-07-05T06:30:01Z").expect("fourth available"),
                parse_utc_nanos("2024-07-08T13:30:01Z").expect("fifth available"),
            ],
        );
        let mut manifest = xm2a_asof_manifest();
        manifest.tables.execution_rows.row_count = 5;
        manifest
            .tables
            .session_windows
            .get_mut("XNYS")
            .expect("XM-2D J1 XNYS table")
            .row_count = 5;
        xm2a_use_explicit_reference_availability(&mut manifest);
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "P2D",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "P2D",
        );
        let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);

        let mut required_request = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut required_request);
        required_request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        required_request.request_hash = required_request
            .computed_hash()
            .expect("XM-2D J1 required request hash");
        let mut required_counts = RuntimeMarketDataOperationCounts::default();
        let required_runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &required_request,
            &sealed,
            &bundle_root.to_string_lossy(),
            &mut required_counts,
        )
        .expect("XM-2D J1 required runtime base");
        let required_facts = required_runtime
            .build_coverage_facts(&required_request.request_hash, &sealed)
            .expect("XM-2D J1 required sealed facts");
        let reference = required_facts
            .streams
            .get("reference_market_direction")
            .expect("XM-2D J1 reference facts");
        assert_eq!(required_facts.execution_decision_grid.len(), 5);
        assert_eq!(reference.records.len(), 5);
        assert_eq!(reference.records[0].projection_status, "unavailable");
        assert!(reference.records[1..4]
            .iter()
            .all(|record| record.projection_status == "usable"));
        assert_eq!(reference.records[4].projection_status, "unavailable");
        let reference_ids = sealed
            .reference_streams
            .iter()
            .map(|stream| stream.feature_id.clone())
            .collect();
        let required_roles = crate::runtime_input_roles::analyze_strategy_input_roles(
            &required_request,
            &reference_ids,
            &sealed.bundle_id,
            &sealed.seal.content_hash,
        )
        .expect("XM-2D J1 required role analysis");
        assert_eq!(
            required_roles.required_reference_ids,
            vec!["reference_market_direction"]
        );
        assert!(required_roles.comparison_only_reference_ids.is_empty());
        let required_plan = crate::runtime_projection_interval::plan_projection_interval(
            &required_request,
            &required_facts,
            &required_roles,
        )
        .expect("XM-2D J1 required projection plan");
        assert_eq!(
            required_plan.required_input_ids,
            vec![
                "execution_1d".to_string(),
                "reference_market_direction".to_string()
            ]
        );
        assert_eq!(
            required_plan.proposed_projection_start.as_deref(),
            Some("2024-03-11")
        );
        assert_eq!(
            required_plan.proposed_projection_end.as_deref(),
            Some("2024-07-05")
        );
        assert_eq!(required_plan.removed_leading.len(), 1);
        assert_eq!(required_plan.removed_trailing.len(), 1);
        assert!(required_plan.internal_projection_gaps.is_empty());
        assert_eq!(
            required_plan.strict_coverage_status,
            "unverified_expectations"
        );

        let mut optional_request = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut optional_request);
        optional_request.strategy.decision_plan.selection["rank_by"] = "momentum_60".into();
        optional_request.request_hash = optional_request
            .computed_hash()
            .expect("XM-2D J1 optional request hash");
        let mut optional_counts = RuntimeMarketDataOperationCounts::default();
        let optional_runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &optional_request,
            &sealed,
            &bundle_root.to_string_lossy(),
            &mut optional_counts,
        )
        .expect("XM-2D J1 optional runtime base");
        let optional_facts = optional_runtime
            .build_coverage_facts(&optional_request.request_hash, &sealed)
            .expect("XM-2D J1 optional sealed facts");
        let optional_roles = crate::runtime_input_roles::analyze_strategy_input_roles(
            &optional_request,
            &reference_ids,
            &sealed.bundle_id,
            &sealed.seal.content_hash,
        )
        .expect("XM-2D J1 optional role analysis");
        assert!(optional_roles.required_reference_ids.is_empty());
        assert_eq!(
            optional_roles.comparison_only_reference_ids,
            vec!["reference_market_direction"]
        );
        let optional_plan = crate::runtime_projection_interval::plan_projection_interval(
            &optional_request,
            &optional_facts,
            &optional_roles,
        )
        .expect("XM-2D J1 optional projection plan");
        assert_eq!(optional_plan.required_input_ids, vec!["execution_1d"]);
        assert_eq!(
            optional_plan.proposed_projection_start.as_deref(),
            Some("2024-03-08")
        );
        assert_eq!(
            optional_plan.proposed_projection_end.as_deref(),
            Some("2024-07-08")
        );
        assert!(optional_plan.removed_leading.is_empty());
        assert!(optional_plan.removed_trailing.is_empty());
        assert!(optional_plan.internal_projection_gaps.is_empty());
        assert_eq!(
            optional_plan.strict_coverage_status,
            "unverified_expectations"
        );
    }

    #[test]
    fn xm2d_real_sealed_projection_j2_internal_gap_preserves_exact_reason() {
        let ingress = xm2a_raw_ingress();
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
        xm2a_set_reference_available_times(
            &ingress,
            &[
                first_open - 1_000_000_000,
                second_open + 1_000_000_000,
                parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                parse_utc_nanos("2024-07-04T06:30:01Z").expect("fourth available"),
                parse_utc_nanos("2024-07-05T06:30:01Z").expect("fifth available"),
            ],
        );
        let mut manifest = xm2a_asof_manifest();
        xm2a_use_explicit_reference_availability(&mut manifest);
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "P1D",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "P1D",
        );
        let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
        let mut request = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut request);
        request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        request.request_hash = request.computed_hash().expect("XM-2D J2 request hash");
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &bundle_root.to_string_lossy(),
            &mut counts,
        )
        .expect("XM-2D J2 runtime base");
        let facts = runtime
            .build_coverage_facts(&request.request_hash, &sealed)
            .expect("XM-2D J2 sealed facts");
        let reference = facts
            .streams
            .get("reference_market_direction")
            .expect("XM-2D J2 reference facts");
        assert_eq!(
            reference
                .records
                .iter()
                .map(|record| record.projection_status.as_str())
                .collect::<Vec<_>>(),
            vec!["usable", "unavailable", "usable", "usable"]
        );
        assert_eq!(
            reference.records[1].reason.as_deref(),
            Some("stale_by_max_age")
        );
        let reference_ids = sealed
            .reference_streams
            .iter()
            .map(|stream| stream.feature_id.clone())
            .collect();
        let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
            &request,
            &reference_ids,
            &sealed.bundle_id,
            &sealed.seal.content_hash,
        )
        .expect("XM-2D J2 role analysis");
        assert_eq!(
            roles.required_reference_ids,
            vec!["reference_market_direction"]
        );
        let plan = crate::runtime_projection_interval::plan_projection_interval(
            &request, &facts, &roles,
        )
        .expect("XM-2D J2 projection plan");
        assert_eq!(
            plan.proposed_projection_start.as_deref(),
            Some("2024-03-08")
        );
        assert_eq!(plan.proposed_projection_end.as_deref(), Some("2024-07-05"));
        assert!(plan.removed_leading.is_empty());
        assert!(plan.removed_trailing.is_empty());
        assert_eq!(plan.internal_projection_gaps.len(), 1);
        assert_eq!(
            plan.internal_projection_gaps[0].stream_id,
            "reference_market_direction"
        );
        assert_eq!(plan.internal_projection_gaps[0].session_label, "2024-03-11");
        assert_eq!(
            plan.internal_projection_gaps[0].reason.as_deref(),
            Some("stale_by_max_age")
        );
        assert_eq!(
            plan.strict_coverage_status,
            "blocked_required_projection_gap"
        );
    }

    #[test]
    fn xm2d_real_sealed_projection_j3_cold_sma3_and_unused_nan_do_not_clip_raw_dates() {
        let ingress = xm2a_raw_ingress();
        let (_output, sealed, bundle_root) =
            xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
        let mut request_value = xm2a_asof_request_value(&sealed);
        request_value["data_requirements"]["evaluation_policy"] = json!({
            "contract_version": "evaluation-policy.v1",
            "start_mode": "cold_start"
        });
        request_value["strategy"]["decision_plan"]["computed_fields"] = json!([
            {
                "name": "reference_sma3",
                "op": "indicator.sma",
                "source": "reference_market_direction",
                "period": 3,
                "evaluation_domain": {
                    "kind": "reference_stream",
                    "feature_id": "reference_market_direction"
                }
            },
            {
                "name": "unused_nan",
                "op": "indicator.sma",
                "source": "close",
                "period": 3
            },
            {
                "name": "momentum_60",
                "op": "indicator.momentum",
                "source": "close",
                "period": 60
            },
            {
                "name": "sma_200",
                "op": "indicator.sma",
                "source": "close",
                "period": 200
            }
        ]);
        request_value["strategy"]["decision_plan"]["selection"]["rank_by"] =
            json!("reference_sma3");
        let mut request: EngineRequestV2 =
            serde_json::from_value(request_value).expect("XM-2D J3 request");
        request.request_hash = request.computed_hash().expect("XM-2D J3 request hash");
        assert_eq!(
            request
                .data_requirements
                .evaluation_policy
                .as_ref()
                .expect("XM-2D J3 cold evaluation policy")
                .start_mode,
            EvaluationStartModeV1::ColdStart
        );
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &bundle_root.to_string_lossy(),
            &mut counts,
        )
        .expect("XM-2D J3 runtime base");
        let facts = runtime
            .build_coverage_facts(&request.request_hash, &sealed)
            .expect("XM-2D J3 sealed facts");
        assert_eq!(facts.execution_decision_grid.len(), 4);
        assert_eq!(
            facts
                .execution_decision_grid
                .first()
                .expect("XM-2D J3 first raw date")
                .session_label,
            "2024-03-08"
        );
        assert_eq!(
            facts
                .execution_decision_grid
                .last()
                .expect("XM-2D J3 last raw date")
                .session_label,
            "2024-07-05"
        );
        let reference_ids = sealed
            .reference_streams
            .iter()
            .map(|stream| stream.feature_id.clone())
            .collect();
        let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
            &request,
            &reference_ids,
            &sealed.bundle_id,
            &sealed.seal.content_hash,
        )
        .expect("XM-2D J3 role analysis");
        assert_eq!(
            roles.required_reference_ids,
            vec!["reference_market_direction"]
        );
        assert!(roles.comparison_only_reference_ids.is_empty());
        assert!(!roles
            .required_execution_fields
            .contains(&"unused_nan".to_string()));
        assert_eq!(counts.source_domain_materialization_count, 0);
        assert_eq!(counts.source_domain_feature_compute_count, 0);
        let plan = crate::runtime_projection_interval::plan_projection_interval(
            &request, &facts, &roles,
        )
        .expect("XM-2D J3 projection plan");
        assert_eq!(
            plan.proposed_projection_start.as_deref(),
            Some("2024-03-08")
        );
        assert_eq!(plan.proposed_projection_end.as_deref(), Some("2024-07-05"));
        assert!(plan.removed_leading.is_empty());
        assert!(plan.removed_trailing.is_empty());
        assert!(plan.internal_projection_gaps.is_empty());
        assert_eq!(plan.strict_coverage_status, "unverified_expectations");
        assert!(plan
            .unresolved_expectation_ids
            .iter()
            .any(|id| id.starts_with("reference_market_direction:")));
    }

    #[test]
    fn xm2a_runtime_projection_consumes_real_sealed_empty_sparse_mapping_before_first_source() {
        let ingress = xm2a_raw_ingress();
        xm2a_write_before_first_destination_ingress(&ingress);
        let output = tempfile::tempdir().expect("XM-2A empty sparse seal output");
        let mut manifest = xm2a_asof_manifest();
        manifest.tables.execution_rows.row_count = 1;
        manifest
            .tables
            .session_windows
            .get_mut("XNYS")
            .expect("XM-2A XNYS table")
            .row_count = 1;
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2A real empty sparse seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json"))
                .expect("XM-2A empty sparse sealed manifest"),
        )
        .expect("XM-2A empty sparse manifest JSON");
        assert_eq!(
            sealed
                .tables
                .eligibility_mapping
                .as_ref()
                .expect("sealed empty sparse mapping table")
                .row_count,
            0
        );
        let request = xm2a_asof_request(&sealed);
        let runtime =
            RuntimeMarketDataBundle::from_v3(&request, &sealed, &bundle_root.to_string_lossy())
                .expect("runtime must consume sealed empty sparse bundle");
        let projected = runtime
            .tables
            .get("reference_market_direction")
            .and_then(|table| table.frame.as_ref())
            .expect("empty sparse projected reference frame");
        assert_eq!(projected.height(), 1);
        assert_eq!(
            bool_values(projected, "reference_market_direction__eligible").unwrap(),
            vec![false]
        );
        assert_eq!(
            optional_string_values(projected, "source_row_id").unwrap(),
            vec![None]
        );
        assert_eq!(
            projected
                .column("reference_market_direction")
                .unwrap()
                .f64()
                .unwrap()
                .get(0),
            None
        );
    }

    #[test]
    fn xm2a_runtime_projection_reuses_one_source_row_from_real_sealed_bundle() {
        let ingress = xm2a_raw_ingress();
        xm2a_remove_late_reference_rows(&ingress);
        let output = tempfile::tempdir().expect("XM-2A source reuse seal output");
        let mut manifest = xm2a_asof_manifest();
        manifest
            .tables
            .reference_rows
            .get_mut("reference_market_direction")
            .expect("XM-2A reference table")
            .row_count = 3;
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "P3D",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "P3D",
        );
        assert_eq!(
            manifest.reference_streams[0]
                .availability_identity
                .max_age(),
            "P3D"
        );
        assert_eq!(
            manifest.reference_streams[0]
                .feature_identity
                .availability
                .max_age(),
            "P3D"
        );
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2A source reuse seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json"))
                .expect("XM-2A source reuse manifest"),
        )
        .expect("XM-2A source reuse manifest JSON");
        let mapping = sealed
            .tables
            .eligibility_mapping
            .as_ref()
            .expect("source reuse mapping");
        assert_eq!(mapping.row_count, 4);
        let request = xm2a_asof_request_with_sma2(&sealed);
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let base = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &bundle_root.to_string_lossy(),
            &mut counts,
        )
        .expect("runtime base must consume sealed source reuse bundle");
        let runtime = base
            .materialize_source_domain_fields_with_counts(&request, None, &mut counts)
            .expect("runtime source-domain SMA2 materialization");
        assert_eq!(counts.source_domain_materialization_count, 1);
        assert_eq!(counts.source_domain_feature_compute_count, 1);
        let projected = runtime
            .tables
            .get("reference_market_direction")
            .and_then(|table| table.frame.as_ref())
            .expect("source reuse projected reference frame");
        assert_eq!(
            optional_string_values(projected, "source_row_id").unwrap(),
            vec![
                Some("ks11-20240308".to_string()),
                Some("ks11-20240311".to_string()),
                Some("ks11-20240703".to_string()),
                Some("ks11-20240703".to_string()),
            ]
        );
        assert_eq!(
            float_values(projected, "reference_market_direction").unwrap(),
            vec![-1.0, 1.0, -1.0, -1.0]
        );
        assert_eq!(
            bool_values(projected, "reference_market_direction__eligible").unwrap(),
            vec![true, true, true, true]
        );
        let sma2 = runtime
            .tables
            .get("reference_sma2")
            .and_then(|table| table.frame.as_ref())
            .expect("source-domain SMA2 frame");
        let sma_values = sma2
            .column("reference_sma2")
            .unwrap()
            .f64()
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert!(sma_values[0].is_some_and(f64::is_nan));
        assert_eq!(sma_values[1..], [Some(0.0), Some(0.0), Some(0.0)]);
    }

    #[test]
    fn xm2a_asof_reuses_one_source_row_across_destinations_at_ttl_equality() {
        let mut reference = reference_stream();
        reference.feature_identity.alignment.policy_version =
            ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
        reference.feature_identity.alignment.session_relation =
            "latest_available_at_destination_cutoff".to_string();
        reference.feature_identity.alignment.carry_policy = "bounded_by_max_age".to_string();
        if let AvailabilityIdentity::ExplicitColumn { max_age, .. } =
            &mut reference.availability_identity
        {
            // 31h - 1s: the equality destination below is exactly fresh,
            // while its +1ns sibling is stale.
            *max_age = "PT111599S".to_string();
        }
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").unwrap();
        let third_open = parse_utc_nanos("2024-03-12T20:29:58Z").unwrap();
        let fourth_open = third_open + 1;
        let first_event = parse_utc_nanos("2024-03-08T06:30:00Z").unwrap();
        let first_available = parse_utc_nanos("2024-03-08T06:30:01Z").unwrap();
        let second_event = parse_utc_nanos("2024-03-11T13:29:59Z").unwrap();
        let second_available = parse_utc_nanos("2024-03-11T13:29:59Z").unwrap();
        let mapping = ArrowTable::new(
            4,
            vec![
                ArrowColumn::from_values("feature_id", vec!["reference_market_direction"; 4]),
                ArrowColumn::from_values(
                    "source_row_id",
                    vec!["kospi-1", "kospi-3", "kospi-3", "kospi-3"],
                ),
                ArrowColumn::from_values(
                    "source_session_label",
                    vec!["2024-03-08", "2024-03-11", "2024-03-11", "2024-03-11"],
                ),
                ArrowColumn::from_values(
                    "destination_session_label",
                    vec![
                        Some("2024-03-08"),
                        Some("2024-03-11"),
                        Some("2024-03-12"),
                        Some("2024-03-12-expired"),
                    ],
                ),
                optional_timestamp_column(
                    "order_cutoff_timestamp",
                    &[
                        Some(first_open - 1_000_000_000),
                        Some(second_open - 1_000_000_000),
                        Some(third_open - 1_000_000_000),
                        Some(fourth_open - 1_000_000_000),
                    ],
                ),
                optional_timestamp_column(
                    "destination_open_timestamp",
                    &[
                        Some(first_open),
                        Some(second_open),
                        Some(third_open),
                        Some(fourth_open),
                    ],
                ),
                timestamp_column(
                    "selected_event_timestamp",
                    &[first_event, second_event, second_event, second_event],
                ),
                timestamp_column(
                    "selected_available_timestamp",
                    &[
                        first_available,
                        second_available,
                        second_available,
                        second_available,
                    ],
                ),
                ArrowColumn::from_values("eligible", vec![true, true, true, false]),
                ArrowColumn::from_values(
                    "reason",
                    vec![
                        "eligible_available_by_cutoff",
                        "eligible_available_by_cutoff",
                        "eligible_available_by_cutoff",
                        "stale_by_max_age",
                    ],
                ),
            ],
        )
        .expect("as-of source reuse mapping");
        let timeline = ArrowTable::new(
            4,
            vec![
                ArrowColumn::from_values(
                    "Time",
                    vec![
                        "2024-03-08T14:30:00Z",
                        "2024-03-11T13:30:00Z",
                        "2024-03-12T20:29:58Z",
                        "2024-03-12T20:29:58.000000001Z",
                    ],
                ),
                ArrowColumn::from_values(
                    "session_label",
                    vec![
                        "2024-03-08",
                        "2024-03-11",
                        "2024-03-12",
                        "2024-03-12-expired",
                    ],
                ),
            ],
        )
        .expect("as-of destination timeline");
        let sessions = vec![
            MarketDataSessionWindowV2 {
                session_label: "2024-03-08".to_string(),
                open_timestamp: "2024-03-08T14:30:00Z".to_string(),
                close_timestamp: "2024-03-08T21:00:00Z".to_string(),
            },
            MarketDataSessionWindowV2 {
                session_label: "2024-03-11".to_string(),
                open_timestamp: "2024-03-11T13:30:00Z".to_string(),
                close_timestamp: "2024-03-11T20:00:00Z".to_string(),
            },
            MarketDataSessionWindowV2 {
                session_label: "2024-03-12".to_string(),
                open_timestamp: "2024-03-12T20:29:58Z".to_string(),
                close_timestamp: "2024-03-12T21:00:00Z".to_string(),
            },
            MarketDataSessionWindowV2 {
                session_label: "2024-03-12-expired".to_string(),
                open_timestamp: "2024-03-12T20:29:58.000000001Z".to_string(),
                close_timestamp: "2024-03-12T21:00:00Z".to_string(),
            },
        ];
        let context = build_reference_projection_context(&mapping, &timeline, &sessions)
            .expect("as-of source reuse context");
        let mut observer = ProjectionOperationCounts::default();
        let mut raw_rows = reference_rows();
        raw_rows
            .replace(
                "available_timestamp",
                timestamp_column(
                    "available_timestamp",
                    &[
                        first_available,
                        parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                        second_available,
                    ],
                ),
            )
            .expect("replace synthetic source availability");
        let projected = build_reference_frame_from_context_with_observer(
            &raw_rows,
            &reference,
            &context,
            &mut observer,
        )
        .expect("as-of source reuse projection");
        assert_eq!(
            optional_string_values(&projected, "source_row_id").unwrap(),
            vec![
                Some("kospi-1".to_string()),
                Some("kospi-3".to_string()),
                Some("kospi-3".to_string()),
                None,
            ]
        );
        assert_eq!(
            projected
                .column("reference_market_direction")
                .unwrap()
                .f64()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(-1.0), Some(1.0), Some(1.0), None]
        );
        assert_eq!(
            bool_values(&projected, "reference_market_direction__eligible").unwrap(),
            vec![true, true, true, false]
        );
        assert_eq!(observer.mapping_rows_consumed, 4);
        assert_eq!(observer.destination_rows_touched, 3);

        let cold_seed = EvaluationSeedContext {
            mode: EvaluationStartModeV1::ColdStart,
            history_start: "2024-03-08".to_string(),
            scoring_start: "2024-03-11".to_string(),
            scoring_end: "2024-03-12-expired".to_string(),
            computation_start: "2024-03-11".to_string(),
        };
        let sma3_spec = ComputedFieldSpec {
            name: "reference_sma3".to_string(),
            op: "indicator.sma".to_string(),
            source: Some(reference.feature_id.clone()),
            period: Some(3),
            evaluation_domain: Some(
                crate::computed_fields::ComputedFieldEvaluationDomain::ReferenceStream {
                    feature_id: reference.feature_id.clone(),
                },
            ),
            ..ComputedFieldSpec::default()
        };
        let mut cold_observer = ProjectionOperationCounts::default();
        let mut cold_frames = build_reference_frames_from_context_with_observer(
            &raw_rows,
            &reference,
            &context,
            &[sma3_spec],
            Some(&cold_seed),
            &mut cold_observer,
        )
        .expect("cold as-of source reuse projection");
        let cold_projected = cold_frames
            .remove(&reference.feature_id)
            .expect("cold projected source frame");
        let cold_sma3 = cold_frames
            .remove("reference_sma3")
            .expect("cold source SMA3 frame");
        assert_eq!(
            optional_string_values(&cold_projected, "source_row_id").unwrap(),
            vec![
                Some("kospi-1".to_string()),
                Some("kospi-3".to_string()),
                Some("kospi-3".to_string()),
                None,
            ]
        );
        assert_eq!(
            optional_string_values(&cold_projected, "event_timestamp").unwrap(),
            vec![
                Some("2024-03-08T06:30:00Z".to_string()),
                Some("2024-03-11T13:29:59Z".to_string()),
                Some("2024-03-11T13:29:59Z".to_string()),
                None,
            ]
        );
        assert_eq!(
            optional_string_values(&cold_projected, "available_timestamp").unwrap(),
            vec![
                Some("2024-03-08T06:30:01Z".to_string()),
                Some("2024-03-11T13:29:59Z".to_string()),
                Some("2024-03-11T13:29:59Z".to_string()),
                None,
            ]
        );
        assert!(
            cold_sma3
                .column("reference_sma3")
                .unwrap()
                .f64()
                .unwrap()
                .iter()
                .all(|value| value.is_none_or(f64::is_nan)),
            "three destination carries of one cold-horizon source observation must not make SMA3 ready"
        );
        assert_eq!(cold_observer.destination_rows_touched, 3);
    }

    #[test]
    fn xm2a_asof_accepts_empty_sparse_mapping_before_first_source() {
        let mut reference = reference_stream();
        reference.feature_identity.alignment.policy_version =
            ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
        reference.feature_identity.alignment.session_relation =
            "latest_available_at_destination_cutoff".to_string();
        reference.feature_identity.alignment.carry_policy = "bounded_by_max_age".to_string();
        let empty_mapping = ArrowTable::new(
            0,
            vec![
                ArrowColumn::from_values("feature_id", Vec::<&str>::new()),
                ArrowColumn::from_values("source_row_id", Vec::<&str>::new()),
                ArrowColumn::from_values("source_session_label", Vec::<&str>::new()),
                ArrowColumn::from_values(
                    "destination_session_label",
                    Vec::<Option<&str>>::new(),
                ),
                optional_timestamp_column("order_cutoff_timestamp", &[]),
                optional_timestamp_column("destination_open_timestamp", &[]),
                timestamp_column("selected_event_timestamp", &[]),
                timestamp_column("selected_available_timestamp", &[]),
                ArrowColumn::from_values("eligible", Vec::<bool>::new()),
                ArrowColumn::from_values("reason", Vec::<&str>::new()),
            ],
        )
        .expect("empty sparse mapping frame");
        let timeline = ArrowTable::new(
            1,
            vec![
                ArrowColumn::from_values("Time", vec!["2024-03-01T14:30:00Z"]),
                ArrowColumn::from_values("session_label", vec!["2024-03-01"]),
            ],
        )
        .expect("before-first timeline");
        let sessions = vec![MarketDataSessionWindowV2 {
            session_label: "2024-03-01".to_string(),
            open_timestamp: "2024-03-01T14:30:00Z".to_string(),
            close_timestamp: "2024-03-01T21:00:00Z".to_string(),
        }];
        let projected = build_reference_frame(
            &reference_rows(),
            &empty_mapping,
            &reference,
            &timeline,
            &sessions,
        )
        .expect("all-before-first sparse mapping is valid");
        assert_eq!(
            bool_values(&projected, "reference_market_direction__eligible").unwrap(),
            vec![false]
        );
        assert_eq!(
            optional_string_values(&projected, "source_row_id").unwrap(),
            vec![None]
        );
    }

    #[test]
    fn xm2a_asof_rejects_deleted_mapping_for_a_destination_with_a_candidate() {
        let mut reference = reference_stream();
        reference.feature_identity.alignment.policy_version =
            ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
        reference.feature_identity.alignment.session_relation =
            "latest_available_at_destination_cutoff".to_string();
        reference.feature_identity.alignment.carry_policy = "bounded_by_max_age".to_string();
        let missing_mapping = eligibility_rows().slice(0, 1);
        let error = build_reference_frame(
            &reference_rows(),
            &missing_mapping,
            &reference,
            &reference_execution_timeline(),
            &reference_destination_sessions(),
        )
        .expect_err("deleted as-of destination mapping must fail closed");
        assert!(error.contains("missing destination"));

        let mut wrong_source_session = eligibility_rows().slice(0, 1);
        wrong_source_session
            .with_column(ArrowColumn::from_values("source_session_label", vec!["2024-03-09"]))
            .expect("tamper source session label");
        let error = build_reference_frame(
            &reference_rows(),
            &wrong_source_session,
            &reference,
            &reference_execution_timeline(),
            &reference_destination_sessions(),
        )
        .expect_err("tampered as-of source session label must fail closed");
        assert!(error.contains("deterministic raw row"));

        let duplicate_destination = eligibility_rows().slice(0, 1);
        let duplicate_destination = duplicate_destination
            .vstack(&duplicate_destination)
            .expect("duplicate as-of destination mapping");
        let error = build_reference_frame(
            &reference_rows(),
            &duplicate_destination,
            &reference,
            &reference_execution_timeline(),
            &reference_destination_sessions(),
        )
        .expect_err("duplicate as-of destination mapping must fail closed");
        assert!(error.contains("duplicate destinations"));

        let mut orphan_destination = eligibility_rows().slice(0, 1);
        orphan_destination
            .with_column(
                ArrowColumn::from_values("destination_session_label", vec![Some("2024-03-12")]),
            )
            .expect("tamper orphan destination label");
        let error = build_reference_frame(
            &reference_rows(),
            &orphan_destination,
            &reference,
            &reference_execution_timeline(),
            &reference_destination_sessions(),
        )
        .expect_err("orphan as-of destination mapping must fail closed");
        assert!(error.contains("destination session"));
    }
}
fn xm2c_runtime_coverage(
    manifest: &MarketDataBundleV3,
    calendar_id: &str,
    timezone: &str,
    first: Option<&str>,
    last: Option<&str>,
) -> StreamRequestCoverageV1 {
    let calendar = manifest.calendars.get(calendar_id).expect("calendar");
    let mut window = WindowIdentityV1 {
        kind: WindowIdentityKindV1::SessionDate,
        start: "2024-03-01".to_string(),
        end_exclusive: "2024-07-06".to_string(),
        boundary: WindowIdentityBoundaryV1::LeftClosedRightOpen,
        calendar_id: calendar_id.to_string(),
        timezone: timezone.to_string(),
        calendar_rules_version: calendar.rules_version.clone(),
        calendar_logical_rows_hash: calendar.logical_rows_hash.clone(),
        identity_hash: String::new(),
    };
    window.identity_hash = window.computed_identity_hash().expect("window hash");
    let table = manifest
        .tables
        .session_windows
        .get(&calendar.session_window_table)
        .expect("session table");
    let mut materialized = MaterializedCoverageV1 {
        coverage_kind: "session_windows".to_string(),
        calendar_identity: CalendarIdentityV1 {
            calendar_id: calendar_id.to_string(),
            timezone: timezone.to_string(),
            calendar_rules_version: calendar.rules_version.clone(),
            logical_rows_hash: calendar.logical_rows_hash.clone(),
        },
        requested_window_identity_hash: window.identity_hash.clone(),
        session_window_table: calendar.session_window_table.clone(),
        session_window_table_logical_hash: table.logical_rows_hash.clone(),
        first_session_label: first.map(str::to_string),
        last_session_label: last.map(str::to_string),
        session_count: table.row_count as u64,
        row_count: table.row_count as u64,
        coverage_identity_hash: String::new(),
    };
    materialized.coverage_identity_hash = materialized
        .computed_identity_hash()
        .expect("coverage hash");
    StreamRequestCoverageV1 {
        declared_request_window: window,
        materialized_coverage: Some(materialized),
    }
}

#[test]
fn xm2c_runtime_accepts_independent_sealed_coverage_and_rejects_tamper() {
    let mut manifest: MarketDataBundleV3 =
        serde_json::from_str(XM2A_MANIFEST_FIXTURE).expect("v3 manifest");
    let mut request = xm2a_asof_request(&manifest);
    let execution = xm2c_runtime_coverage(
        &manifest,
        "XNYS",
        "America/New_York",
        Some("2024-03-08"),
        Some("2024-07-05"),
    );
    let reference = xm2c_runtime_coverage(
        &manifest,
        "XKRX",
        "Asia/Seoul",
        Some("2024-03-08"),
        Some("2024-07-05"),
    );
    request.data_requirements.request_coverage = Some(RequestCoverageContractV1 {
        contract_version: "xm2c-1".to_string(),
        execution: execution.clone(),
        references: BTreeMap::from([(
            "reference_market_direction".to_string(),
            reference.clone(),
        )]),
    });
    manifest.request_coverage_contract_version = Some("xm2c-1".to_string());
    manifest.execution_stream.request_coverage =
        Some(serde_json::to_value(&execution).expect("execution coverage"));
    manifest.reference_streams[0].request_coverage =
        Some(serde_json::to_value(&reference).expect("reference coverage"));
    validate_runtime_request_coverage(&request, &manifest).expect("coverage is contained");
    assert_ne!(execution, reference);

    let mut tampered = manifest.clone();
    let value = tampered.reference_streams[0]
        .request_coverage
        .as_mut()
        .expect("reference coverage");
    value["declared_request_window"]["calendar_id"] = json!("XNYS");
    assert!(validate_runtime_request_coverage(&request, &tampered).is_err());
}
#[test]
fn xm2c_runtime_requires_materialized_coverage_and_preserves_legacy() {
    let legacy_manifest: MarketDataBundleV3 =
        serde_json::from_str(XM2A_MANIFEST_FIXTURE).expect("legacy manifest");
    let legacy_request = xm2a_asof_request(&legacy_manifest);
    validate_runtime_request_coverage(&legacy_request, &legacy_manifest)
        .expect("legacy request remains compatible");

    let mut manifest = legacy_manifest.clone();
    manifest
        .tables
        .session_windows
        .get_mut("XKRX")
        .unwrap()
        .row_count = 0;
    let execution = xm2c_runtime_coverage(
        &manifest,
        "XNYS",
        "America/New_York",
        Some("2024-03-08"),
        Some("2024-07-05"),
    );
    let reference = xm2c_runtime_coverage(&manifest, "XKRX", "Asia/Seoul", None, None);
    let mut request = xm2a_asof_request(&manifest);
    request.data_requirements.request_coverage = Some(RequestCoverageContractV1 {
        contract_version: "xm2c-1".to_string(),
        execution: execution.clone(),
        references: BTreeMap::from([(
            "reference_market_direction".to_string(),
            reference.clone(),
        )]),
    });
    manifest.request_coverage_contract_version = Some("xm2c-1".to_string());
    manifest.execution_stream.request_coverage =
        Some(serde_json::to_value(&execution).expect("execution coverage"));
    manifest.reference_streams[0].request_coverage =
        Some(serde_json::to_value(&reference).expect("reference coverage"));
    validate_runtime_request_coverage(&request, &manifest)
        .expect("explicit all-closed zero remains valid");

    manifest.reference_streams[0]
        .request_coverage
        .as_mut()
        .unwrap()["materialized_coverage"] = Value::Null;
    let error = validate_runtime_request_coverage(&request, &manifest).unwrap_err();
    assert!(error.contains("coverage") || error.contains("invalid"));
}

#[test]
fn unmasked_source_computation_reuses_input_buffer() {
    let context = ReferenceProjectionContext {
        source_sessions: HashMap::new(),
        spill_storage: None,
        execution_times: ArrowColumn::from_values("Time", Vec::<String>::new()),
        first_execution_session: None,
        destination_row_indices: DestinationSessionIndex {
            rows_by_session: HashMap::new(),
            indexed_row_count: 0,
        },
        sessions: HashMap::new(),
        mappings_by_feature: HashMap::new(),
    };
    let seed = EvaluationSeedContext {
        mode: EvaluationStartModeV1::Prehistory,
        history_start: "2024-01-01".to_string(),
        scoring_start: "2024-01-02".to_string(),
        scoring_end: "2024-01-03".to_string(),
        computation_start: "2024-01-01".to_string(),
    };
    let input = vec![10.0, 20.0, 30.0];
    let backed = StoredField::new(NumericHistory::from_slice(&input).unwrap());
    let available = ArrowColumn::from_values("available", [1_i64, 2, 3]);
    for seed in [None, Some(&seed)] {
        let retained =
            backed_source_domain_values(&backed, available.i64().unwrap(), &context, seed)
                .unwrap();
        assert!(Arc::ptr_eq(&retained.0, &backed.0));
        let values =
            source_domain_computation_values(&input, available.i64().unwrap(), &context, seed)
                .expect("unmasked computation");
        assert_eq!(&values[..], &input[..]);
        assert_eq!(
            values.as_ptr(),
            input.as_ptr(),
            "unmasked source computation must not duplicate the source buffer"
        );
    }
}

#[test]
fn materialized_plan_spills_have_separate_lifetimes_and_shared_clone_cleanup() {
    let ingress = xm2a_raw_ingress();
    let (_output, sealed, root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
    let request = xm2a_asof_request_with_sma2(&sealed);
    let mut counts = RuntimeMarketDataOperationCounts::default();
    let mut base = RuntimeMarketDataBundle::from_v3_base_with_counts(
        &request,
        &sealed,
        &root.to_string_lossy(),
        &mut counts,
    )
    .unwrap();
    let state = Arc::make_mut(base.reference_materialization.as_mut().unwrap());
    Arc::make_mut(&mut state.projection_context).spill_storage =
        Some(Arc::new(ReplaySpillStorage::new().unwrap()));
    let first = base
        .materialize_source_domain_fields_with_counts(&request, None, &mut counts)
        .unwrap();
    let second = base
        .materialize_source_domain_fields_with_counts(&request, None, &mut counts)
        .unwrap();
    let first_path = first
        ._reference_spill_lease
        .as_ref()
        .unwrap()
        .directory_path();
    let second_path = second
        ._reference_spill_lease
        .as_ref()
        .unwrap()
        .directory_path();
    assert_ne!(first_path, second_path);
    let clone = first.clone();
    drop(first);
    assert!(first_path.exists());
    drop(clone);
    assert!(!first_path.exists());
    assert!(second_path.exists());
    assert_eq!(second.tables["reference_sma2"].row_count, base.row_count);
    drop(second);
    assert!(!second_path.exists());
}

#[test]
fn cold_source_seed_masks_only_pre_horizon_available_observations() {
    let scoring_start = "2024-01-02";
    let context = ReferenceProjectionContext {
        source_sessions: HashMap::new(),
        spill_storage: None,
        execution_times: ArrowColumn::from_values(
            "Time",
            vec!["2024-01-02T21:00:00Z", "2024-01-03T21:00:00Z"],
        ),
        first_execution_session: Some(scoring_start.to_string()),
        destination_row_indices: DestinationSessionIndex {
            rows_by_session: HashMap::new(),
            indexed_row_count: 2,
        },
        sessions: HashMap::from([(
            scoring_start.to_string(),
            MarketDataSessionWindowV2 {
                session_label: scoring_start.to_string(),
                open_timestamp: "2024-01-02T14:30:00Z".to_string(),
                close_timestamp: "2024-01-02T21:00:00Z".to_string(),
            },
        )]),
        mappings_by_feature: HashMap::new(),
    };
    let seed = EvaluationSeedContext {
        mode: EvaluationStartModeV1::ColdStart,
        history_start: "2024-01-01".to_string(),
        scoring_start: scoring_start.to_string(),
        scoring_end: "2024-01-03".to_string(),
        computation_start: scoring_start.to_string(),
    };
    let input = [10.0, 20.0, 30.0];
    let values = source_domain_computation_values(
        &input,
        ArrowColumn::from_values(
            "available",
            [
                parse_utc_nanos("2024-01-01T21:00:00Z").unwrap(),
                parse_utc_nanos("2024-01-02T14:30:00Z").unwrap(),
                parse_utc_nanos("2024-01-03T14:30:00Z").unwrap(),
            ],
        )
        .i64()
        .unwrap(),
        &context,
        Some(&seed),
    )
    .expect("cold source seed view");
    assert!(values[0].is_nan());
    assert_eq!(values[1..], [20.0, 30.0]);
    let available = ArrowColumn::from_values(
        "available",
        [
            parse_utc_nanos("2024-01-01T21:00:00Z").unwrap(),
            parse_utc_nanos("2024-01-02T14:30:00Z").unwrap(),
            parse_utc_nanos("2024-01-03T14:30:00Z").unwrap(),
        ],
    );
    let backed = StoredField::new(NumericHistory::from_slice(&input).unwrap());
    let actual =
        backed_source_domain_values(&backed, available.i64().unwrap(), &context, Some(&seed))
            .unwrap();
    assert_eq!(
        actual
            .iter()
            .map(|value| value.to_bits())
            .collect::<Vec<_>>(),
        values
            .iter()
            .map(|value| value.to_bits())
            .collect::<Vec<_>>()
    );
}

#[test]
fn prehistory_source_seed_preserves_all_permitted_observations() {
    let context = ReferenceProjectionContext {
        source_sessions: HashMap::new(),
        spill_storage: None,
        execution_times: ArrowColumn::from_values("Time", Vec::<String>::new()),
        first_execution_session: Some("2024-01-02".to_string()),
        destination_row_indices: DestinationSessionIndex {
            rows_by_session: HashMap::new(),
            indexed_row_count: 0,
        },
        sessions: HashMap::new(),
        mappings_by_feature: HashMap::new(),
    };
    let seed = EvaluationSeedContext {
        mode: EvaluationStartModeV1::Prehistory,
        history_start: "2024-01-01".to_string(),
        scoring_start: "2024-01-02".to_string(),
        scoring_end: "2024-01-03".to_string(),
        computation_start: "2024-01-01".to_string(),
    };
    let input = [10.0, 20.0];
    let values = source_domain_computation_values(
        &input,
        ArrowColumn::from_values(
            "available",
            [
                parse_utc_nanos("2024-01-01T21:00:00Z").unwrap(),
                parse_utc_nanos("2024-01-02T14:30:00Z").unwrap(),
            ],
        )
        .i64()
        .unwrap(),
        &context,
        Some(&seed),
    )
    .expect("prehistory source seed view");
    assert_eq!(&values[..], &[10.0, 20.0]);
}

#[test]
fn f2d4a_real_v3_single_internal_gap_blocks_before_runtime_accounting() {
    let ingress = xm2a_raw_ingress();
    xm2d_write_five_destination_ingress(&ingress);
    let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
    let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
    xm2a_set_reference_available_times(
        &ingress,
        &[
            first_open - 1_000_000_000,
            second_open + 1_000_000_000,
            parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
            parse_utc_nanos("2024-07-04T06:30:01Z").expect("fourth available"),
            parse_utc_nanos("2024-07-05T06:30:01Z").expect("fifth available"),
        ],
    );
    let mut manifest = xm2a_asof_manifest();
    manifest.tables.execution_rows.row_count = 5;
    manifest
        .tables
        .session_windows
        .get_mut("XNYS")
        .expect("F2D4A XNYS session table")
        .row_count = 5;
    xm2a_use_explicit_reference_availability(&mut manifest);
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].availability_identity,
        "P1D",
    );
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].feature_identity.availability,
        "P1D",
    );
    let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
    let mut request = xm2a_asof_request_with_sma2(&sealed);
    xm2d_add_fixture_selection_specs(&mut request);
    request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
    request.request_hash = request.computed_hash().expect("F2D4A request hash");
    let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: sealed.clone(),
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("required internal projection gap must block actual V3 execution");
    let text = error.to_string();
    assert!(text.contains("projection_required_internal_gap"), "{text}");
    assert!(text.contains("reference_market_direction"), "{text}");
}

#[test]
fn f2d4a_real_v3_single_all_usable_unknown_expectations_attaches_diagnostic() {
    let ingress = xm2a_raw_ingress();
    let (output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
    let mut request = xm2a_asof_request(&sealed);
    xm2d_add_fixture_selection_specs(&mut request);
    request.request_hash = request.computed_hash().expect("F2D4A control request hash");
    let reference_ids = sealed
        .reference_streams
        .iter()
        .map(|stream| stream.feature_id.clone())
        .collect();
    let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
        &request,
        &reference_ids,
        &sealed.bundle_id,
        &sealed.seal.content_hash,
    )
    .expect("F2D4A no-reference role analysis");
    assert!(roles.required_reference_ids.is_empty());
    assert_eq!(
        roles.comparison_only_reference_ids,
        vec!["reference_market_direction"]
    );
    assert!(roles.reasons.iter().any(|reason| {
        reason.role == "comparison_only" && reason.target == "reference_market_direction"
    }));
    assert!(!roles
        .reasons
        .iter()
        .any(|reason| reason.role == "required_reference"));
    let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: sealed.clone(),
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some("f2d4a-all-usable".to_string()),
    })
    .expect("all-usable unknown expectation must not block V3 execution");
    let diagnostic = result
        .get("results")
        .and_then(Value::as_array)
        .and_then(|results| results.first())
        .and_then(|candidate| candidate.get("projection_admission"))
        .expect("successful result must carry projection admission diagnostic");
    assert_eq!(diagnostic["schema_version"], "projection_admission.v1");
    assert_eq!(
        diagnostic["strict_coverage_status"],
        "unverified_expectations"
    );
    let unresolved = diagnostic["unresolved_expectation_ids"]
        .as_array()
        .expect("unresolved expectation ids must be an array")
        .iter()
        .map(|value| {
            value
                .as_str()
                .expect("unresolved id must be a string")
                .to_string()
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        unresolved,
        std::collections::BTreeSet::from([
            "execution_1d:2024-03-08".to_string(),
            "execution_1d:2024-03-11".to_string(),
            "execution_1d:2024-07-03".to_string(),
            "execution_1d:2024-07-05".to_string(),
        ])
    );
    assert!(unresolved
        .iter()
        .all(|id| !id.starts_with("reference_market_direction:")));
}

#[test]
fn f2d4a_real_v3_single_required_reference_unknown_expectations_attaches_diagnostic() {
    let ingress = xm2a_raw_ingress();
    let (output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
    let mut request = xm2a_asof_request_with_sma2(&sealed);
    xm2d_add_fixture_selection_specs(&mut request);
    request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
    request.request_hash = request
        .computed_hash()
        .expect("F2D4A required-reference request hash");
    let reference_ids = sealed
        .reference_streams
        .iter()
        .map(|stream| stream.feature_id.clone())
        .collect();
    let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
        &request,
        &reference_ids,
        &sealed.bundle_id,
        &sealed.seal.content_hash,
    )
    .expect("F2D4A required-reference role analysis");
    assert_eq!(
        roles.required_reference_ids,
        vec!["reference_market_direction"]
    );
    assert!(roles.comparison_only_reference_ids.is_empty());
    assert!(roles.reasons.iter().any(|reason| {
        reason.role == "required_reference" && reason.target == "reference_market_direction"
    }));
    let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: sealed,
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some("f2d4a-required-reference".to_string()),
    })
    .expect("all-usable required reference must not block V3 execution");
    let diagnostic = result
        .get("results")
        .and_then(Value::as_array)
        .and_then(|results| results.first())
        .and_then(|candidate| candidate.get("projection_admission"))
        .expect("required-reference result must carry projection admission diagnostic");
    assert_eq!(diagnostic["schema_version"], "projection_admission.v1");
    assert_eq!(
        diagnostic["strict_coverage_status"],
        "unverified_expectations"
    );
    let unresolved = diagnostic["unresolved_expectation_ids"]
        .as_array()
        .expect("required-reference unresolved ids must be an array")
        .iter()
        .map(|value| {
            value
                .as_str()
                .expect("required-reference id must be a string")
                .to_string()
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        unresolved,
        std::collections::BTreeSet::from([
            "execution_1d:2024-03-08".to_string(),
            "execution_1d:2024-03-11".to_string(),
            "execution_1d:2024-07-03".to_string(),
            "execution_1d:2024-07-05".to_string(),
            "reference_market_direction:2024-03-08".to_string(),
            "reference_market_direction:2024-03-11".to_string(),
            "reference_market_direction:2024-07-03".to_string(),
            "reference_market_direction:2024-07-05".to_string(),
        ])
    );
}

#[test]
fn f2d4a_real_v3_batch_all_admissions_attach_candidate_specific_diagnostics() {
    let ingress = xm2a_raw_ingress();
    let (output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
    let mut no_reference = xm2a_asof_request(&sealed);
    xm2d_add_fixture_selection_specs(&mut no_reference);
    no_reference.request_id = "f2d4a-no-reference".to_string();
    no_reference.strategy.base_strategy_id = "f2d4a-no-reference".to_string();
    no_reference.strategy.strategy_id = "f2d4a-no-reference:single_backtest:fixed".to_string();
    no_reference.request_hash = no_reference
        .computed_hash()
        .expect("F2D4A no-reference batch request hash");
    let mut required_reference = xm2a_asof_request_with_sma2(&sealed);
    xm2d_add_fixture_selection_specs(&mut required_reference);
    required_reference.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
    required_reference.request_id = "f2d4a-required-reference".to_string();
    required_reference.strategy.base_strategy_id = "f2d4a-required-reference".to_string();
    required_reference.strategy.strategy_id =
        "f2d4a-required-reference:single_backtest:fixed".to_string();
    required_reference.request_hash = required_reference
        .computed_hash()
        .expect("F2D4A required-reference batch request hash");
    let requests = vec![no_reference.clone(), required_reference.clone()];
    let result = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
        candidate_artifact_run_ids: None,
        engine_requests: requests,
        market_data_bundle: sealed,
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some("f2d4a-batch".to_string()),
        result_materialization: ResultMaterializationV1::Full,
        workload_plan: None,
    })
    .expect("all valid real-v3 batch candidates must execute");
    assert_eq!(result["execution_mode"], "grouped");
    let candidates = result["result"]["results"]
        .as_array()
        .expect("grouped batch candidates");
    assert_eq!(candidates.len(), 2);
    let by_id = candidates
        .iter()
        .map(|candidate| {
            (
                candidate["candidate_id"].as_str().unwrap().to_string(),
                candidate,
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    let no_reference_id = "f2d4a-no-reference:single_backtest:fixed";
    let required_reference_id = "f2d4a-required-reference:single_backtest:fixed";
    let no_reference_diagnostic = by_id
        .get(no_reference_id)
        .and_then(|candidate| candidate.get("projection_admission"))
        .expect("no-reference candidate diagnostic");
    assert_eq!(
        no_reference_diagnostic["request_hash"],
        no_reference.request_hash
    );
    assert_eq!(
        no_reference_diagnostic["strict_coverage_status"],
        "unverified_expectations"
    );
    let required_reference_diagnostic = by_id
        .get(required_reference_id)
        .and_then(|candidate| candidate.get("projection_admission"))
        .expect("required-reference candidate diagnostic");
    assert_eq!(
        required_reference_diagnostic["request_hash"],
        required_reference.request_hash
    );
    assert_eq!(
        required_reference_diagnostic["strict_coverage_status"],
        "unverified_expectations"
    );
    let required_ids = required_reference_diagnostic["unresolved_expectation_ids"]
        .as_array()
        .expect("required-reference batch unresolved ids")
        .iter()
        .map(|value| value.as_str().unwrap().to_string())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(required_ids
        .iter()
        .any(|id| id.starts_with("reference_market_direction:")));
    assert!(result.get("source_domain_cache").is_some());
}

#[test]
fn f2d4b2_compatible_grid_executes_common_labels() {
    let ingress = xm2a_raw_ingress();
    xm2d_write_five_destination_ingress(&ingress);
    let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
    let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
    xm2a_set_reference_available_times(
        &ingress,
        &[
            first_open + 1_000_000_000,
            second_open - 1_000_000_000,
            parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
            parse_utc_nanos("2024-07-05T06:30:01Z").expect("fourth available"),
            parse_utc_nanos("2024-07-08T13:30:01Z").expect("fifth available"),
        ],
    );
    let mut manifest = xm2a_asof_manifest();
    manifest.tables.execution_rows.row_count = 5;
    manifest
        .tables
        .session_windows
        .get_mut("XNYS")
        .expect("F2D4B2 XNYS session table")
        .row_count = 5;
    xm2a_use_explicit_reference_availability(&mut manifest);
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].availability_identity,
        "P2D",
    );
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].feature_identity.availability,
        "P2D",
    );
    let (_seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
    let with_explicit_policy = |request: EngineRequestV2| {
        let mut value = serde_json::to_value(&request).expect("F2D4B2 request value");
        value["data_requirements"]["evaluation_policy"] = json!({
            "contract_version": "evaluation-policy.v1",
            "start_mode": "cold_start"
        });
        value["workflow"]["window"] = json!({
            "history_start": "2024-03-08",
            "start": "2024-03-08",
            "end": "2024-07-08"
        });
        let mut request: EngineRequestV2 =
            serde_json::from_value(value).expect("F2D4B2 explicit policy request");
        request.request_hash = request.computed_hash().expect("F2D4B2 request hash");
        request
    };
    let mut no_reference = xm2a_asof_request(&sealed);
    xm2d_add_fixture_selection_specs(&mut no_reference);
    no_reference.request_id = "f2d4b2-no-reference".to_string();
    no_reference.strategy.base_strategy_id = "f2d4b2-no-reference".to_string();
    no_reference.strategy.strategy_id = "f2d4b2-no-reference:single_backtest:fixed".to_string();
    no_reference = with_explicit_policy(no_reference);
    let mut required_reference = xm2a_asof_request_with_sma2(&sealed);
    xm2d_add_fixture_selection_specs(&mut required_reference);
    required_reference.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
    required_reference.request_id = "f2d4b2-required-reference".to_string();
    required_reference.strategy.base_strategy_id = "f2d4b2-required-reference".to_string();
    required_reference.strategy.strategy_id =
        "f2d4b2-required-reference:single_backtest:fixed".to_string();
    required_reference = with_explicit_policy(required_reference);
    let result = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
        candidate_artifact_run_ids: None,
        engine_requests: vec![no_reference.clone(), required_reference.clone()],
        market_data_bundle: sealed.clone(),
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
        workload_plan: None,
    })
    .expect("B2 compatible candidates should execute on one common grid");
    assert_eq!(result["execution_mode"], "grouped");
    let candidates = result["result"]["results"]
        .as_array()
        .expect("B2 grouped candidates");
    assert_eq!(candidates.len(), 2);
    for candidate in candidates {
        assert_eq!(
            candidate["summary"]["events"]
                .as_array()
                .expect("B2 candidate events")
                .iter()
                .map(|row| row["date"].as_str().expect("B2 event date"))
                .collect::<Vec<_>>(),
            vec!["2024-03-11", "2024-07-03", "2024-07-05"]
        );
        assert!(candidate.get("effective_scoring_context.v1").is_some());
    }
    let context_by_id = candidates
        .iter()
        .map(|candidate| {
            (
                candidate["candidate_id"].as_str().expect("B2 candidate id"),
                &candidate["effective_scoring_context.v1"],
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        context_by_id["f2d4b2-no-reference:single_backtest:fixed"]["request_hash"],
        no_reference.request_hash
    );
    assert_eq!(
        context_by_id["f2d4b2-required-reference:single_backtest:fixed"]["request_hash"],
        required_reference.request_hash
    );
    let no_reference_context = context_by_id["f2d4b2-no-reference:single_backtest:fixed"];
    let required_reference_context =
        context_by_id["f2d4b2-required-reference:single_backtest:fixed"];
    for context in [no_reference_context, required_reference_context] {
        assert_eq!(context["common_effective_score_start"], "2024-03-11");
        assert_eq!(context["common_effective_score_end"], "2024-07-05");
        assert_eq!(context["effective_score_start"], "2024-03-11");
        assert_eq!(context["effective_score_end"], "2024-07-05");
        assert_eq!(
            context["batch_plan_hash"],
            no_reference_context["batch_plan_hash"]
        );
    }
    assert_eq!(
        no_reference_context["candidate_proposed_score_start"],
        "2024-03-08"
    );
    assert_eq!(
        no_reference_context["candidate_proposed_score_end"],
        "2024-07-08"
    );
    assert_eq!(
        required_reference_context["candidate_proposed_score_start"],
        "2024-03-11"
    );
    assert_eq!(
        required_reference_context["candidate_proposed_score_end"],
        "2024-07-05"
    );
    assert_eq!(result["source_domain_cache"]["unique_plan_count"], 2);
    for candidate in candidates {
        assert_eq!(
            candidate["projection_admission"]["strict_coverage_status"],
            "unverified_expectations"
        );
    }
    let reverse_result = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
        candidate_artifact_run_ids: None,
        engine_requests: vec![required_reference.clone(), no_reference.clone()],
        market_data_bundle: sealed.clone(),
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
        workload_plan: None,
    })
    .expect("B2 reverse input order should execute");
    let reverse_candidates = reverse_result["result"]["results"]
        .as_array()
        .expect("B2 reverse candidates")
        .iter()
        .map(|candidate| {
            (
                candidate["candidate_id"].as_str().expect("B2 reverse id"),
                candidate,
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    for candidate_id in [
        "f2d4b2-no-reference:single_backtest:fixed",
        "f2d4b2-required-reference:single_backtest:fixed",
    ] {
        assert_eq!(
            reverse_candidates[candidate_id]["summary"]["events"],
            context_by_id[candidate_id]
                .as_object()
                .and_then(|_| {
                    candidates
                        .iter()
                        .find(|candidate| candidate["candidate_id"] == candidate_id)
                })
                .expect("B2 forward candidate")["summary"]["events"]
        );
        assert_eq!(
            reverse_candidates[candidate_id]["effective_scoring_context.v1"]["batch_plan_hash"],
            no_reference_context["batch_plan_hash"]
        );
    }
    let mut prehistory_no_reference_value =
        serde_json::to_value(&no_reference).expect("B2 prehistory no-reference value");
    prehistory_no_reference_value["data_requirements"]["evaluation_policy"]["start_mode"] =
        json!("prehistory");
    prehistory_no_reference_value["workflow"]["window"]["history_start"] = json!("2024-03-08");
    prehistory_no_reference_value["strategy"]["decision_plan"]["computed_fields"] = json!([]);
    prehistory_no_reference_value["strategy"]["decision_plan"]["selection"]["rank_by"] =
        json!("close");
    prehistory_no_reference_value["strategy"]["decision_plan"]["selection"]["eligible"] =
        json!({"field": "close", "op": "gt", "right": 0.0});
    let mut prehistory_no_reference: EngineRequestV2 =
        serde_json::from_value(prehistory_no_reference_value)
            .expect("B2 prehistory no-reference request");
    prehistory_no_reference.request_hash = prehistory_no_reference
        .computed_hash()
        .expect("B2 prehistory no-reference hash");
    let mut prehistory_required_value =
        serde_json::to_value(&required_reference).expect("B2 prehistory required value");
    prehistory_required_value["data_requirements"]["evaluation_policy"]["start_mode"] =
        json!("prehistory");
    prehistory_required_value["workflow"]["window"]["history_start"] = json!("2024-03-01");
    prehistory_required_value["strategy"]["decision_plan"]["computed_fields"] = json!([]);
    prehistory_required_value["strategy"]["decision_plan"]["selection"]["rank_by"] =
        json!("close");
    prehistory_required_value["strategy"]["decision_plan"]["selection"]["eligible"] =
        json!({"field": "close", "op": "gt", "right": 0.0});
    let mut prehistory_required: EngineRequestV2 =
        serde_json::from_value(prehistory_required_value)
            .expect("B2 prehistory required request");
    prehistory_required.request_hash = prehistory_required
        .computed_hash()
        .expect("B2 prehistory required hash");
    let prehistory_result =
        execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
        candidate_artifact_run_ids: None,
            engine_requests: vec![prehistory_no_reference.clone(), prehistory_required.clone()],
            market_data_bundle: sealed.clone(),
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
            result_materialization: ResultMaterializationV1::Full,
            workload_plan: None,
        })
        .expect("B2 prehistory candidates should execute on one common grid");
    let prehistory_candidates = prehistory_result["result"]["results"]
        .as_array()
        .expect("B2 prehistory candidates");
    assert_eq!(prehistory_candidates.len(), 2);
    for candidate in prehistory_candidates {
        assert_eq!(
            candidate["effective_scoring_context.v1"]["mode"],
            "prehistory"
        );
        assert_eq!(
            candidate["effective_scoring_context.v1"]["effective_score_start"],
            "2024-03-08"
        );
        assert_eq!(
            candidate["effective_scoring_context.v1"]["effective_score_end"],
            "2024-07-08"
        );
        assert_eq!(
            candidate["summary"]["events"]
                .as_array()
                .expect("B2 prehistory events")
                .iter()
                .map(|row| row["date"].as_str().expect("B2 prehistory date"))
                .collect::<Vec<_>>(),
            vec![
                "2024-03-08",
                "2024-03-11",
                "2024-07-03",
                "2024-07-05",
                "2024-07-08",
            ]
        );
    }
    let prehistory_contexts = prehistory_candidates
        .iter()
        .map(|candidate| {
            (
                candidate["candidate_id"]
                    .as_str()
                    .expect("B2 prehistory id"),
                &candidate["effective_scoring_context.v1"],
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        prehistory_contexts["f2d4b2-no-reference:single_backtest:fixed"]["history_start"],
        "2024-03-08"
    );
    assert_eq!(
        prehistory_contexts["f2d4b2-required-reference:single_backtest:fixed"]["history_start"],
        "2024-03-01"
    );
    assert_ne!(
        prehistory_contexts["f2d4b2-no-reference:single_backtest:fixed"]["request_hash"],
        no_reference_context["request_hash"]
    );
    assert_eq!(
        prehistory_result["source_domain_cache"]["unique_plan_count"],
        2
    );

    let mixed_result = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
        candidate_artifact_run_ids: None,
        engine_requests: vec![no_reference.clone(), prehistory_required],
        market_data_bundle: sealed.clone(),
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
        workload_plan: None,
    })
    .expect("B2 mixed cold/prehistory candidates should share one common grid");
    let mixed_candidates = mixed_result["result"]["results"]
        .as_array()
        .expect("B2 mixed candidates");
    assert_eq!(mixed_candidates.len(), 2);
    let mixed_contexts = mixed_candidates
        .iter()
        .map(|candidate| {
            (
                candidate["candidate_id"].as_str().expect("B2 mixed id"),
                json!([
                    candidate["effective_scoring_context.v1"].clone(),
                    candidate["summary"]["events"].clone()
                ]),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    let mixed_cold = &mixed_contexts["f2d4b2-no-reference:single_backtest:fixed"];
    let mixed_prehistory = &mixed_contexts["f2d4b2-required-reference:single_backtest:fixed"];
    for candidate in mixed_contexts.values() {
        assert_eq!(
            candidate[1]
                .as_array()
                .expect("B2 mixed events")
                .iter()
                .map(|row| row["date"].as_str().expect("B2 mixed date"))
                .collect::<Vec<_>>(),
            vec![
                "2024-03-08",
                "2024-03-11",
                "2024-07-03",
                "2024-07-05",
                "2024-07-08",
            ]
        );
        assert_eq!(candidate[0]["common_effective_score_start"], "2024-03-08");
        assert_eq!(candidate[0]["common_effective_score_end"], "2024-07-08");
    }
    assert_eq!(mixed_cold[0]["mode"], "cold_start");
    assert_eq!(mixed_prehistory[0]["mode"], "prehistory");
    assert_eq!(
        mixed_cold[0]["batch_plan_hash"],
        mixed_prehistory[0]["batch_plan_hash"]
    );
    assert_eq!(mixed_result["source_domain_cache"]["unique_plan_count"], 2);

    let mut same_role_cold_value =
        serde_json::to_value(&prehistory_no_reference).expect("B2 same-role cold value");
    same_role_cold_value["data_requirements"]["evaluation_policy"]["start_mode"] =
        json!("cold_start");
    same_role_cold_value["workflow"]["window"]["history_start"] = json!("2024-03-08");
    let mut same_role_cold: EngineRequestV2 =
        serde_json::from_value(same_role_cold_value).expect("B2 same-role cold request");
    same_role_cold.request_hash = same_role_cold
        .computed_hash()
        .expect("B2 same-role cold hash");
    same_role_cold.request_id = "f2d4b2-same-role-cold".to_string();
    same_role_cold.strategy.base_strategy_id = "f2d4b2-same-role-cold".to_string();
    same_role_cold.strategy.strategy_id =
        "f2d4b2-same-role-cold:single_backtest:fixed".to_string();
    same_role_cold.request_hash = same_role_cold
        .computed_hash()
        .expect("B2 same-role cold renamed hash");
    prehistory_no_reference.request_id = "f2d4b2-same-role-prehistory".to_string();
    prehistory_no_reference.strategy.base_strategy_id =
        "f2d4b2-same-role-prehistory".to_string();
    prehistory_no_reference.strategy.strategy_id =
        "f2d4b2-same-role-prehistory:single_backtest:fixed".to_string();
    prehistory_no_reference.request_hash = prehistory_no_reference
        .computed_hash()
        .expect("B2 same-role prehistory renamed hash");
    let same_role_result =
        execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
        candidate_artifact_run_ids: None,
            engine_requests: vec![same_role_cold, prehistory_no_reference],
            market_data_bundle: sealed,
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
            result_materialization: ResultMaterializationV1::Full,
            workload_plan: None,
        })
        .expect("B2 same-role cold/prehistory candidates should share one common grid");
    let same_role_candidates = same_role_result["result"]["results"]
        .as_array()
        .expect("B2 same-role candidates");
    assert_eq!(same_role_candidates.len(), 2);
    let same_role_plan_hashes = same_role_candidates
        .iter()
        .map(|candidate| candidate["effective_scoring_context.v1"]["batch_plan_hash"].clone())
        .collect::<Vec<_>>();
    assert_eq!(same_role_plan_hashes[0], same_role_plan_hashes[1]);
    for candidate in same_role_candidates {
        assert_eq!(
            candidate["summary"]["events"]
                .as_array()
                .expect("B2 same-role events")
                .iter()
                .map(|row| row["date"].as_str().expect("B2 same-role date"))
                .collect::<Vec<_>>(),
            vec![
                "2024-03-08",
                "2024-03-11",
                "2024-07-03",
                "2024-07-05",
                "2024-07-08",
            ]
        );
    }
}

#[test]
fn f2d4a_real_v3_single_empty_required_overlap_rejects_before_accounting() {
    let ingress = xm2a_raw_ingress();
    let output = tempfile::tempdir().expect("F2D4A empty output");
    let mut manifest = xm2a_asof_manifest();
    xm2a_use_explicit_reference_availability(&mut manifest);
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].availability_identity,
        "PT1S",
    );
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].feature_identity.availability,
        "PT1S",
    );
    let (_seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
    let mut request = xm2a_asof_request_with_sma2(&sealed);
    xm2d_add_fixture_selection_specs(&mut request);
    request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
    request.request_hash = request.computed_hash().expect("F2D4A empty request hash");
    let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: sealed,
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some("f2d4a-empty".to_string()),
    })
    .expect_err("empty required overlap must reject before V3 accounting");
    assert!(error
        .to_string()
        .contains("projection_empty_required_overlap"));
    assert!(std::fs::read_dir(output.path())
        .expect("empty artifact output")
        .next()
        .is_none());
}

#[test]
fn f2d4a_real_v3_single_boundary_trim_rejects_with_requested_and_proposed_bounds() {
    let ingress = xm2a_raw_ingress();
    xm2d_write_five_destination_ingress(&ingress);
    let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
    let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
    xm2a_set_reference_available_times(
        &ingress,
        &[
            first_open + 1_000_000_000,
            second_open - 1_000_000_000,
            parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
            parse_utc_nanos("2024-07-05T06:30:01Z").expect("fourth available"),
            parse_utc_nanos("2024-07-08T13:30:01Z").expect("fifth available"),
        ],
    );
    let mut manifest = xm2a_asof_manifest();
    manifest.tables.execution_rows.row_count = 5;
    manifest
        .tables
        .session_windows
        .get_mut("XNYS")
        .expect("F2D4A trim XNYS session table")
        .row_count = 5;
    xm2a_use_explicit_reference_availability(&mut manifest);
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].availability_identity,
        "P2D",
    );
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].feature_identity.availability,
        "P2D",
    );
    let (_seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
    let mut request = xm2a_asof_request_with_sma2(&sealed);
    xm2d_add_fixture_selection_specs(&mut request);
    request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
    request.request_hash = request.computed_hash().expect("F2D4A trim request hash");
    let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: sealed,
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("temporary boundary trim must reject actual V3 execution");
    let text = error.to_string();
    assert!(
        text.contains("projection_effective_window_required"),
        "{text}"
    );
    assert!(text.contains("requested=2024-03-08..2024-07-08"), "{text}");
    assert!(text.contains("proposed=2024-03-11..2024-07-05"), "{text}");
}

#[test]
fn f2d4b1_single_effective_window_executes_without_mutating_request_identity() {
    let ingress = xm2a_raw_ingress();
    xm2d_write_five_destination_ingress(&ingress);
    let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
    let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
    xm2a_set_reference_available_times(
        &ingress,
        &[
            first_open + 1_000_000_000,
            second_open - 1_000_000_000,
            parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
            parse_utc_nanos("2024-07-05T06:30:01Z").expect("fourth available"),
            parse_utc_nanos("2024-07-08T13:30:01Z").expect("fifth available"),
        ],
    );
    let mut manifest = xm2a_asof_manifest();
    manifest.tables.execution_rows.row_count = 5;
    manifest
        .tables
        .session_windows
        .get_mut("XNYS")
        .expect("F2D4B1 XNYS session table")
        .row_count = 5;
    xm2a_use_explicit_reference_availability(&mut manifest);
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].availability_identity,
        "P2D",
    );
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].feature_identity.availability,
        "P2D",
    );
    let (_seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
    let mut request = xm2a_asof_request_with_sma2(&sealed);
    xm2d_add_fixture_selection_specs(&mut request);
    request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
    request
        .strategy
        .decision_plan
        .computed_fields
        .retain(|field| field["name"] == "reference_sma2");
    request
        .strategy
        .decision_plan
        .selection
        .as_object_mut()
        .expect("B1 selection object")
        .remove("eligible");
    request.strategy.decision_plan.selection["eligible"] = json!({
        "field": "reference_sma2",
        "op": "gt",
        "right": 0.0
    });
    let mut request_value = serde_json::to_value(&request).expect("F2D4B1 request value");
    request_value["data_requirements"]["evaluation_policy"] = json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": "cold_start"
    });
    request_value["workflow"]["window"] = json!({
        "history_start": "2024-03-08",
        "start": "2024-03-08",
        "end": "2024-07-08"
    });
    request = serde_json::from_value(request_value).expect("F2D4B1 policy request");
    request.request_hash = request.computed_hash().expect("F2D4B1 request hash");
    let original_request_hash = request.request_hash.clone();
    let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request.clone(),
        market_data_bundle: sealed.clone(),
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("supported single effective window should execute");
    let candidate = &result["results"][0];
    assert_eq!(
        candidate["execution_identity"]["engine_request_hash"],
        original_request_hash
    );
    let daily_dates = candidate["summary"]["events"]
        .as_array()
        .expect("B1 daily output")
        .iter()
        .map(|row| row["date"].as_str().expect("B1 daily date"))
        .collect::<Vec<_>>();
    assert_eq!(daily_dates, vec!["2024-03-11", "2024-07-03", "2024-07-05"]);
    assert_eq!(
        candidate["summary"]["result_tables"]["equity_curve"]
            .as_array()
            .expect("B1 equity output")
            .len(),
        3
    );
    assert_eq!(
        candidate["summary"]["events"][0]["selected_indices"],
        json!([])
    );
    let cold_equity = candidate["summary"]["result_tables"]["equity_curve"]
        .as_array()
        .expect("B1 cold equity rows");
    assert!(cold_equity.iter().all(|row| {
        row["Time"]
            .as_str()
            .expect("B1 cold equity time")
            .starts_with("2024-")
    }));
    assert_eq!(cold_equity[0]["Trade_cost"], json!(0.0));
    assert_eq!(cold_equity[0]["Borrow_cost"], json!(0.0));
    assert_eq!(cold_equity[0]["Equity_value"], json!(100.0));
    let context = &candidate["effective_scoring_context.v1"];
    assert_eq!(context["schema_version"], "effective_scoring_context.v1");
    assert_eq!(context["request_hash"], original_request_hash);
    assert_eq!(context["requested_start"], "2024-03-08");
    assert_eq!(context["requested_end"], "2024-07-08");
    assert_eq!(context["effective_score_start"], "2024-03-11");
    assert_eq!(context["effective_score_end"], "2024-07-05");
    assert_eq!(context["mode"], "cold_start");
    assert_eq!(context["computation_start"], "2024-03-11");
    let mut prehistory_value =
        serde_json::to_value(&request).expect("B1 prehistory request value");
    prehistory_value["data_requirements"]["evaluation_policy"]["start_mode"] =
        json!("prehistory");
    let mut prehistory_request: EngineRequestV2 =
        serde_json::from_value(prehistory_value).expect("B1 prehistory policy request");
    prehistory_request.request_hash = prehistory_request
        .computed_hash()
        .expect("B1 prehistory request hash");
    let prehistory_hash = prehistory_request.request_hash.clone();
    let prehistory_result = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: prehistory_request,
        market_data_bundle: sealed.clone(),
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("B1 prehistory effective window should execute");
    let prehistory_candidate = &prehistory_result["results"][0];
    let prehistory_context = &prehistory_candidate["effective_scoring_context.v1"];
    assert_eq!(
        prehistory_candidate["execution_identity"]["engine_request_hash"],
        prehistory_hash
    );
    assert_eq!(prehistory_context["mode"], "prehistory");
    assert_eq!(prehistory_context["history_start"], "2024-03-08");
    assert_eq!(prehistory_context["computation_start"], "2024-03-08");
    let prehistory_dates = prehistory_candidate["summary"]["events"]
        .as_array()
        .expect("B1 prehistory daily output")
        .iter()
        .map(|row| row["date"].as_str().expect("B1 prehistory date"))
        .collect::<Vec<_>>();
    assert_eq!(
        prehistory_dates,
        vec!["2024-03-11", "2024-07-03", "2024-07-05"]
    );
    let prehistory_equity = prehistory_candidate["summary"]["result_tables"]["equity_curve"]
        .as_array()
        .expect("B1 prehistory equity rows");
    assert!(prehistory_equity.iter().all(|row| {
        row["Time"]
            .as_str()
            .expect("B1 prehistory equity time")
            .starts_with("2024-")
    }));
    assert_eq!(
        prehistory_candidate["summary"]["result_tables"]["equity_curve"]
            .as_array()
            .expect("B1 prehistory equity output")
            .len(),
        3
    );
    let batch_error = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
        candidate_artifact_run_ids: None,
        engine_requests: vec![request],
        market_data_bundle: sealed,
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
        workload_plan: None,
    })
    .expect_err("B1 must not loosen batch trim admission");
    assert!(
        batch_error
            .to_string()
            .contains("projection_effective_window_required"),
        "{batch_error}"
    );
}

#[test]
fn f2d4a_real_v3_batch_invalid_candidate_rejects_before_any_accounting() {
    let ingress = xm2a_raw_ingress();
    xm2d_write_five_destination_ingress(&ingress);
    let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
    let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
    xm2a_set_reference_available_times(
        &ingress,
        &[
            first_open - 1_000_000_000,
            second_open + 1_000_000_000,
            parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
            parse_utc_nanos("2024-07-04T06:30:01Z").expect("fourth available"),
            parse_utc_nanos("2024-07-05T06:30:01Z").expect("fifth available"),
        ],
    );
    let mut manifest = xm2a_asof_manifest();
    manifest.tables.execution_rows.row_count = 5;
    manifest
        .tables
        .session_windows
        .get_mut("XNYS")
        .expect("F2D4A batch XNYS session table")
        .row_count = 5;
    xm2a_use_explicit_reference_availability(&mut manifest);
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].availability_identity,
        "P1D",
    );
    xm2a_set_max_age(
        &mut manifest.reference_streams[0].feature_identity.availability,
        "P1D",
    );
    let (seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
    let mut valid = xm2a_asof_request(&sealed);
    xm2d_add_fixture_selection_specs(&mut valid);
    valid.request_id = "f2d4a-batch-valid".to_string();
    valid.strategy.base_strategy_id = "f2d4a-batch-valid".to_string();
    valid.strategy.strategy_id = "f2d4a-batch-valid:single_backtest:fixed".to_string();
    valid.request_hash = valid
        .computed_hash()
        .expect("F2D4A valid batch request hash");
    let mut invalid = xm2a_asof_request_with_sma2(&sealed);
    xm2d_add_fixture_selection_specs(&mut invalid);
    invalid.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
    invalid.request_id = "f2d4a-batch-invalid".to_string();
    invalid.strategy.base_strategy_id = "f2d4a-batch-invalid".to_string();
    invalid.strategy.strategy_id = "f2d4a-batch-invalid:single_backtest:fixed".to_string();
    invalid.request_hash = invalid
        .computed_hash()
        .expect("F2D4A invalid batch request hash");
    let artifact_output = tempfile::tempdir().expect("F2D4A invalid batch output");
    let error = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
        candidate_artifact_run_ids: None,
        engine_requests: vec![valid, invalid],
        market_data_bundle: sealed,
        market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
        artifact_output_dir: Some(artifact_output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some("f2d4a-invalid-batch".to_string()),
        result_materialization: ResultMaterializationV1::Full,
        workload_plan: None,
    })
    .expect_err("invalid batch candidate must reject before accounting");
    assert!(error
        .to_string()
        .contains("projection_required_internal_gap"));
    assert!(std::fs::read_dir(artifact_output.path())
        .expect("invalid batch artifact output")
        .next()
        .is_none());
    drop(seal_output);
}
