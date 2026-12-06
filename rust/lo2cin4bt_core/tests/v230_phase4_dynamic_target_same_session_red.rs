use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use lo2cin4bt_core::market_data_kernel::{
    seal_market_data_bundle_v3, AvailabilityIdentity, ExternalFeatureSourceIdentity,
    MarketDataBundleV3, MarketDataBundleV3SealInput, ReferenceSource,
};
use lo2cin4bt_core::{
    canonical_parameter_suffix, handle_engine_service_request,
    run_single_asset_position_decision_batch, run_timeline_accounting, EngineOperation,
    EngineRequestV2, EngineResourceBudget, EngineServiceCommand, EngineServiceRequest,
    EngineServiceResponse, EngineServiceStatus, SimulatedAccountConfig, SimulatedAccountType,
    SingleAssetPositionDecisionBatchInput, SingleAssetPositionDecisionCandidateInput,
    TimelineAccountingConfig, TimelineAccountingInput, TimelineActionInput,
    TimelineCheckpointInput, ENGINE_SERVICE_PROTOCOL_VERSION,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

const ENGINE_REQUEST_FIXTURES: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const MARKET_DATA_BUNDLE_V3_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const DYNAMIC_TARGET_GOLDEN: &str = include_str!(
    "../../../tests/fixtures/golden/strategy-run-kospi-sndk-signed-target-weight-golden-v1.json"
);

const NEGATIVE_TARGET_SHORT_FORBIDDEN: &str = "negative_target_short_forbidden";
const PRE_SESSION_DEPENDENCY_PROOF_INVALID: &str = "pre_session_dependency_proof_invalid";
const SEALED_EXECUTION_IDENTITY_MISMATCH: &str = "sealed_execution_identity_mismatch";

#[derive(Clone, Copy, Debug)]
enum ReferenceVariant {
    Baseline,
    AvailableEqualCutoffJulyFifth,
    AvailableAfterCutoffJulyFifth,
    AvailableAfterCutoffJulyThird,
    MissingJulyFifth,
    MissingJulyThird,
}

#[derive(Clone, Copy, Debug)]
enum ExecutionIdentityMismatch {
    RequestHash,
    BarTimeContract,
    StreamGraph,
    ExecutionStream,
    DecisionStream,
    SealedBundleContent,
}

#[derive(Debug)]
struct MappingEvidence {
    eligible: bool,
    reason: String,
    selected_available_ns: i64,
    order_cutoff_ns: Option<i64>,
    destination_open_ns: Option<i64>,
}

fn fixture_tables() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1/tables")
}

fn service_request(
    command: EngineServiceCommand,
    operation: Option<EngineOperation>,
    payload: Value,
) -> EngineServiceRequest {
    EngineServiceRequest {
        protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
        request_id: format!("dynamic-target-red-{command:?}"),
        command,
        operation,
        payload,
        deadline_unix_ms: None,
        resource_budget: EngineResourceBudget::default(),
    }
}

fn rehash_raw_request(mut request: Value) -> Value {
    request
        .as_object_mut()
        .expect("EngineRequest object")
        .remove("request_hash");
    let encoded = serde_json::to_vec(&request).expect("canonical request JSON");
    request["request_hash"] = json!(format!("{:x}", Sha256::digest(encoded)));
    request
}

fn rehash_typed_request(mut request: Value) -> Value {
    request["request_hash"] = json!("");
    let mut typed: EngineRequestV2 =
        serde_json::from_value(request).expect("supported EngineRequest must deserialize");
    typed.request_hash = typed.computed_hash().expect("EngineRequest hash");
    serde_json::to_value(typed).expect("EngineRequest serialization")
}

fn timestamp_ns(value: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(value)
        .expect("RFC3339 timestamp")
        .timestamp_nanos_opt()
        .expect("nanosecond timestamp")
}

fn source_domain_draft_manifest(variant: ReferenceVariant) -> MarketDataBundleV3 {
    let mut manifest: MarketDataBundleV3 =
        serde_json::from_str(MARKET_DATA_BUNDLE_V3_FIXTURE).expect("v3 draft manifest");
    manifest
        .tables
        .eligibility_mapping
        .as_mut()
        .expect("eligibility declaration")
        .row_count = 0;

    let stream = manifest
        .reference_streams
        .first_mut()
        .expect("one reference stream");
    stream.feature_id = "kospi_close".to_string();
    stream.feature_identity.feature_id = stream.feature_id.clone();
    stream.table = "kospi_close".to_string();
    stream.source = ReferenceSource::LocalFile {
        path: "kospi_close.parquet".to_string(),
        event_time_column: "event_timestamp".to_string(),
        available_time_column: "available_timestamp".to_string(),
    };
    stream.feature_identity.source = ExternalFeatureSourceIdentity::LocalFile {
        path: "kospi_close.parquet".to_string(),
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
    stream
        .feature_identity
        .alignment
        .destination_execution_stream_id = "execution_1d".to_string();

    let mut table = manifest
        .tables
        .reference_rows
        .remove("reference_market_direction")
        .expect("reference table declaration");
    table.table_id = "reference_rows.kospi_close".to_string();
    table.path = "tables/kospi_close.parquet".to_string();
    table.row_count = if matches!(
        variant,
        ReferenceVariant::MissingJulyFifth | ReferenceVariant::MissingJulyThird
    ) {
        4
    } else {
        5
    };
    manifest
        .tables
        .reference_rows
        .insert("kospi_close".to_string(), table);

    let mut lineage = manifest
        .lineage
        .references
        .remove("reference_market_direction")
        .expect("reference lineage");
    lineage.connector_id = "csv_rust_v1".to_string();
    lineage.availability_model = "explicit_column:PT0S:explicit_available_time".to_string();
    manifest
        .lineage
        .references
        .insert("kospi_close".to_string(), lineage);
    let mut source_units = manifest
        .lineage
        .source_units
        .remove("reference_rows.reference_market_direction")
        .expect("reference source units");
    source_units[0].unit_id = "dynamic-target-kospi-close".to_string();
    manifest
        .lineage
        .source_units
        .insert("reference_rows.kospi_close".to_string(), source_units);
    manifest
}

fn generic_source_domain_draft_manifest(variant: ReferenceVariant) -> MarketDataBundleV3 {
    let mut manifest = source_domain_draft_manifest(variant);
    manifest.execution_stream.symbols = vec!["GENERIC_TARGET".to_string()];
    manifest.execution_stream.provider_id = "csv".to_string();
    manifest.execution_stream.connector_id = "csv_rust_v1".to_string();
    manifest.execution_stream.calendar_id = "XNAS".to_string();
    manifest.execution_stream.session_window_table = "XNAS".to_string();

    let reference = manifest
        .reference_streams
        .first_mut()
        .expect("one generic reference stream");
    reference.feature_id = "regional_market_close".to_string();
    reference.feature_identity.feature_id = reference.feature_id.clone();
    reference.feature_identity.calendar_id = "XTKS".to_string();
    reference.feature_identity.timezone = "Asia/Tokyo".to_string();
    reference.feature_identity.source = ExternalFeatureSourceIdentity::LocalFile {
        path: "regional_market_close.parquet".to_string(),
        event_time_column: "event_timestamp".to_string(),
        available_time_column: "available_timestamp".to_string(),
    };
    reference.feature_identity.alignment.destination_calendar_id = "XNAS".to_string();
    reference.source = ReferenceSource::LocalFile {
        path: "regional_market_close.parquet".to_string(),
        event_time_column: "event_timestamp".to_string(),
        available_time_column: "available_timestamp".to_string(),
    };
    reference.calendar_id = "XTKS".to_string();
    reference.timezone = "Asia/Tokyo".to_string();
    reference.table = "regional_market_close".to_string();
    reference.session_window_table = "XTKS".to_string();

    let mut reference_table = manifest
        .tables
        .reference_rows
        .remove("kospi_close")
        .expect("generic reference table declaration");
    reference_table.table_id = "reference_rows.regional_market_close".to_string();
    reference_table.path = "tables/regional_market_close.parquet".to_string();
    manifest
        .tables
        .reference_rows
        .insert("regional_market_close".to_string(), reference_table);

    let mut destination_table = manifest
        .tables
        .session_windows
        .remove("XNYS")
        .expect("destination session table");
    destination_table.table_id = "session_windows.XNAS".to_string();
    destination_table.path = "tables/session_windows_xnas.parquet".to_string();
    manifest
        .tables
        .session_windows
        .insert("XNAS".to_string(), destination_table);
    let mut source_table = manifest
        .tables
        .session_windows
        .remove("XKRX")
        .expect("source session table");
    source_table.table_id = "session_windows.XTKS".to_string();
    source_table.path = "tables/session_windows_xtks.parquet".to_string();
    manifest
        .tables
        .session_windows
        .insert("XTKS".to_string(), source_table);

    let mut destination_calendar = manifest
        .calendars
        .remove("XNYS")
        .expect("destination calendar");
    destination_calendar.calendar_id = "XNAS".to_string();
    destination_calendar.rules_version = "generic-fixture-2024-v1".to_string();
    destination_calendar.session_window_table = "XNAS".to_string();
    manifest
        .calendars
        .insert("XNAS".to_string(), destination_calendar);
    let mut source_calendar = manifest.calendars.remove("XKRX").expect("source calendar");
    source_calendar.calendar_id = "XTKS".to_string();
    source_calendar.timezone = "Asia/Tokyo".to_string();
    source_calendar.rules_version = "generic-fixture-2024-v1".to_string();
    source_calendar.session_window_table = "XTKS".to_string();
    manifest
        .calendars
        .insert("XTKS".to_string(), source_calendar);

    manifest.lineage.execution.connector_id = "csv_rust_v1".to_string();
    let reference_lineage = manifest
        .lineage
        .references
        .remove("kospi_close")
        .expect("generic reference lineage");
    manifest
        .lineage
        .references
        .insert("regional_market_close".to_string(), reference_lineage);
    let mut reference_units = manifest
        .lineage
        .source_units
        .remove("reference_rows.kospi_close")
        .expect("generic reference source units");
    for unit in &mut reference_units {
        unit.unit_id = "generic-regional-reference".to_string();
    }
    manifest.lineage.source_units.insert(
        "reference_rows.regional_market_close".to_string(),
        reference_units,
    );
    let mut destination_units = manifest
        .lineage
        .source_units
        .remove("session_windows.XNYS")
        .expect("generic destination source units");
    for unit in &mut destination_units {
        unit.unit_id = "generic-destination-calendar".to_string();
    }
    manifest
        .lineage
        .source_units
        .insert("session_windows.XNAS".to_string(), destination_units);
    let mut source_units = manifest
        .lineage
        .source_units
        .remove("session_windows.XKRX")
        .expect("generic source source units");
    for unit in &mut source_units {
        unit.unit_id = "generic-source-calendar".to_string();
    }
    manifest
        .lineage
        .source_units
        .insert("session_windows.XTKS".to_string(), source_units);
    for unit in manifest
        .lineage
        .source_units
        .get_mut("execution_rows")
        .expect("generic execution source units")
    {
        unit.unit_id = "generic-execution-rows".to_string();
    }
    manifest.mapping_derivation_policy.destination_calendar_id = "XNAS".to_string();
    manifest
}

fn write_reference_table(target: &Path, variant: ReferenceVariant) {
    write_reference_table_as(target, variant, "kospi_close", "^KS11", "kospi-row");
}

fn write_reference_table_as(
    target: &Path,
    variant: ReferenceVariant,
    feature_id: &str,
    symbol: &str,
    source_row_prefix: &str,
) {
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(fixture_tables().join("reference_market_direction.parquet"))
            .expect("reference source"),
    )
    .expect("reference reader");
    let schema = builder.schema().clone();
    let feature_index = schema.index_of("feature_id").expect("feature_id column");
    let symbol_index = schema.index_of("symbol").expect("symbol column");
    let source_row_index = schema
        .index_of("source_row_id")
        .expect("source row id column");
    let value_index = schema.index_of("value").expect("value column");
    let available_index = schema
        .index_of("available_timestamp")
        .expect("available timestamp column");
    let mut reader = builder.build().expect("reference batches");
    let mut writer = ArrowWriter::try_new(
        File::create(target).expect("reference target"),
        Arc::clone(&schema),
        None,
    )
    .expect("reference writer");
    let batch = reader
        .next()
        .expect("one fixture batch")
        .expect("reference batch");
    assert!(
        reader.next().is_none(),
        "fixture must remain one bounded batch"
    );
    assert_eq!(batch.num_rows(), 5, "fixture shape changed");

    let mut columns = batch.columns().to_vec();
    columns[feature_index] = Arc::new(StringArray::from_iter_values(
        (0..batch.num_rows()).map(|_| feature_id),
    )) as ArrayRef;
    columns[symbol_index] = Arc::new(StringArray::from_iter_values(
        (0..batch.num_rows()).map(|_| symbol),
    )) as ArrayRef;
    columns[source_row_index] = Arc::new(StringArray::from_iter_values(
        (0..batch.num_rows()).map(|row| format!("{source_row_prefix}-{row:04}")),
    )) as ArrayRef;
    columns[value_index] =
        Arc::new(Float64Array::from(vec![100.0, 90.0, 100.0, 90.0, 99.0])) as ArrayRef;
    let source_available = batch.column(available_index);
    let source_available = source_available
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .expect("available timestamps");
    let mut available_values = (0..batch.num_rows())
        .map(|row| source_available.value(row))
        .collect::<Vec<_>>();
    match variant {
        ReferenceVariant::AvailableEqualCutoffJulyFifth => {
            available_values[4] = timestamp_ns("2024-07-05T13:29:59Z");
        }
        ReferenceVariant::AvailableAfterCutoffJulyFifth => {
            available_values[4] = timestamp_ns("2024-07-05T13:30:00Z");
        }
        ReferenceVariant::AvailableAfterCutoffJulyThird => {
            available_values[2] = timestamp_ns("2024-07-03T13:30:00Z");
        }
        ReferenceVariant::Baseline
        | ReferenceVariant::MissingJulyFifth
        | ReferenceVariant::MissingJulyThird => {}
    }
    columns[available_index] =
        Arc::new(TimestampNanosecondArray::from_iter_values(available_values).with_timezone("UTC"))
            as ArrayRef;
    let rewritten =
        RecordBatch::try_new(Arc::clone(&schema), columns).expect("rewritten reference batch");
    match variant {
        ReferenceVariant::MissingJulyFifth => writer
            .write(&rewritten.slice(0, 4))
            .expect("write missing-session reference batch"),
        ReferenceVariant::MissingJulyThird => {
            writer
                .write(&rewritten.slice(0, 2))
                .expect("write pre-gap reference rows");
            writer
                .write(&rewritten.slice(3, 2))
                .expect("write post-gap reference rows");
        }
        ReferenceVariant::Baseline
        | ReferenceVariant::AvailableEqualCutoffJulyFifth
        | ReferenceVariant::AvailableAfterCutoffJulyFifth
        | ReferenceVariant::AvailableAfterCutoffJulyThird => {
            writer.write(&rewritten).expect("write reference batch")
        }
    }
    writer.close().expect("close reference writer");
}

fn rewrite_parquet_string_columns(
    source: &Path,
    target: &Path,
    constants: &[(&str, &str)],
    indexed: &[(&str, &str)],
) {
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(source).expect("generic source table"))
            .expect("generic source reader");
    let schema = builder.schema().clone();
    let constant_indices = constants
        .iter()
        .map(|(name, value)| {
            (
                schema.index_of(name).expect("generic constant column"),
                *value,
            )
        })
        .collect::<Vec<_>>();
    let indexed_indices = indexed
        .iter()
        .map(|(name, prefix)| {
            (
                schema.index_of(name).expect("generic indexed column"),
                *prefix,
            )
        })
        .collect::<Vec<_>>();
    let mut writer = ArrowWriter::try_new(
        File::create(target).expect("generic target table"),
        Arc::clone(&schema),
        None,
    )
    .expect("generic table writer");
    let mut row_offset = 0usize;
    for batch in builder.build().expect("generic source batches") {
        let batch = batch.expect("generic source batch");
        let mut columns = batch.columns().to_vec();
        for (index, value) in &constant_indices {
            columns[*index] = Arc::new(StringArray::from_iter_values(
                (0..batch.num_rows()).map(|_| *value),
            )) as ArrayRef;
        }
        for (index, prefix) in &indexed_indices {
            columns[*index] = Arc::new(StringArray::from_iter_values(
                (0..batch.num_rows()).map(|row| format!("{prefix}-{:04}", row_offset + row)),
            )) as ArrayRef;
        }
        let rewritten =
            RecordBatch::try_new(Arc::clone(&schema), columns).expect("generic rewritten batch");
        writer.write(&rewritten).expect("write generic batch");
        row_offset += batch.num_rows();
    }
    writer.close().expect("close generic table writer");
}

fn raw_ingress(variant: ReferenceVariant) -> TempDir {
    let ingress = tempfile::tempdir().expect("raw ingress tempdir");
    let tables = ingress.path().join("tables");
    std::fs::create_dir(&tables).expect("raw ingress tables");
    for name in [
        "execution_rows.parquet",
        "session_windows_xnys.parquet",
        "session_windows_xkrx.parquet",
    ] {
        std::fs::copy(fixture_tables().join(name), tables.join(name))
            .expect("copy raw ingress table");
    }
    write_reference_table(&tables.join("kospi_close.parquet"), variant);
    assert!(!tables.join("eligibility_mapping.parquet").exists());
    ingress
}

fn generic_raw_ingress(variant: ReferenceVariant) -> TempDir {
    let ingress = tempfile::tempdir().expect("generic raw ingress tempdir");
    let tables = ingress.path().join("tables");
    std::fs::create_dir(&tables).expect("generic raw ingress tables");
    rewrite_parquet_string_columns(
        &fixture_tables().join("execution_rows.parquet"),
        &tables.join("execution_rows.parquet"),
        &[("symbol", "GENERIC_TARGET")],
        &[("source_row_id", "generic-execution-row")],
    );
    rewrite_parquet_string_columns(
        &fixture_tables().join("session_windows_xnys.parquet"),
        &tables.join("session_windows_xnas.parquet"),
        &[("calendar_id", "XNAS")],
        &[],
    );
    rewrite_parquet_string_columns(
        &fixture_tables().join("session_windows_xkrx.parquet"),
        &tables.join("session_windows_xtks.parquet"),
        &[("calendar_id", "XTKS")],
        &[],
    );
    write_reference_table_as(
        &tables.join("regional_market_close.parquet"),
        variant,
        "regional_market_close",
        "REGIONAL_INDEX",
        "generic-reference-row",
    );
    assert!(!tables.join("eligibility_mapping.parquet").exists());
    ingress
}

fn seal_variant(variant: ReferenceVariant) -> (TempDir, MarketDataBundleV3, PathBuf) {
    let ingress = raw_ingress(variant);
    let output = tempfile::tempdir().expect("seal output tempdir");
    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: source_domain_draft_manifest(variant),
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("dynamic-target raw fixture must seal");
    let bundle_root = PathBuf::from(&report.bundle_root);
    let manifest = serde_json::from_slice(
        &std::fs::read(bundle_root.join("manifest.json")).expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    (output, manifest, bundle_root)
}

fn seal_generic_variant(variant: ReferenceVariant) -> (TempDir, MarketDataBundleV3, PathBuf) {
    let ingress = generic_raw_ingress(variant);
    let output = tempfile::tempdir().expect("generic seal output tempdir");
    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: generic_source_domain_draft_manifest(variant),
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("generic raw fixture must seal");
    let bundle_root = PathBuf::from(&report.bundle_root);
    let manifest = serde_json::from_slice(
        &std::fs::read(bundle_root.join("manifest.json")).expect("generic sealed manifest bytes"),
    )
    .expect("generic sealed manifest");
    (output, manifest, bundle_root)
}

fn mapping_evidence(
    manifest: &MarketDataBundleV3,
    bundle_root: &Path,
    source_session: &str,
) -> Option<MappingEvidence> {
    let mapping = manifest
        .tables
        .eligibility_mapping
        .as_ref()
        .expect("sealed eligibility table");
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(bundle_root.join(&mapping.path)).expect("eligibility file"),
    )
    .expect("eligibility reader");
    let schema = builder.schema().clone();
    let source_session_index = schema
        .index_of("source_session_label")
        .expect("source session");
    let eligible_index = schema.index_of("eligible").expect("eligible");
    let reason_index = schema.index_of("reason").expect("reason");
    let available_index = schema
        .index_of("selected_available_timestamp")
        .expect("selected available timestamp");
    let cutoff_index = schema
        .index_of("order_cutoff_timestamp")
        .expect("order cutoff timestamp");
    let open_index = schema
        .index_of("destination_open_timestamp")
        .expect("destination open timestamp");

    for batch in builder.build().expect("eligibility batches") {
        let batch = batch.expect("eligibility batch");
        let sessions = batch
            .column(source_session_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("source session strings");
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
        let available = batch
            .column(available_index)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("available timestamps");
        let cutoffs = batch
            .column(cutoff_index)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("cutoff timestamps");
        let opens = batch
            .column(open_index)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("open timestamps");
        for row in 0..batch.num_rows() {
            if sessions.value(row) == source_session {
                return Some(MappingEvidence {
                    eligible: eligible.value(row),
                    reason: reasons.value(row).to_string(),
                    selected_available_ns: available.value(row),
                    order_cutoff_ns: (!cutoffs.is_null(row)).then(|| cutoffs.value(row)),
                    destination_open_ns: (!opens.is_null(row)).then(|| opens.value(row)),
                });
            }
        }
    }
    None
}

fn assert_parquet_string_column_all(path: &Path, column_name: &str, expected: &str) {
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(path).expect("generic sealed table"))
            .expect("generic sealed reader");
    let column_index = builder
        .schema()
        .index_of(column_name)
        .expect("generic sealed string column");
    let mut row_count = 0usize;
    for batch in builder.build().expect("generic sealed batches") {
        let batch = batch.expect("generic sealed batch");
        let values = batch
            .column(column_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("generic sealed string values");
        for row in 0..values.len() {
            assert_eq!(values.value(row), expected);
            row_count += 1;
        }
    }
    assert!(row_count > 0, "generic sealed table must not be empty");
}

fn external_feature_value(manifest: &MarketDataBundleV3) -> Value {
    let mut feature = serde_json::to_value(
        &manifest
            .reference_streams
            .first()
            .expect("one reference stream")
            .feature_identity,
    )
    .expect("external feature identity");
    feature["availability"]["display_value"] = json!("Test-only explicit availability");
    feature
}

fn generic_golden_fixture() -> Value {
    serde_json::from_str::<Value>(DYNAMIC_TARGET_GOLDEN)
        .expect("dynamic target readable Golden JSON")
        .get("generic_fixture")
        .expect("generic fixture Golden contract")
        .clone()
}

fn dynamic_target_request(manifest: &MarketDataBundleV3, allow_short: bool) -> Value {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixture");
    let mut request = fixture["requests"][0].clone();
    if let Some(simulation) = request["simulation"].as_object_mut() {
        simulation.remove("cash_quantity_capability");
        simulation.remove("instrument_terms");
    }
    if let Some(account) = request["simulation"]["account"].as_object_mut() {
        account.remove("starting_balance_atoms");
        account.remove("dividend_settlement_policy");
        account.remove("dividend_reinvestment_policy");
    }
    request["data_requirements"]["bundle_schema_version"] = json!("market_data_bundle.v3");
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["universe_config"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    request["data_requirements"]["external_features"] = json!([external_feature_value(manifest)]);
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["base_strategy_id"] = json!("position_decision_same_session_contract");
    request["strategy"]["strategy_id"] =
        json!("position_decision_same_session_contract:single_backtest:fixed");
    request["request_id"] = json!("position_decision_same_session_contract:single_backtest:fixed");
    request["strategy"]["profile_contract"] = json!({
        "profile_id": request["strategy"]["strategy_profile_id"].clone(),
        "contract_kind": "signal",
        "symbol_count": 1,
        "timeline_actions_defined": true,
        "timeline_actions_count": 2,
        "allow_short": allow_short
    });
    request["strategy"]["decision_plan"] = json!({
        "factor_pipeline": {},
        "computed_fields": [
            {
                "name": "kospi_return",
                "op": "indicator.momentum",
                "source": "kospi_close",
                "period": 1,
                "evaluation_domain": {
                    "kind": "reference_stream",
                    "feature_id": "kospi_close"
                }
            }
        ],
        "signals": {
            "position_decision": {
                "kind": "long_short_flat",
                "field": "kospi_return",
                "positive": "long",
                "negative": "short",
                "zero": "flat",
                "missing": "no_action"
            }
        },
        "selection": {},
        "allocation": {
            "method": "position_state",
            "long_weight": 1.0,
            "short_weight": -1.0,
            "flat_weight": 0.0,
            "cash_policy": "keep_unallocated_cash"
        },
        "rebalance": {},
        "required_operations": [
            "indicator.momentum"
        ],
        "required_actions": ["apply_position_decision", "flatten"]
    });
    request["simulation"]["account"]["account_type"] =
        json!(if allow_short { "margin" } else { "cash" });
    request["simulation"]["account"]["leverage_limit"] = json!(1.0);
    request["simulation"]["fill_model"]["timing"] = json!("timeline");
    request["simulation"]["fill_model"]["position_policy"] =
        json!({"on_entry_signal_while_holding": "ignore_new_signal"});
    request["simulation"]["fill_model"]["cost"]["transaction_cost"] = json!(0.001);
    request["simulation"]["fill_model"]["cost"]["slippage"] = json!(0.0005);
    request["simulation"]["fill_model"]["actions"] = json!([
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
    request["simulation"]["risk"] = json!({
        "max_positions": 1,
        "max_gross_exposure": 1.0,
        "long_short": if allow_short { "long_short" } else { "long_only" },
        "allow_short": allow_short
    });
    rehash_raw_request(request)
}

fn generic_dynamic_target_request(manifest: &MarketDataBundleV3) -> Value {
    let mut request = dynamic_target_request(manifest, true);
    request["request_id"] = json!("generic_cross_market_target:single_backtest:fixed");
    request["strategy"]["base_strategy_id"] = json!("generic_cross_market_target");
    request["strategy"]["strategy_id"] = json!("generic_cross_market_target:single_backtest:fixed");
    request["data_requirements"]["provider"] = json!("csv");
    request["data_requirements"]["provider_config"]["provider"] = json!("csv");
    request["data_requirements"]["provider_config"]["benchmark"]["provider"] = json!("csv");
    request["data_requirements"]["benchmark"]["provider"] = json!("csv");
    request["data_requirements"]["symbols"] = json!(["GENERIC_TARGET"]);
    request["data_requirements"]["universe_config"]["symbols"] = json!(["GENERIC_TARGET"]);
    request["data_requirements"]["bar_time"]["session_model"]["calendar_id"] = json!("XNAS");
    request["data_requirements"]["bar_time"]["streams"][0]["source"]["provider_id"] = json!("csv");
    request["strategy"]["decision_plan"]["computed_fields"][0]["name"] =
        json!("regional_market_return");
    request["strategy"]["decision_plan"]["computed_fields"][0]["source"] =
        json!("regional_market_close");
    request["strategy"]["decision_plan"]["computed_fields"][0]["evaluation_domain"]["feature_id"] =
        json!("regional_market_close");
    request["strategy"]["decision_plan"]["signals"] = json!({
        "position_decision": {
            "kind": "long_short_flat",
            "field": "regional_market_return",
            "positive": "long",
            "negative": "short",
            "zero": "flat",
            "missing": "no_action"
        }
    });
    rehash_raw_request(request)
}

fn set_candidate_identity(mut request: Value, suffix: &str, probe_weight: f64) -> Value {
    let base_strategy_id = request["strategy"]["base_strategy_id"]
        .as_str()
        .expect("base strategy id")
        .to_string();
    let resolved_parameters = BTreeMap::from([
        ("probe_label".to_string(), json!(suffix)),
        ("probe_weight".to_string(), json!(probe_weight)),
    ]);
    let parameter_suffix =
        canonical_parameter_suffix(&resolved_parameters).expect("canonical parameter suffix");
    let candidate_id = format!("{base_strategy_id}:single_backtest:{parameter_suffix}");
    request["request_id"] = json!(candidate_id);
    request["strategy"]["strategy_id"] = json!(candidate_id);
    request["workflow"]["parameter_domains"] = json!({
        "probe_label": {
            "type": "set",
            "values": [suffix]
        },
        "probe_weight": {
            "type": "set",
            "values": [probe_weight]
        }
    });
    request["workflow"]["resolved_parameters"] = json!(resolved_parameters);
    request
}

fn raw_candidate_variant(request: Value, suffix: &str, probe_weight: f64) -> Value {
    rehash_raw_request(set_candidate_identity(request, suffix, probe_weight))
}

fn typed_candidate_variant(request: Value, suffix: &str, probe_weight: f64) -> Value {
    rehash_typed_request(set_candidate_identity(request, suffix, probe_weight))
}

fn supported_identity_probe_request(manifest: &MarketDataBundleV3) -> Value {
    let mut request = dynamic_target_request(manifest, true);
    request["strategy"]["decision_plan"]["signals"] = json!({
        "entry": {"field": "kospi_return", "op": "ne", "right_value": 0},
        "exit": {"field": "kospi_return", "op": "eq", "right_value": 0}
    });
    request["strategy"]["decision_plan"]["allocation"] = json!({
        "method": "position_state",
        "target_weight": 1.0,
        "cash_policy": "keep_unallocated_cash"
    });
    request["strategy"]["decision_plan"]["required_actions"] = json!(["enter", "exit"]);
    request["strategy"]["decision_plan"]["required_operations"] =
        json!(["eq", "indicator.momentum", "ne"]);
    request["simulation"]["fill_model"]["actions"] = json!([
        {"signal": "entry", "offset_bars": 1, "price": "open", "action": "enter"},
        {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"}
    ]);
    rehash_typed_request(request)
}

fn supported_success_request(manifest: &MarketDataBundleV3) -> Value {
    supported_identity_probe_request(manifest)
}

fn supported_no_action_probe_request(manifest: &MarketDataBundleV3) -> Value {
    let mut request = supported_identity_probe_request(manifest);
    request["strategy"]["decision_plan"]["signals"] = json!({
        "entry": {"field": "kospi_return", "op": "gt", "right_value": 0},
        "exit": {"field": "kospi_return", "op": "lt", "right_value": 0}
    });
    request["strategy"]["decision_plan"]["required_operations"] =
        json!(["gt", "indicator.momentum", "lt"]);
    rehash_typed_request(request)
}

fn supported_negative_target_request(manifest: &MarketDataBundleV3) -> Value {
    let mut request = supported_success_request(manifest);
    request["strategy"]["profile_contract"]["allow_short"] = json!(false);
    request["strategy"]["decision_plan"]["required_actions"] =
        json!(["set_target_weights", "exit"]);
    request["simulation"]["account"]["account_type"] = json!("cash");
    request["simulation"]["risk"]["allow_short"] = json!(false);
    request["simulation"]["risk"]["long_short"] = json!("long_only");
    request["simulation"]["fill_model"]["actions"] = json!([
        {
            "signal": "entry",
            "offset_bars": 1,
            "price": "open",
            "action": "set_target_weights",
            "weights": {"SNDK": -1.0}
        },
        {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"}
    ]);
    rehash_typed_request(request)
}

fn runtime_negative_dynamic_target_request(manifest: &MarketDataBundleV3) -> Value {
    dynamic_target_request(manifest, false)
}

fn execution_payload(
    command: EngineServiceCommand,
    request: Value,
    manifest: &MarketDataBundleV3,
    bundle_root: &Path,
) -> Value {
    execution_payload_many(command, vec![request], manifest, bundle_root)
}

fn execution_payload_many(
    command: EngineServiceCommand,
    requests: Vec<Value>,
    manifest: &MarketDataBundleV3,
    bundle_root: &Path,
) -> Value {
    match command {
        EngineServiceCommand::ExecuteEngineRequest => {
            assert_eq!(
                requests.len(),
                1,
                "single service accepts exactly one request"
            );
            json!({
                "engine_request": requests.into_iter().next().expect("one request"),
                "market_data_bundle": manifest,
                "market_data_bundle_root": bundle_root,
                "artifact_output_dir": null,
                "artifact_run_id": null
            })
        }
        EngineServiceCommand::ExecuteEngineRequestBatch => json!({
            "engine_requests": requests,
            "market_data_bundle": manifest,
            "market_data_bundle_root": bundle_root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
        _ => panic!("dynamic target RED only covers EngineRequest service commands"),
    }
}

fn execute_request(
    command: EngineServiceCommand,
    request: Value,
    manifest: &MarketDataBundleV3,
    bundle_root: &Path,
) -> EngineServiceResponse {
    handle_engine_service_request(service_request(
        command,
        None,
        execution_payload(command, request, manifest, bundle_root),
    ))
}

fn execute_requests(
    command: EngineServiceCommand,
    requests: Vec<Value>,
    manifest: &MarketDataBundleV3,
    bundle_root: &Path,
) -> EngineServiceResponse {
    handle_engine_service_request(service_request(
        command,
        None,
        execution_payload_many(command, requests, manifest, bundle_root),
    ))
}

fn candidate_result(result: &Value, command: EngineServiceCommand) -> &Value {
    match command {
        EngineServiceCommand::ExecuteEngineRequest => &result["results"][0],
        EngineServiceCommand::ExecuteEngineRequestBatch => &result["result"]["results"][0],
        _ => unreachable!(),
    }
}

fn candidate_results(result: &Value, command: EngineServiceCommand) -> &[Value] {
    match command {
        EngineServiceCommand::ExecuteEngineRequest => result["results"]
            .as_array()
            .expect("single candidate results"),
        EngineServiceCommand::ExecuteEngineRequestBatch => result["result"]["results"]
            .as_array()
            .expect("batch candidate results"),
        _ => unreachable!(),
    }
}

fn supported_candidate_pair(manifest: &MarketDataBundleV3) -> Vec<Value> {
    vec![
        typed_candidate_variant(
            supported_success_request(manifest),
            "identity_probe_a",
            0.25,
        ),
        typed_candidate_variant(
            supported_success_request(manifest),
            "identity_probe_b",
            0.75,
        ),
    ]
}

fn request_with_identity_mismatch(
    mut request: Value,
    mismatch: ExecutionIdentityMismatch,
) -> Value {
    match mismatch {
        ExecutionIdentityMismatch::RequestHash => {
            request["request_hash"] = json!("0".repeat(64));
            request
        }
        ExecutionIdentityMismatch::BarTimeContract => {
            request["data_requirements"]["bar_time"]["session_model"]["timezone"] =
                json!("Etc/UTC");
            request["data_requirements"]["external_features"][0]["alignment"]
                ["destination_timezone"] = json!("Etc/UTC");
            rehash_typed_request(request)
        }
        ExecutionIdentityMismatch::StreamGraph => {
            request["data_requirements"]["provider"] = json!("identity_mismatch_provider");
            request["data_requirements"]["provider_config"]["provider"] =
                json!("identity_mismatch_provider");
            request["data_requirements"]["provider_config"]["benchmark"]["provider"] =
                json!("identity_mismatch_provider");
            request["data_requirements"]["benchmark"]["provider"] =
                json!("identity_mismatch_provider");
            request["data_requirements"]["bar_time"]["streams"][0]["source"]["provider_id"] =
                json!("identity_mismatch_provider");
            rehash_typed_request(request)
        }
        ExecutionIdentityMismatch::ExecutionStream => {
            request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] =
                json!("execution_identity_mismatch");
            request["strategy"]["stream_binding"]["execution_stream_id"] =
                json!("execution_identity_mismatch");
            request["strategy"]["stream_binding"]["decision_stream_id"] =
                json!("execution_identity_mismatch");
            request["data_requirements"]["external_features"][0]["alignment"]
                ["destination_execution_stream_id"] = json!("execution_identity_mismatch");
            rehash_typed_request(request)
        }
        ExecutionIdentityMismatch::DecisionStream => {
            let mut decision_stream =
                request["data_requirements"]["bar_time"]["streams"][0].clone();
            decision_stream["stream_id"] = json!("decision_identity_mismatch");
            decision_stream["role"] = json!("decision");
            decision_stream["source"] = json!({
                "kind": "derived",
                "parent_stream_id": "execution_1d",
                "aggregation_engine": "shared_rust",
                "empty_bar_policy": "omit",
                "partial_first_bar_policy": "omit",
                "partial_final_bar_policy": "omit"
            });
            decision_stream["bar_spec"]["step"] = json!(1);
            decision_stream["bar_spec"]["unit"] = json!("month");
            decision_stream["bar_spec"]["alignment"] = json!("calendar_period_start");
            request["data_requirements"]["bar_time"]["streams"]
                .as_array_mut()
                .expect("bar-time streams")
                .push(decision_stream);
            request["strategy"]["stream_binding"]["decision_stream_id"] =
                json!("decision_identity_mismatch");
            rehash_typed_request(request)
        }
        ExecutionIdentityMismatch::SealedBundleContent => request,
    }
}

fn candidates_by_id(candidates: &[Value]) -> BTreeMap<String, Value> {
    candidates
        .iter()
        .map(|candidate| {
            (
                candidate["candidate_id"]
                    .as_str()
                    .expect("candidate id")
                    .to_string(),
                candidate.clone(),
            )
        })
        .collect()
}

fn assert_typed_error(response: EngineServiceResponse, expected_code: &str) {
    assert_eq!(response.status, EngineServiceStatus::Error);
    if let Some(result) = response.result {
        let diagnostics = result["diagnostics"]
            .as_array()
            .expect("only preflight diagnostics may accompany a rejection");
        assert_eq!(result.as_object().map(serde_json::Map::len), Some(1));
        assert_eq!(diagnostics.len(), 1);
        assert_eq!(diagnostics[0]["code"].as_str(), Some(expected_code));
    }
    let error = response.error.expect("typed service error");
    assert_eq!(
        error.code, expected_code,
        "unexpected error: {}",
        error.message
    );
    assert!(!error.retryable);
}

fn weights(symbol: &str, target: f64) -> BTreeMap<String, f64> {
    BTreeMap::from([(symbol.to_string(), target)])
}

fn no_action_pair_is_flat(events: &[Value], pair_index: usize) {
    let open = &events[pair_index * 2];
    let close = &events[pair_index * 2 + 1];
    assert!(open["actions"].as_array().is_some_and(Vec::is_empty));
    assert!(close["actions"].as_array().is_some_and(Vec::is_empty));
    for event in [open, close] {
        assert_eq!(event["turnover"], json!(0.0));
        assert_eq!(event["trade_cost"], json!(0.0));
        assert_eq!(event["active_positions"], json!(0));
        assert_eq!(event["gross_exposure"], json!(0.0));
        assert!(event["target_weights"]
            .as_object()
            .is_some_and(serde_json::Map::is_empty));
    }
}

fn assert_dynamic_timeline_for(
    candidate: &Value,
    expected_candidate_id: &str,
    no_action_pair_indices: &[usize],
) {
    assert_eq!(candidate["candidate_id"], json!(expected_candidate_id));
    assert_eq!(candidate["days"], json!(4));
    assert_eq!(candidate["result_validation"]["status"], json!("valid"));
    let events = candidate["timeline"]["events"]
        .as_array()
        .expect("trusted dynamic target timeline");
    assert_eq!(
        events.len(),
        8,
        "four sessions require open and close phases"
    );
    for pair_index in no_action_pair_indices {
        no_action_pair_is_flat(events, *pair_index);
    }
    for (pair_index, pair) in events.chunks_exact(2).enumerate() {
        if no_action_pair_indices.contains(&pair_index) {
            continue;
        }
        let open = &pair[0];
        let close = &pair[1];
        assert_eq!(open["phase"], json!("open"));
        assert_eq!(close["phase"], json!("close"));
        for event in [open, close] {
            let turnover = event["turnover"].as_f64().expect("non-zero turnover");
            let equity_before_trade = event["equity_before_trade"]
                .as_f64()
                .expect("equity before trade");
            let expected_cost = equity_before_trade * turnover * (0.001 + 0.0005);
            let actual_cost = event["trade_cost"].as_f64().expect("trade cost");
            assert!(turnover > 0.0, "both entry and exit must trade");
            assert!((actual_cost - expected_cost).abs() < 1e-12);
        }
        assert_eq!(close["actions"][0]["action"], json!("flatten"));
        assert_eq!(close["active_positions"], json!(0));
        assert_eq!(close["gross_exposure"], json!(0.0));
    }
}

fn assert_dynamic_timeline(candidate: &Value, no_action_pair_indices: &[usize]) {
    assert_dynamic_timeline_for(
        candidate,
        "position_decision_same_session_contract:single_backtest:fixed",
        no_action_pair_indices,
    );
}

fn execution_identity(candidate: &Value) -> Value {
    let identity = candidate["execution_identity"].clone();
    let fields = identity
        .as_object()
        .expect("complete sealed execution identity")
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>();
    assert_eq!(
        fields,
        [
            "bar_time_contract_hash",
            "candidate_id",
            "decision_stream_id",
            "engine_request_hash",
            "execution_stream_id",
            "market_data_bundle_content_hash",
            "stream_graph_hash",
        ]
        .into_iter()
        .map(str::to_string)
        .collect()
    );
    identity
}

fn canonical_value_hash(value: &Value) -> String {
    format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(value).expect("canonical identity JSON"))
    )
}

fn expected_execution_identity(request: &Value, manifest: &MarketDataBundleV3) -> Value {
    json!({
        "candidate_id": request["strategy"]["strategy_id"],
        "engine_request_hash": request["request_hash"],
        "market_data_bundle_content_hash": manifest.seal.content_hash,
        "bar_time_contract_hash": canonical_value_hash(
            &request["data_requirements"]["bar_time"]
        ),
        "stream_graph_hash": canonical_value_hash(&json!({
            "streams": request["data_requirements"]["bar_time"]["streams"],
            "binding": request["strategy"]["stream_binding"]
        })),
        "execution_stream_id": "execution_1d",
        "decision_stream_id": "execution_1d"
    })
}

fn assert_public_signed_targets(command: EngineServiceCommand) {
    let (_output, manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let request = dynamic_target_request(&manifest, true);
    let expected_identity = expected_execution_identity(&request, &manifest);
    let response = execute_request(command, request, &manifest, &root);
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "dynamic target service failed: {:?}",
        response.error
    );
    let result = response.result.expect("dynamic target result");
    let candidate = candidate_result(&result, command);
    assert_dynamic_timeline(candidate, &[0]);
    let events = candidate["timeline"]["events"]
        .as_array()
        .expect("timeline events");
    let targets = [1usize, 2, 3]
        .into_iter()
        .map(|pair| {
            events[pair * 2]["actions"][0]["target_weights"]["SNDK"]
                .as_f64()
                .expect("signed target")
        })
        .collect::<Vec<_>>();
    assert_eq!(targets, [-1.0, 1.0, 1.0]);
    assert_eq!(execution_identity(candidate), expected_identity);
}

fn assert_signed_target_candidate(
    candidate: &Value,
    request: &Value,
    manifest: &MarketDataBundleV3,
    symbol: &str,
) {
    let candidate_id = request["strategy"]["strategy_id"]
        .as_str()
        .expect("generic candidate id");
    assert_dynamic_timeline_for(candidate, candidate_id, &[0]);
    let events = candidate["timeline"]["events"]
        .as_array()
        .expect("generic timeline events");
    let targets = [1usize, 2, 3]
        .into_iter()
        .map(|pair| {
            events[pair * 2]["actions"][0]["target_weights"][symbol]
                .as_f64()
                .expect("generic signed target")
        })
        .collect::<Vec<_>>();
    assert_eq!(targets, [-1.0, 1.0, 1.0]);
    assert_eq!(
        execution_identity(candidate),
        expected_execution_identity(request, manifest)
    );
}

fn assert_generic_public_signed_targets(command: EngineServiceCommand) {
    let (_output, manifest, root) = seal_generic_variant(ReferenceVariant::Baseline);
    let base = generic_dynamic_target_request(&manifest);
    let requests = match command {
        EngineServiceCommand::ExecuteEngineRequest => vec![base],
        EngineServiceCommand::ExecuteEngineRequestBatch => vec![
            raw_candidate_variant(base.clone(), "generic_a", 0.35),
            raw_candidate_variant(base, "generic_b", -0.35),
        ],
        _ => unreachable!(),
    };
    let response = execute_requests(command, requests.clone(), &manifest, &root);
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "generic dynamic target service failed: {:?}",
        response.error
    );
    let result = response.result.expect("generic dynamic target result");
    let candidates = candidate_results(&result, command);
    assert_eq!(candidates.len(), requests.len());
    for (candidate, request) in candidates.iter().zip(&requests) {
        assert_signed_target_candidate(candidate, request, &manifest, "GENERIC_TARGET");
        let golden = generic_golden_fixture();
        let expected = golden["expected_signed_targets"]
            .as_array()
            .expect("generic signed target Golden")
            .iter()
            .map(|value| value.as_f64().expect("finite Golden target"))
            .collect::<Vec<_>>();
        let events = candidate["timeline"]["events"]
            .as_array()
            .expect("generic timeline events");
        let actual = [1usize, 2, 3]
            .into_iter()
            .map(|pair| {
                events[pair * 2]["actions"][0]["target_weights"]["GENERIC_TARGET"]
                    .as_f64()
                    .expect("generic signed target")
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }
}

fn assert_public_no_action(variant: ReferenceVariant, command: EngineServiceCommand) {
    let (_output, manifest, root) = seal_variant(variant);
    let response = execute_request(
        command,
        dynamic_target_request(&manifest, true),
        &manifest,
        &root,
    );
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "{variant:?} failed: {:?}",
        response.error
    );
    let result = response.result.expect("dynamic target result");
    assert_dynamic_timeline(candidate_result(&result, command), &[0, 3]);
}

fn assert_short_contract_layers(request: &Value, manifest: &MarketDataBundleV3, root: &Path) {
    assert_eq!(
        request["strategy"]["profile_contract"]["allow_short"],
        false
    );
    assert_eq!(request["simulation"]["risk"]["allow_short"], false);
    assert_eq!(request["simulation"]["risk"]["long_short"], "long_only");
    assert_eq!(request["simulation"]["account"]["account_type"], "cash");
    assert_eq!(request["simulation"]["account"]["leverage_limit"], 1.0);
    assert_eq!(
        request["strategy"]["decision_plan"]["signals"]["position_decision"]["field"],
        "kospi_return"
    );
    assert_eq!(
        request["strategy"]["decision_plan"]["allocation"]["short_weight"],
        -1.0
    );
    assert_eq!(
        request["simulation"]["fill_model"]["actions"][0]["action"],
        "apply_position_decision"
    );

    let reference = manifest
        .tables
        .reference_rows
        .get("kospi_close")
        .expect("sealed target source table");
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(root.join(&reference.path)).expect("sealed target source"),
    )
    .expect("target source reader");
    let value_index = builder.schema().index_of("value").expect("value field");
    let mut values = Vec::new();
    for batch in builder.build().expect("target source batches") {
        let batch = batch.expect("target source batch");
        let column = batch
            .column(value_index)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("target source values");
        values.extend((0..column.len()).map(|row| column.value(row)));
    }
    assert!(
        values.windows(2).any(|pair| {
            let target = pair[1] / pair[0] - 1.0;
            target.is_finite() && target < 0.0
        }),
        "sealed source-domain fixture must produce a finite negative dynamic target"
    );
}

fn execute_with_artifact_probe(
    command: EngineServiceCommand,
    requests: Vec<Value>,
    manifest: &MarketDataBundleV3,
    bundle_root: &Path,
) -> EngineServiceResponse {
    let artifacts = tempfile::tempdir().expect("artifact probe tempdir");
    let mut payload = execution_payload_many(command, requests, manifest, bundle_root);
    payload["artifact_output_dir"] = json!(artifacts.path());
    payload["artifact_run_id"] = json!("dynamic-short-red-artifact-probe");
    let response = handle_engine_service_request(service_request(command, None, payload));
    assert!(
        std::fs::read_dir(artifacts.path())
            .expect("artifact probe directory")
            .next()
            .is_none(),
        "rejected dynamic target request must not publish artifacts"
    );
    response
}

fn assert_dynamic_action_short_error(command: EngineServiceCommand) {
    let (_output, manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let first = dynamic_target_request(&manifest, false);
    assert_short_contract_layers(&first, &manifest, &root);

    let response = match command {
        EngineServiceCommand::ValidateEngineRequest => {
            handle_engine_service_request(service_request(command, None, first))
        }
        EngineServiceCommand::ExecuteEngineRequest => {
            execute_with_artifact_probe(command, vec![first], &manifest, &root)
        }
        EngineServiceCommand::ExecuteEngineRequestBatch => {
            let second = raw_candidate_variant(
                dynamic_target_request(&manifest, false),
                "risk_probe_b",
                -0.25,
            );
            assert_short_contract_layers(&second, &manifest, &root);
            execute_with_artifact_probe(command, vec![first, second], &manifest, &root)
        }
        _ => unreachable!(),
    };
    assert_typed_error(response, NEGATIVE_TARGET_SHORT_FORBIDDEN);
}

fn assert_engine_request_short_error(command: EngineServiceCommand) {
    let (_output, manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let request = supported_negative_target_request(&manifest);
    assert_eq!(
        request["strategy"]["profile_contract"]["allow_short"],
        false
    );
    assert_eq!(request["simulation"]["risk"]["allow_short"], false);
    assert_eq!(request["simulation"]["risk"]["long_short"], "long_only");
    assert_eq!(request["simulation"]["account"]["account_type"], "cash");
    assert_typed_error(
        execute_request(command, request, &manifest, &root),
        NEGATIVE_TARGET_SHORT_FORBIDDEN,
    );
}

fn assert_supported_no_action_boundary(
    variant: ReferenceVariant,
    no_action_pair_index: usize,
    command: EngineServiceCommand,
) {
    let (_output, manifest, root) = seal_variant(variant);
    let request = supported_no_action_probe_request(&manifest);
    let response = execute_request(command, request, &manifest, &root);
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "supported target-series no-action boundary failed: {:?}",
        response.error
    );
    let result = response.result.expect("supported target-series result");
    let candidate = candidate_result(&result, command);
    let events = candidate["timeline"]["events"]
        .as_array()
        .expect("trusted target-series timeline");
    no_action_pair_is_flat(events, no_action_pair_index);
    if no_action_pair_index > 1 {
        let previous_open = &events[(no_action_pair_index - 1) * 2];
        assert!(
            previous_open["actions"]
                .as_array()
                .is_some_and(|actions| !actions.is_empty()),
            "the no-action row must follow an exercised target row"
        );
        assert_eq!(previous_open["active_positions"], json!(0));
    }
}

fn assert_supported_execution_identity(command: EngineServiceCommand) {
    let (_output, manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let request = supported_success_request(&manifest);
    let expected_identity = expected_execution_identity(&request, &manifest);
    let response = execute_request(command, request, &manifest, &root);
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "supported identity probe failed: {:?}",
        response.error
    );
    let result = response.result.expect("supported identity result");
    assert_eq!(
        execution_identity(candidate_result(&result, command)),
        expected_identity
    );
}

fn assert_two_candidate_batch_isolation_and_identity() {
    let (_output, manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let requests = supported_candidate_pair(&manifest);
    let request_by_id = requests
        .iter()
        .map(|request| {
            (
                request["strategy"]["strategy_id"]
                    .as_str()
                    .expect("strategy id")
                    .to_string(),
                request.clone(),
            )
        })
        .collect::<BTreeMap<_, _>>();

    let mut standalone = BTreeMap::new();
    for request in &requests {
        let response = execute_request(
            EngineServiceCommand::ExecuteEngineRequest,
            request.clone(),
            &manifest,
            &root,
        );
        assert_eq!(
            response.status,
            EngineServiceStatus::Ok,
            "standalone identity candidate failed: {:?}",
            response.error
        );
        let result = response.result.expect("standalone candidate result");
        let candidate = candidate_result(&result, EngineServiceCommand::ExecuteEngineRequest);
        standalone.insert(
            candidate["candidate_id"]
                .as_str()
                .expect("standalone candidate id")
                .to_string(),
            candidate.clone(),
        );
    }

    for ordered_requests in [
        requests.clone(),
        requests.iter().cloned().rev().collect::<Vec<_>>(),
    ] {
        let expected_order = ordered_requests
            .iter()
            .map(|request| request["strategy"]["strategy_id"].clone())
            .collect::<Vec<_>>();
        let response = execute_requests(
            EngineServiceCommand::ExecuteEngineRequestBatch,
            ordered_requests,
            &manifest,
            &root,
        );
        assert_eq!(
            response.status,
            EngineServiceStatus::Ok,
            "two-candidate batch failed: {:?}",
            response.error
        );
        let result = response.result.expect("two-candidate batch result");
        let batch = candidate_results(&result, EngineServiceCommand::ExecuteEngineRequestBatch);
        assert_eq!(
            batch
                .iter()
                .map(|candidate| candidate["candidate_id"].clone())
                .collect::<Vec<_>>(),
            expected_order,
            "batch result order must follow request order"
        );
        let batch_by_id = candidates_by_id(batch);
        assert_eq!(batch_by_id.len(), 2);
        for (candidate_id, standalone_candidate) in &standalone {
            let batch_candidate = &batch_by_id[candidate_id];
            assert_eq!(
                batch_candidate, standalone_candidate,
                "batch candidate behavior diverged from standalone: {candidate_id}"
            );
            let request = &request_by_id[candidate_id];
            let expected_identity = expected_execution_identity(request, &manifest);
            assert_eq!(execution_identity(standalone_candidate), expected_identity);
            assert_eq!(execution_identity(batch_candidate), expected_identity);
        }
    }
}

fn assert_execution_identity_mismatch_is_atomic(
    command: EngineServiceCommand,
    mismatch: ExecutionIdentityMismatch,
) {
    let (_output, manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let mut requests = supported_candidate_pair(&manifest);
    match mismatch {
        ExecutionIdentityMismatch::SealedBundleContent => {
            let execution_path = root.join(&manifest.tables.execution_rows.path);
            tamper_sealed_execution_content(&execution_path);
        }
        _ => {
            let index = if command == EngineServiceCommand::ExecuteEngineRequest {
                0
            } else {
                1
            };
            requests[index] = request_with_identity_mismatch(requests[index].clone(), mismatch);
            if !matches!(mismatch, ExecutionIdentityMismatch::RequestHash) {
                serde_json::from_value::<EngineRequestV2>(requests[index].clone())
                    .expect("identity mismatch request must deserialize")
                    .validate()
                    .expect("identity mismatch request must pass request semantics");
            }
        }
    }
    let request_orders = if command == EngineServiceCommand::ExecuteEngineRequest {
        requests.truncate(1);
        vec![requests]
    } else {
        vec![
            requests.clone(),
            requests.into_iter().rev().collect::<Vec<_>>(),
        ]
    };
    for ordered_requests in request_orders {
        assert_typed_error(
            execute_with_artifact_probe(command, ordered_requests, &manifest, &root),
            SEALED_EXECUTION_IDENTITY_MISMATCH,
        );
    }
}

fn tamper_sealed_execution_content(path: &Path) {
    let replacement = path.with_extension("tampered.parquet");
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(path).expect("sealed execution table"))
            .expect("sealed execution reader");
    let schema = builder.schema().clone();
    let close_index = schema.index_of("close").expect("execution close column");
    let mut writer = ArrowWriter::try_new(
        File::create(&replacement).expect("tampered execution target"),
        Arc::clone(&schema),
        None,
    )
    .expect("tampered execution writer");
    let mut changed = false;
    for batch in builder.build().expect("sealed execution batches") {
        let batch = batch.expect("sealed execution batch");
        let mut columns = batch.columns().to_vec();
        if !changed && batch.num_rows() > 0 {
            let close = batch
                .column(close_index)
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("execution close values");
            let mut values = (0..close.len())
                .map(|row| close.value(row))
                .collect::<Vec<_>>();
            values[0] += 0.125;
            columns[close_index] = Arc::new(Float64Array::from(values)) as ArrayRef;
            changed = true;
        }
        let rewritten =
            RecordBatch::try_new(Arc::clone(&schema), columns).expect("tampered execution batch");
        writer
            .write(&rewritten)
            .expect("write tampered execution batch");
    }
    assert!(changed, "sealed execution table must contain a row");
    writer.close().expect("close tampered execution writer");
    std::fs::remove_file(path).expect("remove original sealed execution table");
    std::fs::rename(replacement, path).expect("install tampered execution table");
}

fn assert_tampered_eligibility_proof_error(command: EngineServiceCommand) {
    let (_output, mut manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let request = supported_success_request(&manifest);
    manifest
        .tables
        .eligibility_mapping
        .as_mut()
        .expect("sealed eligibility proof")
        .logical_rows_hash = "0".repeat(64);
    assert_typed_error(
        execute_request(command, request, &manifest, &root),
        SEALED_EXECUTION_IDENTITY_MISMATCH,
    );
}

fn assert_reference_identity_error(command: EngineServiceCommand, remove_identity: bool) {
    let (_output, manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let mut request = supported_identity_probe_request(&manifest);
    if remove_identity {
        request["data_requirements"]["external_features"] = json!([]);
    } else {
        request["data_requirements"]["external_features"][0]["field"] = json!("open");
    }
    assert_typed_error(
        execute_request(command, rehash_typed_request(request), &manifest, &root),
        SEALED_EXECUTION_IDENTITY_MISMATCH,
    );
}

fn assert_ordinary_offset_zero_error(command: EngineServiceCommand) {
    let (_output, manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let mut request = supported_identity_probe_request(&manifest);
    request["simulation"]["fill_model"]["actions"] = json!([
        {"signal": "entry", "offset_bars": 0, "price": "open", "action": "flatten"},
        {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"}
    ]);
    assert_typed_error(
        execute_request(command, rehash_typed_request(request), &manifest, &root),
        PRE_SESSION_DEPENDENCY_PROOF_INVALID,
    );
}

#[test]
fn rust_seal_locks_cutoff_equality_after_cutoff_and_missing_without_carry() {
    let (_equal_output, equal_manifest, equal_root) =
        seal_variant(ReferenceVariant::AvailableEqualCutoffJulyFifth);
    let equal =
        mapping_evidence(&equal_manifest, &equal_root, "2024-07-05").expect("equality mapping");
    assert!(equal.eligible);
    assert_eq!(equal.reason, "eligible_available_by_cutoff");
    assert_eq!(equal.order_cutoff_ns, Some(equal.selected_available_ns));
    assert!(equal.order_cutoff_ns < equal.destination_open_ns);

    let (_after_output, after_manifest, after_root) =
        seal_variant(ReferenceVariant::AvailableAfterCutoffJulyFifth);
    let after =
        mapping_evidence(&after_manifest, &after_root, "2024-07-05").expect("after-cutoff mapping");
    assert!(!after.eligible);
    assert_eq!(after.reason, "available_after_cutoff");
    assert!(after.order_cutoff_ns.is_some());
    assert!(after.selected_available_ns > after.order_cutoff_ns.unwrap());
    assert!(after.order_cutoff_ns < after.destination_open_ns);

    let (_missing_output, missing_manifest, missing_root) =
        seal_variant(ReferenceVariant::MissingJulyFifth);
    assert!(mapping_evidence(&missing_manifest, &missing_root, "2024-07-05").is_none());
}

#[test]
fn generic_sealed_fixture_has_distinct_provider_venue_symbol_and_feature_identity() {
    let (_output, manifest, root) = seal_generic_variant(ReferenceVariant::Baseline);
    let golden = generic_golden_fixture();
    assert_eq!(
        manifest.execution_stream.symbols,
        [golden["execution_symbol"]
            .as_str()
            .expect("execution symbol")]
    );
    assert_eq!(
        manifest.execution_stream.provider_id,
        golden["provider_id"].as_str().expect("provider id")
    );
    assert_eq!(
        manifest.execution_stream.connector_id,
        golden["connector_id"].as_str().expect("connector id")
    );
    assert_eq!(
        manifest.execution_stream.calendar_id,
        golden["execution_calendar_id"]
            .as_str()
            .expect("execution calendar")
    );
    let reference = manifest
        .reference_streams
        .first()
        .expect("generic sealed reference");
    assert_eq!(
        reference.feature_id,
        golden["reference_feature_id"]
            .as_str()
            .expect("reference feature")
    );
    assert_eq!(
        reference.calendar_id,
        golden["reference_calendar_id"]
            .as_str()
            .expect("reference calendar")
    );
    assert_eq!(reference.timezone, "Asia/Tokyo");
    assert_eq!(
        manifest.mapping_derivation_policy.destination_calendar_id,
        golden["execution_calendar_id"]
            .as_str()
            .expect("destination calendar")
    );

    let serialized = serde_json::to_string(&manifest)
        .expect("generic sealed manifest JSON")
        .to_ascii_lowercase();
    for example_identifier in golden["forbidden_example_identifiers"]
        .as_array()
        .expect("forbidden example identifiers")
    {
        let example_identifier = example_identifier
            .as_str()
            .expect("forbidden example identifier");
        assert!(
            !serialized.contains(example_identifier),
            "generic sealed manifest leaked example identifier {example_identifier}"
        );
    }
    assert_parquet_string_column_all(
        &root.join(&manifest.tables.execution_rows.path),
        "symbol",
        golden["execution_symbol"]
            .as_str()
            .expect("execution symbol"),
    );
    assert_parquet_string_column_all(
        &root.join(&manifest.tables.reference_rows["regional_market_close"].path),
        "feature_id",
        golden["reference_feature_id"]
            .as_str()
            .expect("reference feature"),
    );
    assert_parquet_string_column_all(
        &root.join(&manifest.tables.reference_rows["regional_market_close"].path),
        "symbol",
        golden["reference_symbol"]
            .as_str()
            .expect("reference symbol"),
    );
}

#[test]
fn official_timeline_primitive_is_flat_on_an_empty_session_and_charges_both_legs() {
    let symbol = "GENERIC_TARGET";
    let config = TimelineAccountingConfig {
        starting_equity: 100.0,
        cost_rate: 0.0015,
        allow_short: true,
        session_label_by_event_time: [
            ("2024-03-11T13:30:00Z", "2024-03-11"),
            ("2024-03-11T20:00:00Z", "2024-03-11"),
            ("2024-03-12T13:30:00Z", "2024-03-12"),
            ("2024-03-12T20:00:00Z", "2024-03-12"),
        ]
        .into_iter()
        .map(|(event_time, session)| (event_time.to_string(), session.to_string()))
        .collect(),
        simulated_account: SimulatedAccountConfig {
            account_type: SimulatedAccountType::Margin,
            allow_short_borrow: true,
            ..SimulatedAccountConfig::default()
        },
        ..TimelineAccountingConfig::default()
    };
    let summary = run_timeline_accounting(TimelineAccountingInput {
        config,
        checkpoints: vec![
            TimelineCheckpointInput {
                date: "2024-03-11T13:30:00Z".to_string(),
                phase: "open".to_string(),
                returns: BTreeMap::new(),
                actions: vec![TimelineActionInput {
                    action: "set_target_weights".to_string(),
                    target_weights: weights(symbol, -0.4),
                    reason: Some("generic signed target".to_string()),
                }],
            },
            TimelineCheckpointInput {
                date: "2024-03-11T20:00:00Z".to_string(),
                phase: "close".to_string(),
                returns: weights(symbol, 0.0),
                actions: vec![TimelineActionInput {
                    action: "flatten".to_string(),
                    target_weights: BTreeMap::new(),
                    reason: Some("same-session close".to_string()),
                }],
            },
            TimelineCheckpointInput {
                date: "2024-03-12T13:30:00Z".to_string(),
                phase: "open".to_string(),
                returns: BTreeMap::new(),
                actions: Vec::new(),
            },
            TimelineCheckpointInput {
                date: "2024-03-12T20:00:00Z".to_string(),
                phase: "close".to_string(),
                returns: BTreeMap::new(),
                actions: Vec::new(),
            },
        ],
    })
    .expect("official timeline accounting primitive");

    assert_eq!(summary.events.len(), 4);
    for event in &summary.events[0..2] {
        let expected = event.equity_before_trade * event.turnover * 0.0015;
        assert!((event.trade_cost - expected).abs() < 1e-12);
        assert!(event.turnover > 0.0);
    }
    for event in &summary.events[2..4] {
        assert!(event.actions.is_empty());
        assert!(event.target_weights.is_empty());
        assert_eq!(event.active_positions, 0);
        assert_eq!(event.gross_exposure, 0.0);
        assert_eq!(event.turnover, 0.0);
        assert_eq!(event.trade_cost, 0.0);
    }
}

#[test]
fn eligible_infinite_position_weight_fails_instead_of_becoming_no_action() {
    let error = run_single_asset_position_decision_batch(SingleAssetPositionDecisionBatchInput {
        config: TimelineAccountingConfig::default(),
        asset: "GENERIC_TARGET".to_string(),
        dates: vec!["2024-03-11".to_string()],
        open: vec![100.0],
        close: vec![101.0],
        include_full_results: true,
        artifact_output_dir: None,
        artifact_run_id: None,
        candidates: vec![SingleAssetPositionDecisionCandidateInput {
            candidate_id: "infinite_target:single_backtest:fixed".to_string(),
            resolved_params: BTreeMap::new(),
            entry_signal: vec![true],
            position_weight_series: vec![f64::INFINITY],
            hold_same_direction: false,
        }],
    })
    .expect_err("eligible infinite target must fail closed");
    assert_eq!(
        error.to_string(),
        "dynamic target weight must be finite or NaN at row 0"
    );
}

#[test]
fn production_sources_do_not_branch_on_the_cross_market_example_ids() {
    for source in [
        include_str!("../src/engine_request.rs"),
        include_str!("../src/engine_runtime.rs"),
        include_str!("../src/signal_timeline.rs"),
        include_str!("../src/timeline.rs"),
    ] {
        let production = source.split("#[cfg(test)]").next().unwrap_or(source);
        let production = production.to_ascii_lowercase();
        assert!(!production.contains("kospi"));
        assert!(!production.contains("sndk"));
    }
}

#[test]
fn single_public_service_locks_the_complete_sealed_execution_identity() {
    assert_supported_execution_identity(EngineServiceCommand::ExecuteEngineRequest);
}

#[test]
fn batch_public_service_locks_the_complete_sealed_execution_identity() {
    assert_supported_execution_identity(EngineServiceCommand::ExecuteEngineRequestBatch);
}

#[test]
fn two_candidate_batch_is_order_independent_and_identity_isolated() {
    assert_two_candidate_batch_isolation_and_identity();
}

#[test]
fn single_request_hash_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequest,
        ExecutionIdentityMismatch::RequestHash,
    );
}

#[test]
fn batch_request_hash_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        ExecutionIdentityMismatch::RequestHash,
    );
}

#[test]
fn single_bar_time_contract_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequest,
        ExecutionIdentityMismatch::BarTimeContract,
    );
}

#[test]
fn batch_bar_time_contract_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        ExecutionIdentityMismatch::BarTimeContract,
    );
}

#[test]
fn single_stream_graph_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequest,
        ExecutionIdentityMismatch::StreamGraph,
    );
}

#[test]
fn batch_stream_graph_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        ExecutionIdentityMismatch::StreamGraph,
    );
}

#[test]
fn single_execution_stream_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequest,
        ExecutionIdentityMismatch::ExecutionStream,
    );
}

#[test]
fn batch_execution_stream_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        ExecutionIdentityMismatch::ExecutionStream,
    );
}

#[test]
fn single_decision_stream_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequest,
        ExecutionIdentityMismatch::DecisionStream,
    );
}

#[test]
fn batch_decision_stream_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        ExecutionIdentityMismatch::DecisionStream,
    );
}

#[test]
fn single_sealed_bundle_content_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequest,
        ExecutionIdentityMismatch::SealedBundleContent,
    );
}

#[test]
fn batch_sealed_bundle_content_mismatch_is_typed_rejected_before_execution() {
    assert_execution_identity_mismatch_is_atomic(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        ExecutionIdentityMismatch::SealedBundleContent,
    );
}

#[test]
fn public_validate_command_accepts_the_dynamic_action_contract() {
    let (_output, manifest, _root) = seal_variant(ReferenceVariant::Baseline);
    let request = dynamic_target_request(&manifest, true);
    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ValidateEngineRequest,
        None,
        request.clone(),
    ));

    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "dynamic action contract failed: {:?}",
        response.error
    );
    assert_eq!(
        response.result.expect("validation result")["request_hash"],
        request["request_hash"]
    );
}

#[test]
fn retired_direct_target_action_is_not_a_public_engine_request_variant() {
    let (_output, manifest, _root) = seal_variant(ReferenceVariant::Baseline);
    let mut request = dynamic_target_request(&manifest, true);
    let retired_action = ["apply", "target", "weight"].join("_");
    request["strategy"]["decision_plan"]["required_actions"][0] = json!(retired_action.clone());
    request["simulation"]["fill_model"]["actions"][0]["action"] = json!(retired_action);
    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ValidateEngineRequest,
        None,
        rehash_raw_request(request),
    ));

    assert_eq!(response.status, EngineServiceStatus::Error);
    assert!(response.result.is_none());
    assert!(response
        .error
        .expect("retired action error")
        .message
        .contains("unknown variant"));
}

#[test]
fn public_validate_dynamic_negative_target_is_typed_rejected_when_short_is_forbidden() {
    assert_dynamic_action_short_error(EngineServiceCommand::ValidateEngineRequest);
}

#[test]
fn public_single_dynamic_negative_target_is_typed_rejected_when_short_is_forbidden() {
    assert_dynamic_action_short_error(EngineServiceCommand::ExecuteEngineRequest);
}

#[test]
fn public_batch_dynamic_negative_target_is_typed_rejected_when_short_is_forbidden() {
    assert_dynamic_action_short_error(EngineServiceCommand::ExecuteEngineRequestBatch);
}

#[test]
fn public_single_service_applies_signed_targets_skips_nan_and_flattens() {
    assert_public_signed_targets(EngineServiceCommand::ExecuteEngineRequest);
}

#[test]
fn public_batch_service_applies_signed_targets_skips_nan_and_flattens() {
    assert_public_signed_targets(EngineServiceCommand::ExecuteEngineRequestBatch);
}

#[test]
fn public_single_service_ineligible_session_is_no_action_without_carry() {
    assert_public_no_action(
        ReferenceVariant::AvailableAfterCutoffJulyFifth,
        EngineServiceCommand::ExecuteEngineRequest,
    );
}

#[test]
fn public_batch_service_ineligible_session_is_no_action_without_carry() {
    assert_public_no_action(
        ReferenceVariant::AvailableAfterCutoffJulyFifth,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    );
}

#[test]
fn public_single_service_missing_session_is_no_action_without_carry() {
    assert_public_no_action(
        ReferenceVariant::MissingJulyFifth,
        EngineServiceCommand::ExecuteEngineRequest,
    );
}

#[test]
fn public_batch_service_missing_session_is_no_action_without_carry() {
    assert_public_no_action(
        ReferenceVariant::MissingJulyFifth,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    );
}

#[test]
fn single_supported_target_series_nan_is_no_action() {
    assert_supported_no_action_boundary(
        ReferenceVariant::Baseline,
        1,
        EngineServiceCommand::ExecuteEngineRequest,
    );
}

#[test]
fn batch_supported_target_series_nan_is_no_action() {
    assert_supported_no_action_boundary(
        ReferenceVariant::Baseline,
        1,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    );
}

#[test]
fn single_supported_target_series_ineligible_is_no_action_without_carry() {
    assert_supported_no_action_boundary(
        ReferenceVariant::AvailableAfterCutoffJulyThird,
        3,
        EngineServiceCommand::ExecuteEngineRequest,
    );
}

#[test]
fn batch_supported_target_series_ineligible_is_no_action_without_carry() {
    assert_supported_no_action_boundary(
        ReferenceVariant::AvailableAfterCutoffJulyThird,
        3,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    );
}

#[test]
fn single_supported_target_series_missing_is_no_action_without_carry() {
    assert_supported_no_action_boundary(
        ReferenceVariant::MissingJulyThird,
        3,
        EngineServiceCommand::ExecuteEngineRequest,
    );
}

#[test]
fn batch_supported_target_series_missing_is_no_action_without_carry() {
    assert_supported_no_action_boundary(
        ReferenceVariant::MissingJulyThird,
        3,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    );
}

#[test]
fn public_timeline_service_uses_a_stable_short_forbidden_error_code() {
    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::Execute,
        Some(EngineOperation::TimelineAccounting),
        json!({
            "config": {
                "starting_equity": 100.0,
                "cost_rate": 0.0015,
                "max_gross_exposure": 1.0,
                "allow_short": false
            },
            "checkpoints": [
                {
                    "date": "2024-03-11T13:30:00Z",
                    "phase": "open",
                    "returns": {},
                    "actions": [
                        {
                            "action": "set_target_weights",
                            "target_weights": {"GENERIC_TARGET": -0.4}
                        }
                    ]
                }
            ]
        }),
    ));
    assert_typed_error(response, NEGATIVE_TARGET_SHORT_FORBIDDEN);
}

#[test]
fn single_negative_target_is_typed_rejected_when_short_is_forbidden() {
    assert_engine_request_short_error(EngineServiceCommand::ExecuteEngineRequest);
}

#[test]
fn batch_negative_target_is_typed_rejected_when_short_is_forbidden() {
    assert_engine_request_short_error(EngineServiceCommand::ExecuteEngineRequestBatch);
}

fn assert_runtime_discovered_negative_dynamic_target_short_code(command: EngineServiceCommand) {
    let (_output, manifest, root) = seal_variant(ReferenceVariant::Baseline);
    let first = runtime_negative_dynamic_target_request(&manifest);
    let requests = if matches!(command, EngineServiceCommand::ExecuteEngineRequestBatch) {
        vec![
            raw_candidate_variant(first.clone(), "runtime_short_a", 0.25),
            raw_candidate_variant(first, "runtime_short_b", 0.75),
        ]
    } else {
        vec![first]
    };
    assert_typed_error(
        execute_with_artifact_probe(command, requests, &manifest, &root),
        NEGATIVE_TARGET_SHORT_FORBIDDEN,
    );
}

#[test]
fn review_single_runtime_discovered_negative_dynamic_target_keeps_stable_short_code() {
    assert_runtime_discovered_negative_dynamic_target_short_code(
        EngineServiceCommand::ExecuteEngineRequest,
    );
}

#[test]
fn review_batch_runtime_discovered_negative_dynamic_target_keeps_stable_short_code() {
    assert_runtime_discovered_negative_dynamic_target_short_code(
        EngineServiceCommand::ExecuteEngineRequestBatch,
    );
}

#[test]
fn single_missing_reference_identity_is_typed_rejected_before_execution() {
    assert_reference_identity_error(EngineServiceCommand::ExecuteEngineRequest, true);
}

#[test]
fn batch_missing_reference_identity_is_typed_rejected_before_execution() {
    assert_reference_identity_error(EngineServiceCommand::ExecuteEngineRequestBatch, true);
}

#[test]
fn single_tampered_reference_identity_is_typed_rejected_before_execution() {
    assert_reference_identity_error(EngineServiceCommand::ExecuteEngineRequest, false);
}

#[test]
fn batch_tampered_reference_identity_is_typed_rejected_before_execution() {
    assert_reference_identity_error(EngineServiceCommand::ExecuteEngineRequestBatch, false);
}

#[test]
fn single_tampered_eligibility_proof_is_typed_rejected_before_execution() {
    assert_tampered_eligibility_proof_error(EngineServiceCommand::ExecuteEngineRequest);
}

#[test]
fn batch_tampered_eligibility_proof_is_typed_rejected_before_execution() {
    assert_tampered_eligibility_proof_error(EngineServiceCommand::ExecuteEngineRequestBatch);
}

#[test]
fn single_ordinary_data_dependent_offset_zero_is_typed_rejected() {
    assert_ordinary_offset_zero_error(EngineServiceCommand::ExecuteEngineRequest);
}

#[test]
fn batch_ordinary_data_dependent_offset_zero_is_typed_rejected() {
    assert_ordinary_offset_zero_error(EngineServiceCommand::ExecuteEngineRequestBatch);
}

#[test]
fn non_kospi_non_sndk_request_uses_the_same_validate_service_contract() {
    let (_output, manifest, _root) = seal_generic_variant(ReferenceVariant::Baseline);
    let request = generic_dynamic_target_request(&manifest);
    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ValidateEngineRequest,
        None,
        request,
    ));
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "generic dynamic action failed: {:?}",
        response.error
    );
}

#[test]
fn non_kospi_non_sndk_sealed_fixture_executes_signed_targets_in_single_service() {
    assert_generic_public_signed_targets(EngineServiceCommand::ExecuteEngineRequest);
}

#[test]
fn non_kospi_non_sndk_sealed_fixture_executes_signed_targets_in_batch_service() {
    assert_generic_public_signed_targets(EngineServiceCommand::ExecuteEngineRequestBatch);
}
