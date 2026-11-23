use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::DateTime;
use lo2cin4bt_core::market_data_kernel::seal_market_data_bundle_v3_atomic_ingress;
use lo2cin4bt_core::{
    execute_engine_request_v3, EngineRequestExecutionV3Input, EngineRequestV2, MarketDataBundleV3,
    MarketDataBundleV3AtomicIngressSealInput, MarketDataBundleV3AtomicIngressSealRequest,
};
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

const ENGINE_REQUEST_FIXTURES: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const MARKET_DATA_BUNDLE_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const EXTERNAL_FEATURE_TIME_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/external-feature-time-v1.example.json"
);
const CASH_EVIDENCE_FIXTURE: &str = include_str!("fixtures/v230/cash-execution-evidence-v1.json");

fn timestamp(value: &str) -> i64 {
    DateTime::parse_from_rfc3339(value)
        .expect("RFC3339 timestamp")
        .timestamp_nanos_opt()
        .expect("timestamp nanos")
}

fn write_cash_evidence(path: &Path) {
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
        timestamp("2024-03-08T21:00:00Z"),
        timestamp("2024-03-11T20:00:00Z"),
        timestamp("2024-07-03T17:00:00Z"),
    ];
    let available = events.map(|value| value + 1_000_000_000);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![
                "sndk-20240308",
                "sndk-20240311",
                "sndk-20240703",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "execution_1d",
                "execution_1d",
                "execution_1d",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["SNDK", "SNDK", "SNDK"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["SNDK", "SNDK", "SNDK"])) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from_iter_values(events).with_timezone("UTC"))
                as ArrayRef,
            Arc::new(TimestampNanosecondArray::from_iter_values(available).with_timezone("UTC"))
                as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "2024-03-08",
                "2024-03-11",
                "2024-07-03",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["5000", "5100", "6000"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![2, 2, 2])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 1, 1])) as ArrayRef,
            Arc::new(StringArray::from(vec!["open", "open", "open"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["provider:fixture:SNDK:raw"; 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["raw_tradable"; 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["none"; 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["0", "100", "100"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![0, 0, 0])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 1, 1])) as ArrayRef,
            Arc::new(
                TimestampNanosecondArray::from_iter_values([events[0], events[0], events[1]])
                    .with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(StringArray::from(vec![
                "sndk-20240308",
                "sndk-20240308",
                "sndk-20240311",
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec!["provider:fixture:SNDK:volume"; 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["USD"; 3])) as ArrayRef,
            Arc::new(StringArray::from(vec!["resolver:fixture:SNDK:USD"; 3])) as ArrayRef,
            Arc::new(Int64Array::from(vec![2, 2, 2])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 1, 1])) as ArrayRef,
        ],
    )
    .expect("cash sidecar batch");
    let mut writer =
        ArrowWriter::try_new(File::create(path).expect("sidecar target"), schema, None)
            .expect("sidecar writer");
    writer.write(&batch).expect("write cash sidecar");
    writer.close().expect("close cash sidecar");
}

fn descriptor(
    root: &Path,
    path: &str,
    hash: &str,
    token: &str,
    rows: usize,
    windows: Value,
    feature: Option<Value>,
) -> Value {
    let mut value = json!({"artifact_root":root.to_string_lossy(),"artifact_relative_path":path,"content_hash":hash,
        "capability":{"ownership_token":token,"allocator_root":root.to_string_lossy(),"artifact_relative_path":path,"expected_hash":hash},
        "metadata_accounting":{"reserved_rows":rows,"reserved_encoded_bytes":4096,"reservation_phase":"before_python_materialization"},
        "provider_id":"fixture_provider","connector_id":"fixture_connector_v1","source_identity":{"kind":"fixture","id":token},"session_windows":windows,"calendar_rules_version":"fixture-2024-v1"});
    if let Some(feature) = feature {
        value["feature_spec"] = feature;
        value.as_object_mut().unwrap().remove("provider_id");
    }
    value
}

fn sealed_cash_bundle() -> (TempDir, MarketDataBundleV3, String) {
    let allocator = tempfile::tempdir().expect("cash bundle allocator");
    let tables = allocator.path().join("tables");
    std::fs::create_dir(&tables).expect("tables dir");
    let fixture_tables = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1/tables");
    for name in [
        "execution_rows.parquet",
        "reference_market_direction.parquet",
    ] {
        std::fs::copy(fixture_tables.join(name), tables.join(name)).expect("copy fixture table");
    }
    write_cash_evidence(&tables.join("cash_execution_evidence.parquet"));
    let output = tempfile::tempdir().expect("sealed bundle output");
    let publish_root = output.path().join("publish");
    std::fs::create_dir(&publish_root).expect("publish root");
    let file_hash = |path: &Path| {
        format!(
            "{:x}",
            Sha256::digest(std::fs::read(path).expect("source artifact"))
        )
    };
    let mut manifest_value: Value =
        serde_json::from_str(MARKET_DATA_BUNDLE_FIXTURE).expect("bundle manifest fixture");
    manifest_value["tables"]["cash_execution_evidence"] =
        serde_json::from_str::<Value>(CASH_EVIDENCE_FIXTURE).expect("cash evidence fixture")
            ["table"]
            .clone();
    manifest_value["lineage"]["source_units"]["cash_execution_evidence"] = json!([{"kind":"file_chunk","unit_id":"fixture-cash-evidence","ordinal":1,"logical_rows_hash":"0000000000000000000000000000000000000000000000000000000000000000"}]);
    let draft: MarketDataBundleV3 =
        serde_json::from_value(manifest_value).expect("draft cash bundle");
    let execution_windows = json!([
        {"session_label":"2024-03-08","open_timestamp":"2024-03-08T14:30:00Z","close_timestamp":"2024-03-08T21:00:00Z"},
        {"session_label":"2024-03-11","open_timestamp":"2024-03-11T13:30:00Z","close_timestamp":"2024-03-11T20:00:00Z"},
        {"session_label":"2024-07-03","open_timestamp":"2024-07-03T13:30:00Z","close_timestamp":"2024-07-03T17:00:00Z"},
        {"session_label":"2024-07-05","open_timestamp":"2024-07-05T13:30:00Z","close_timestamp":"2024-07-05T20:00:00Z"}]);
    let reference_windows = json!([
        {"session_label":"2024-03-08","open_timestamp":"2024-03-08T00:00:00Z","close_timestamp":"2024-03-08T06:30:00Z"},
        {"session_label":"2024-03-11","open_timestamp":"2024-03-11T00:00:00Z","close_timestamp":"2024-03-11T06:30:00Z"},
        {"session_label":"2024-07-03","open_timestamp":"2024-07-03T00:00:00Z","close_timestamp":"2024-07-03T06:30:00Z"},
        {"session_label":"2024-07-04","open_timestamp":"2024-07-04T00:00:00Z","close_timestamp":"2024-07-04T06:30:00Z"},
        {"session_label":"2024-07-05","open_timestamp":"2024-07-05T00:00:00Z","close_timestamp":"2024-07-05T06:30:00Z"}]);
    let exec_path = tables.join("execution_rows.parquet");
    let reference_path = tables.join("reference_market_direction.parquet");
    let cash_path = tables.join("cash_execution_evidence.parquet");
    let request_value = json!({"schema_version":"market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact":descriptor(allocator.path(),"tables/execution_rows.parquet",&file_hash(&exec_path),"vertical-execution",4,execution_windows,None),
        "reference_artifacts":[descriptor(allocator.path(),"tables/reference_market_direction.parquet",&file_hash(&reference_path),"vertical-reference",5,reference_windows,Some(json!({"schema_version":"external_feature_time.v1","feature_id":"reference_market_direction"})))],
        "cash_evidence_artifact":descriptor(allocator.path(),"tables/cash_execution_evidence.parquet",&file_hash(&cash_path),"vertical-cash",4,json!([{"session_label":"2024-03-08"}]),None),
        "aggregate_metadata":{"reserved_rows":9,"reserved_encoded_bytes":12288,"max_rows":32768,"max_encoded_bytes":67108864,"reservation_mode":"streaming_before_materialize"}});
    let request: MarketDataBundleV3AtomicIngressSealRequest =
        serde_json::from_value(request_value).expect("atomic cash seal request");
    let report =
        seal_market_data_bundle_v3_atomic_ingress(MarketDataBundleV3AtomicIngressSealInput {
            request,
            draft_manifest: draft,
            output_root: publish_root.to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("producer seal");
    assert_eq!(report.status, "pass");
    let bundle_root = report.bundle_root;
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&bundle_root).join("manifest.json"))
            .expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    (output, manifest, bundle_root)
}

fn request(target: Option<Value>) -> EngineRequestV2 {
    let fixtures: Value =
        serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("engine request fixtures");
    let mut value = fixtures["requests"][0].clone();
    value["strategy"]["strategy_profile_id"] = json!("selection_timing_portfolio");
    value["strategy"]["strategy_preset_id"] = json!("single_asset_signal");
    value["strategy"]["profile_contract"]["preset_id"] = json!("single_asset_signal");
    value["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    value["strategy"]["profile_contract"]["universe_scan"] = json!(false);
    value["strategy"]["profile_contract"]["entry_signal_defined"] = json!(true);
    value["strategy"]["profile_contract"]["exit_signal_defined"] = json!(true);
    value["strategy"]["profile_contract"]["allocation_method"] = json!("position_state");
    let mut signals = json!({"entry":{"field":"close","op":"gt","right":0.0},"exit":{"field":"close","op":"gt","right":1.0e20},"side":"long","target_weight":target.clone().unwrap_or(json!(1))});
    if target.is_none() {
        signals.as_object_mut().unwrap().remove("target_weight");
    }
    value["strategy"]["decision_plan"]["signals"] = signals;
    value["strategy"]["decision_plan"]["allocation"] =
        json!({"method":"position_state","cash_policy":"keep_unallocated_cash"});
    value["strategy"]["decision_plan"]["required_operations"] = json!(["gt", "lt"]);
    value["strategy"]["decision_plan"]["required_actions"] = json!(["enter", "exit"]);
    value["data_requirements"]["symbols"] = json!(["SNDK"]);
    value["data_requirements"]["start_date"] = json!("2024-03-08");
    value["data_requirements"]["end_date"] = json!("2024-07-05");
    let external_feature: Value = serde_json::from_str(EXTERNAL_FEATURE_TIME_FIXTURE)
        .expect("complete external feature time fixture");
    value["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    value["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    value["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    value["data_requirements"]["external_features"] = json!([external_feature]);
    value["workflow"]["window"] =
        json!({"history_start":"2024-03-08","start":"2024-03-11","end":"2024-07-05"});
    value["simulation"]["fill_model"]["timing"] = json!("timeline");
    value["simulation"]["fill_model"]["actions"] = json!([{"signal":"entry","offset_bars":1,"price":"open","action":"enter"},{"signal":"exit","offset_bars":1,"price":"open","action":"exit"}]);
    value["simulation"]["cash_quantity_capability"] = json!({"schema_version":"cash_quantity_execution.v1","model":"cash_spot_quantity","account_scope":"cash","position_scope":"long_only_netting","settlement_scope":"single_currency","base_currency":"USD","order_type":"market","time_in_force":"ioc","price_basis":"raw_tradable","price_scale":2,"quantity_scale":0,"money_scale":2,"price_increment":1,"quantity_increment":1,"money_increment":1,"rounding":"round_half_even","sizing_rounding":"floor_to_quantity_increment","fee_model":{"kind":"fixed_plus_notional_bps","fixed_fee_atoms":"0","notional_bps":0,"fee_currency":"USD"},"slippage_model":{"kind":"basis_points","bps":0},"settlement_currency_source":{"provider":"market-data","connector":"sealed-currency-v1","canonical_source_id":"instrument_currency","instrument":"SNDK","currency_field":"settlement_currency","source_identity":"resolver:fixture:SNDK:USD"},"raw_price_source":{"basis":"raw_tradable","instrument_price_field":"close","execution_price_field":"open","provider":"market-data","connector":"sealed-raw-v1","canonical_source_id":"execution_daily","source_identity":"provider:fixture:SNDK:raw","corporate_action_policy":"reject_if_unresolved"},"capacity_policy":{"kind":"prior_completed_bar","quantity_field":"volume","completed_at_field":"close_timestamp","source_id_field":"source_id","identity_field":"source_identity","max_fills_per_order":1}});
    value["simulation"]["account"]["starting_balance"] = json!(60.0);
    value["simulation"]["account"]["starting_balance_atoms"] = json!("6000");
    if let Some(simulation) = value["simulation"].as_object_mut() {
        simulation.remove("instrument_terms");
    }
    if let Some(account) = value["simulation"]["account"].as_object_mut() {
        account.remove("dividend_settlement_policy");
        account.remove("dividend_reinvestment_policy");
    }
    value["request_hash"] = json!("");
    let mut typed: EngineRequestV2 =
        serde_json::from_value(value).expect("single-candidate cash EngineRequest");
    typed.request_hash = typed.computed_hash().expect("cash request hash");
    assert_eq!(
        typed.request_hash,
        typed
            .computed_hash()
            .expect("cash request hash recomputation")
    );
    typed.validate().expect("cash request contract validation");
    typed
}

fn execute(
    request: EngineRequestV2,
    bundle: &MarketDataBundleV3,
    root: &str,
    output: &TempDir,
    run: &str,
) -> Result<Value, lo2cin4bt_core::EngineRuntimeError> {
    execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: bundle.clone(),
        market_data_bundle_root: root.to_string(),
        artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
        artifact_run_id: Some(run.to_string()),
    })
}

#[test]
fn cash_runtime_rejects_close_only_execution_evidence_before_matcher_or_artifact() {
    let (_bundle_owner, bundle, root) = sealed_cash_bundle();
    let output = tempfile::tempdir().expect("runtime artifacts");
    let request = request(Some(json!(1)));
    let error = execute(request, &bundle, &root, &output, "causality-rejected")
        .expect_err("close-only evidence cannot prove the destination open fill");
    assert!(
        matches!(error, lo2cin4bt_core::EngineRuntimeError::InvalidBundle(_)),
        "expected typed invalid bundle rejection, received {error:?}"
    );
    assert!(
        format!("{error:?}")
            .contains("does not match and prove availability at the activation key"),
        "unexpected causal rejection reason: {error:?}"
    );
    let run_root = output
        .path()
        .join("cash-runtime-v230")
        .join("causality-rejected");
    assert!(
        !run_root.exists(),
        "causal rejection must precede matcher and artifact setup"
    );
    assert!(
        output
            .path()
            .read_dir()
            .expect("output root")
            .next()
            .is_none(),
        "causal rejection must publish no financial artifact"
    );
}

#[test]
fn cash_runtime_missing_or_non_binary_weight_fails_closed() {
    let (_owner, bundle, root) = sealed_cash_bundle();
    for (name, target) in [("missing", None), ("fractional", Some(json!(0.5)))] {
        let request = request(target);
        let output = tempfile::tempdir().expect("runtime output");
        let error = execute(request, &bundle, &root, &output, name)
            .expect_err("invalid cash target must fail");
        assert!(format!("{error:?}").contains("target_weight"));
    }
}

#[test]
fn cash_runtime_missing_price_source_identity_fails_closed() {
    let (_owner, bundle, root) = sealed_cash_bundle();
    let mut request = request(Some(json!(1)));
    request
        .simulation
        .cash_quantity_capability
        .as_mut()
        .expect("cash capability")["raw_price_source"]["source_identity"] = json!("");
    request.request_hash = request.computed_hash().expect("rehash");
    let output = tempfile::tempdir().expect("runtime output");
    let error = execute(request, &bundle, &root, &output, "missing-source")
        .expect_err("missing source identity must fail");
    assert!(matches!(
        error,
        lo2cin4bt_core::EngineRuntimeError::InvalidRequest(_)
            | lo2cin4bt_core::EngineRuntimeError::InvalidBundle(_)
            | lo2cin4bt_core::EngineRuntimeError::UnsupportedProfile(_)
    ));
}

#[test]
fn cash_runtime_zero_weight_preserves_no_trade() {
    let (_owner, bundle, root) = sealed_cash_bundle();
    let request = request(Some(json!(0)));
    let output = tempfile::tempdir().expect("runtime output");
    let result =
        execute(request, &bundle, &root, &output, "no-trade").expect("zero target no-trade result");
    assert_eq!(result["cash_runtime"]["status"], "no_trade");
    assert_eq!(result["cash_runtime"]["financial_event_count"], 0);
    assert!(result["cash_runtime"]["artifact_path"].is_null());
}

#[test]
fn cash_runtime_opt_out_preserves_the_existing_non_cash_route() {
    let (_owner, bundle, root) = sealed_cash_bundle();
    let mut request = request(Some(json!(1)));
    request.simulation.cash_quantity_capability = None;
    request.simulation.account.starting_balance_atoms = None;
    request.request_hash = request.computed_hash().expect("legacy rehash");
    let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: bundle,
        market_data_bundle_root: root,
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect("legacy single-asset route remains available");
    assert!(result.get("cash_runtime").is_none());
    assert!(result.get("results").is_some() || result.get("result_validation").is_some());
}
