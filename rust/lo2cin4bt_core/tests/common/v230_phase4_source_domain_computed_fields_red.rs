use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, RecordBatch, StringArray};
use lo2cin4bt_core::market_data_kernel::{
    seal_market_data_bundle_v3, MarketDataBundleV3, MarketDataBundleV3SealInput,
};
use lo2cin4bt_core::{
    handle_engine_service_request, EngineOperation, EngineRequestV2, EngineResourceBudget,
    EngineServiceCommand, EngineServiceRequest, EngineServiceStatus,
    ENGINE_SERVICE_PROTOCOL_VERSION, MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

const ENGINE_REQUEST_FIXTURES: &str = include_str!(
    "../../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const MARKET_DATA_BUNDLE_V3_FIXTURE: &str = include_str!(
    "../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
#[derive(Clone, Copy)]
enum ReferenceLayout {
    OrderedCloseValues,
    OutOfOrder,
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
        request_id: "source-domain-contract-red".to_string(),
        command,
        operation,
        payload,
        deadline_unix_ms: None,
        resource_budget: EngineResourceBudget {
            max_payload_bytes: matches!(operation, Some(EngineOperation::MarketDataBundleV3Seal))
                .then_some(MARKET_DATA_BUNDLE_V3_MAX_PAYLOAD_BYTES),
            max_operation_ms: None,
        },
    }
}

fn source_domain_draft_manifest() -> MarketDataBundleV3 {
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

    let mut table = manifest
        .tables
        .reference_rows
        .remove("reference_market_direction")
        .expect("reference table declaration");
    table.table_id = "reference_rows.kospi_close".to_string();
    table.path = "tables/kospi_close.parquet".to_string();
    manifest
        .tables
        .reference_rows
        .insert("kospi_close".to_string(), table);

    let lineage = manifest
        .lineage
        .references
        .remove("reference_market_direction")
        .expect("reference lineage");
    manifest
        .lineage
        .references
        .insert("kospi_close".to_string(), lineage);
    let mut source_units = manifest
        .lineage
        .source_units
        .remove("reference_rows.reference_market_direction")
        .expect("reference source units");
    source_units[0].unit_id = "source-domain-kospi-close".to_string();
    manifest
        .lineage
        .source_units
        .insert("reference_rows.kospi_close".to_string(), source_units);
    manifest
}

fn write_reference_table(target: &Path, layout: ReferenceLayout) {
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(fixture_tables().join("reference_market_direction.parquet"))
            .expect("reference source"),
    )
    .expect("reference reader");
    let schema = builder.schema().clone();
    let feature_index = schema.index_of("feature_id").expect("feature_id column");
    let value_index = schema.index_of("value").expect("value column");
    let reader = builder.build().expect("reference batches");
    let mut writer = ArrowWriter::try_new(
        File::create(target).expect("reference target"),
        Arc::clone(&schema),
        None,
    )
    .expect("reference writer");
    let close_values = [80.0, 85.0, 100.0, 90.0, 99.0];
    let mut offset = 0usize;
    for batch in reader {
        let batch = batch.expect("reference batch");
        let end = offset + batch.num_rows();
        let mut columns = batch.columns().to_vec();
        columns[feature_index] = Arc::new(StringArray::from_iter_values(
            (0..batch.num_rows()).map(|_| "kospi_close"),
        )) as ArrayRef;
        columns[value_index] =
            Arc::new(Float64Array::from(close_values[offset..end].to_vec())) as ArrayRef;
        let rewritten =
            RecordBatch::try_new(Arc::clone(&schema), columns).expect("rewritten reference batch");
        match layout {
            ReferenceLayout::OrderedCloseValues => {
                writer.write(&rewritten).expect("ordered reference batch")
            }
            ReferenceLayout::OutOfOrder => {
                assert_eq!(rewritten.num_rows(), 5, "fixture shape changed");
                writer
                    .write(&rewritten.slice(0, 3))
                    .expect("ordered prefix");
                writer
                    .write(&rewritten.slice(4, 1))
                    .expect("later row first");
                writer
                    .write(&rewritten.slice(3, 1))
                    .expect("earlier row last");
            }
        }
        offset = end;
    }
    assert_eq!(offset, close_values.len(), "fixture row count changed");
    writer.close().expect("close reference writer");
}

fn raw_ingress(layout: ReferenceLayout) -> TempDir {
    let ingress = tempfile::tempdir().expect("raw ingress tempdir");
    let target = ingress.path().join("tables");
    std::fs::create_dir(&target).expect("raw ingress tables");
    for name in [
        "execution_rows.parquet",
        "session_windows_xnys.parquet",
        "session_windows_xkrx.parquet",
    ] {
        std::fs::copy(fixture_tables().join(name), target.join(name))
            .expect("copy raw ingress table");
    }
    write_reference_table(&target.join("kospi_close.parquet"), layout);
    assert!(!target.join("eligibility_mapping.parquet").exists());
    ingress
}

fn seal_source_domain_fixture() -> (TempDir, MarketDataBundleV3, PathBuf) {
    let ingress = raw_ingress(ReferenceLayout::OrderedCloseValues);
    let output = tempfile::tempdir().expect("seal output tempdir");
    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: source_domain_draft_manifest(),
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("source-domain raw fixture must seal");
    let bundle_root = PathBuf::from(&report.bundle_root);
    let manifest = serde_json::from_slice(
        &std::fs::read(bundle_root.join("manifest.json")).expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    (output, manifest, bundle_root)
}

fn source_domain_engine_request() -> Value {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixture");
    let mut request = fixture["requests"][0].clone();
    let draft = source_domain_draft_manifest();
    let mut sealed_reference_identity = serde_json::to_value(
        &draft
            .reference_streams
            .first()
            .expect("source-domain reference identity")
            .feature_identity,
    )
    .expect("source-domain reference identity serialization");
    sealed_reference_identity["availability"]["display_value"] =
        json!("Assumed availability lag PT1S");
    request["data_requirements"]["bundle_schema_version"] = json!("market_data_bundle.v3");
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["universe_config"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["external_features"] = json!([sealed_reference_identity]);
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    request["strategy"]["profile_contract"]["holdings_cap"] = json!(1);
    request["strategy"]["profile_contract"]["ranking_key"] = json!("kospi_return");
    request["strategy"]["decision_plan"]["computed_fields"] = json!([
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
    ]);
    request["strategy"]["decision_plan"]["signals"] = json!({});
    request["strategy"]["decision_plan"]["selection"] = json!({
        "eligible": {"field": "close", "op": "gt", "value": 0.0},
        "rank_by": "kospi_return",
        "top_n": 1,
        "rank_order": "desc"
    });
    request["strategy"]["decision_plan"]["allocation"]["position_limit"] = json!(1.0);
    request["strategy"]["decision_plan"]["required_operations"] =
        json!(["calendar.every_session", "gt", "indicator.momentum"]);
    // Observe each destination-session score on that session. A next-open
    // fill reports the previous destination decision, even when the source
    // already has a newer close before the fill.
    request["simulation"]["fill_model"]["price"] = json!("close_to_close");
    request["simulation"]["risk"]["max_positions"] = json!(1);
    rehash_engine_request(request)
}

fn rehash_engine_request(mut request: Value) -> Value {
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
    request["request_hash"] = json!("");
    let mut typed: EngineRequestV2 =
        serde_json::from_value(request).expect("mutated EngineRequest fixture must deserialize");
    typed.request_hash = typed.computed_hash().expect("request hash");
    serde_json::to_value(typed).expect("EngineRequest serialization")
}

fn assert_sealed_holiday_mapping_binds_source_rows(
    manifest: &MarketDataBundleV3,
    bundle_root: &Path,
) {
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
    let source_id_index = schema.index_of("source_row_id").expect("source row ID");
    let source_session_index = schema
        .index_of("source_session_label")
        .expect("source session");
    let destination_index = schema
        .index_of("destination_session_label")
        .expect("destination session");
    let eligible_index = schema.index_of("eligible").expect("eligible");
    let mut found_holiday = false;
    let mut found_next_session = false;
    for batch in builder.build().expect("eligibility batches") {
        let batch = batch.expect("eligibility batch");
        let source_ids = batch.column(source_id_index);
        let source_ids = source_ids
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("source ID strings");
        let source_sessions = batch.column(source_session_index);
        let source_sessions = source_sessions
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("source session strings");
        let destinations = batch.column(destination_index);
        let destinations = destinations
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("destination strings");
        let eligible = batch.column(eligible_index);
        let eligible = eligible
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("eligible booleans");
        for row in 0..batch.num_rows() {
            match source_sessions.value(row) {
                "2024-07-04" => {
                    assert_eq!(source_ids.value(row), "ks11-20240704");
                    assert!(!eligible.value(row));
                    assert!(destinations.is_null(row));
                    found_holiday = true;
                }
                "2024-07-05" => {
                    assert_eq!(source_ids.value(row), "ks11-20240705");
                    assert!(eligible.value(row));
                    assert_eq!(destinations.value(row), "2024-07-05");
                    found_next_session = true;
                }
                _ => {}
            }
        }
    }
    assert!(found_holiday && found_next_session);
}

#[test]
fn public_v3_service_computes_source_momentum_before_holiday_projection() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    assert_sealed_holiday_mapping_binds_source_rows(&manifest, &bundle_root);
    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequest,
        None,
        json!({
            "engine_request": source_domain_engine_request(),
            "market_data_bundle": manifest,
            "market_data_bundle_root": bundle_root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
    ));

    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "source-domain execution failed: {:?}",
        response.error
    );
    let result = response.result.expect("source-domain result");
    let holdings = result["results"][0]["summary"]["result_tables"]["holdings"]
        .as_array()
        .expect("holdings rows");
    let july_fifth = holdings
        .iter()
        .find(|row| {
            row["Time"]
                .as_str()
                .is_some_and(|time| time.contains("2024-07-05"))
                && row["Asset"] == json!("SNDK")
        })
        .expect("July 5 source-domain score must be projected");
    assert_eq!(july_fifth["Eligible"], json!(true));
    let score = july_fifth["Score"].as_f64().expect("numeric score");
    assert!(
        (score - 0.10).abs() < 1e-12,
        "July 5 must use adjacent source closes 99/90-1=+10%, got {score}"
    );
    assert!(
        !serde_json::to_string(&result)
            .expect("serialize result")
            .contains("2024-07-04"),
        "the destination-market holiday must not receive or carry a projected value"
    );
}

#[test]
fn public_v3_source_domain_period3_uses_authoritative_source_rows_once() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let mut request = source_domain_engine_request();
    request["strategy"]["decision_plan"]["computed_fields"][0]["period"] = json!(3);
    request = rehash_engine_request(request);
    let result = execute_source_domain_single(&manifest, &bundle_root, request);
    let score = july_fifth_score(&result["results"][0]);
    assert!(
        (score - (99.0 / 85.0 - 1.0)).abs() < 1e-12,
        "period-3 source score must use three source observations (85, 100, 90, 99), got {score}"
    );
    assert!(!serde_json::to_string(&result)
        .expect("serialize source period-3 result")
        .contains("2024-07-04"));
}

#[test]
fn public_v3_source_domain_cold_start_does_not_warm_from_repeated_destination_carry() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let mut request = source_domain_request_with_period(3);
    request["workflow"]["parameter_domains"]["source_period"]["end"] = json!(3);
    request["workflow"]["window"] = json!({
        "history_start": "2024-07-01",
        "start": "2024-07-03",
        "end": "2024-07-05"
    });
    request["data_requirements"]["evaluation_policy"] = json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": "cold_start"
    });
    request = rehash_engine_request(request);
    let result = execute_source_domain_single(&manifest, &bundle_root, request);
    let holdings = result["results"][0]["summary"]["result_tables"]["holdings"]
        .as_array()
        .expect("source-domain holdings rows");
    assert!(
        holdings.iter().all(|row| {
            row["Time"]
                .as_str()
                .is_none_or(|time| !time.contains("2024-07-05"))
        }),
        "a single source observation carried across destination rows must not make source SMA3 ready"
    );
    assert!(!serde_json::to_string(&result)
        .expect("serialize cold source-domain result")
        .contains("2024-07-04"));
}

#[test]
fn public_v3_batch_keeps_pre_history_and_cold_source_contexts_isolated() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let mut prehistory = source_domain_request_with_period_and_label(1, Some("pre"));
    let mut cold_start = source_domain_request_with_period_and_label(1, Some("cold"));
    for (request, start_mode) in [
        (&mut prehistory, "prehistory"),
        (&mut cold_start, "cold_start"),
    ] {
        request["workflow"]["window"] = json!({
            "history_start": "2024-07-01",
            "start": "2024-07-03",
            "end": "2024-07-05"
        });
        request["data_requirements"]["evaluation_policy"] = json!({
            "contract_version": "evaluation-policy.v1",
            "start_mode": start_mode
        });
        *request = rehash_engine_request(request.clone());
    }
    let batch = execute_source_domain_batch(&manifest, &bundle_root, vec![prehistory, cold_start]);
    assert_source_domain_cache(&batch, 2, 2);
    assert_eq!(batch["source_domain_cache"]["materialization_count"], 2);
    assert_eq!(batch["source_domain_cache"]["feature_compute_count"], 2);
    assert_ne!(
        batch["result"]["results"][0], batch["result"]["results"][1],
        "different start modes must not reuse one source-domain result"
    );
}

#[test]
fn public_v3_batch_same_cold_start_keeps_distinct_authoritative_seed_boundaries() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let mut early_seed = source_domain_request_with_period_and_label(1, Some("seed_early"));
    let mut late_seed = source_domain_request_with_period_and_label(1, Some("seed_late"));
    for (request, start) in [
        (&mut early_seed, "2024-07-03"),
        (&mut late_seed, "2024-07-05"),
    ] {
        request["strategy"]["decision_plan"]["computed_fields"][0]["op"] =
            json!("indicator.momentum");
        request["strategy"]["decision_plan"]["required_operations"] =
            json!(["calendar.every_session", "gt", "indicator.momentum"]);
        request["workflow"]["window"] = json!({
            "history_start": "2024-07-01",
            "start": start,
            "end": "2024-07-05"
        });
        request["data_requirements"]["evaluation_policy"] = json!({
            "contract_version": "evaluation-policy.v1",
            "start_mode": "cold_start"
        });
        *request = rehash_engine_request(request.clone());
    }

    let early_single = execute_source_domain_single(&manifest, &bundle_root, early_seed.clone());
    let late_single = execute_source_domain_single(&manifest, &bundle_root, late_seed.clone());
    let early_holdings = early_single["results"][0]["summary"]["result_tables"]["holdings"]
        .as_array()
        .expect("early cold holdings rows");
    let late_holdings = late_single["results"][0]["summary"]["result_tables"]["holdings"]
        .as_array()
        .expect("late cold holdings rows");
    assert!(
        early_holdings.iter().any(|row| {
            row["Time"]
                .as_str()
                .is_some_and(|time| time.contains("2024-07-05"))
        }),
        "the 2024-07-03 cold seed must make the 2024-07-05 period-1 momentum decision ready"
    );
    assert!(
        late_holdings.iter().all(|row| {
            row["Time"]
                .as_str()
                .is_none_or(|time| !time.contains("2024-07-05"))
        }),
        "the 2024-07-05 cold seed must not warm momentum from the 2024-07-03/04 source observations"
    );

    let forward = execute_source_domain_batch(
        &manifest,
        &bundle_root,
        vec![early_seed.clone(), late_seed.clone()],
    );
    assert_eq!(forward["execution_mode"], "sequential");
    assert_source_domain_cache(&forward, 2, 2);
    assert_eq!(forward["results"][0]["result"], early_single);
    assert_eq!(forward["results"][1]["result"], late_single);

    let reversed =
        execute_source_domain_batch(&manifest, &bundle_root, vec![late_seed, early_seed]);
    assert_eq!(reversed["execution_mode"], "sequential");
    assert_source_domain_cache(&reversed, 2, 2);
    assert_eq!(reversed["results"][0]["result"], late_single);
    assert_eq!(reversed["results"][1]["result"], early_single);
}

#[test]
fn public_seal_service_returns_a_typed_error_for_out_of_order_source_rows() {
    let ingress = raw_ingress(ReferenceLayout::OutOfOrder);
    let output = tempfile::tempdir().expect("seal output tempdir");
    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::Execute,
        Some(EngineOperation::MarketDataBundleV3Seal),
        json!({
            "draft_manifest": source_domain_draft_manifest(),
            "ingress_root": ingress.path(),
            "output_root": output.path(),
            "batch_rows": 2
        }),
    ));

    assert_eq!(response.status, EngineServiceStatus::Error);
    let error = response.error.expect("typed out-of-order rejection");
    assert_eq!(error.code, "operation_failed");
    assert!(
        error
            .message
            .contains("reference_rows.kospi_close contains duplicate or out-of-order rows"),
        "unexpected typed rejection: {}",
        error.message
    );
}

fn source_domain_request_with_period(period: u64) -> Value {
    source_domain_request_with_period_and_label(period, None)
}

fn source_domain_request_with_period_and_label(period: u64, label: Option<&str>) -> Value {
    let mut request = source_domain_engine_request();
    request["workflow"]["parameter_domains"] = json!({
        "source_period": {
            "type": "range",
            "start": 1,
            "end": 2,
            "step": 1,
            "inclusive_end": true
        }
    });
    let parameter_suffix = if let Some(label) = label {
        request["workflow"]["parameter_domains"]["candidate_label"] = json!({
            "type": "set",
            "values": [label]
        });
        request["workflow"]["resolved_parameters"] =
            json!({"candidate_label": label, "source_period": period});
        format!("candidate_label_{label}_source_period_{period}")
    } else {
        request["workflow"]["resolved_parameters"] = json!({"source_period": period});
        format!("source_period_{period}")
    };
    let strategy_id = format!("kospi-source-domain:single_backtest:{parameter_suffix}");
    request["request_id"] = json!(strategy_id);
    request["strategy"]["base_strategy_id"] = json!("kospi-source-domain");
    request["strategy"]["strategy_id"] = json!(strategy_id);
    request["strategy"]["decision_plan"]["computed_fields"][0]["period"] =
        json!({"param_ref": "source_period"});
    rehash_engine_request(request)
}

fn execute_source_domain_single(
    manifest: &MarketDataBundleV3,
    bundle_root: &Path,
    request: Value,
) -> Value {
    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequest,
        None,
        json!({
            "engine_request": request,
            "market_data_bundle": manifest,
            "market_data_bundle_root": bundle_root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
    ));
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "source-domain single execution failed: {:?}",
        response.error
    );
    response.result.expect("single result")
}

fn execute_source_domain_batch(
    manifest: &MarketDataBundleV3,
    bundle_root: &Path,
    requests: Vec<Value>,
) -> Value {
    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        None,
        json!({
            "engine_requests": requests,
            "market_data_bundle": manifest,
            "market_data_bundle_root": bundle_root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
    ));
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "source-domain batch execution failed: {:?}",
        response.error
    );
    response.result.expect("batch result")
}

fn assert_source_domain_cache(batch_result: &Value, candidates: u64, unique_plans: u64) {
    let evidence = &batch_result["source_domain_cache"];
    assert_eq!(evidence["schema_version"], "source_domain_plan_cache.v1");
    assert_eq!(evidence["bundle_replay_count"], 1);
    assert_eq!(evidence["execution_table_read_count"], 1);
    assert_eq!(evidence["session_table_read_count"], 1);
    assert_eq!(evidence["eligibility_table_read_count"], 1);
    assert_eq!(evidence["reference_table_read_count"], 1);
    assert_eq!(evidence["post_replay_file_open_count"], 0);
    assert_eq!(evidence["candidate_plan_lookup_count"], candidates);
    assert_eq!(evidence["unique_plan_count"], unique_plans);
    assert_eq!(evidence["materialization_count"], unique_plans);
    assert_eq!(evidence["feature_compute_count"], unique_plans);
}

fn source_domain_reset_timer_request(period: u64) -> Value {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixture");
    let mut request = source_domain_request_with_period(period);
    request["strategy"]["strategy_profile_id"] = json!("calendar_event_portfolio");
    request["strategy"]["profile_contract"] = json!({
        "profile_id": "calendar_event_portfolio",
        "preset_id": "",
        "contract_kind": "calendar_event",
        "symbol_count": 1,
        "timeline_actions_defined": true,
        "timeline_actions_count": 3,
        "allocation_method": "fixed_weights"
    });
    request["strategy"]["profile_contract"]["allocation_method"] = json!("fixed_weights");
    request["strategy"]["decision_plan"] = json!({
        "factor_pipeline": {},
        "computed_fields": [{
            "name": "kospi_return",
            "op": "indicator.momentum",
            "source": "kospi_close",
            "period": {"param_ref": "source_period"},
            "evaluation_domain": {
                "kind": "reference_stream",
                "feature_id": "kospi_close"
            }
        }],
        "signals": {
            "entry": {"field": "kospi_return", "op": "gt", "value": 0.0},
            "conflict_policy": "reset_timer_on_reentry_signal"
        },
        "selection": {},
        "allocation": {
            "method": "fixed_weights",
            "weights": {"SNDK": 0.0},
            "cash_policy": "keep_unallocated_cash"
        },
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "required_operations": ["calendar.every_session", "gt", "indicator.momentum"],
        "required_actions": ["set_target_weights"]
    });
    request["simulation"] = fixture["requests"][5]["simulation"].clone();
    request["simulation"]["risk"]["max_positions"] = json!(1);
    request["simulation"]["fill_model"]["position_policy"] =
        json!({"on_entry_signal_while_holding": "reset_timer"});
    request["simulation"]["fill_model"]["baseline_weights"] = json!({"SNDK": 0.0});
    request["simulation"]["fill_model"]["actions"] = json!([
        {
            "signal": "rebalance",
            "offset_bars": 0,
            "price": "open",
            "action": "set_target_weights",
            "weights": {"SNDK": 0.0}
        },
        {
            "signal": "entry",
            "offset_bars": 0,
            "price": "open",
            "action": "set_target_weights",
            "weights": {"SNDK": 1.0}
        },
        {
            "signal": "entry",
            "offset_bars": 1,
            "price": "close",
            "action": "set_target_weights",
            "weights": {"SNDK": 0.0}
        }
    ]);
    rehash_engine_request(request)
}

fn source_domain_workflow_request(period: u64, workflow_id: &str, run_scope: &str) -> Value {
    let mut request = source_domain_request_with_period(period);
    request["workflow"]["workflow_id"] = json!(workflow_id);
    request["workflow"]["run_scope"] = json!(run_scope);
    if run_scope == "validation_test_window" {
        request["workflow"]["window"] = json!({
            "history_start": "2024-07-01",
            "start": "2024-07-03",
            "end": "2024-07-05"
        });
    }
    let strategy_id = format!("kospi-source-domain:{workflow_id}:source_period_{period}");
    request["request_id"] = json!(strategy_id);
    request["strategy"]["strategy_id"] = json!(strategy_id);
    rehash_engine_request(request)
}

fn july_fifth_score(candidate: &Value) -> f64 {
    candidate["summary"]["result_tables"]["holdings"]
        .as_array()
        .expect("holdings rows")
        .iter()
        .find(|row| {
            row["Time"]
                .as_str()
                .is_some_and(|time| time.contains("2024-07-05"))
                && row["Asset"] == json!("SNDK")
        })
        .expect("July 5 holding")
        .get("Score")
        .and_then(Value::as_f64)
        .expect("numeric score")
}

#[test]
fn review_batch_candidates_must_not_reuse_first_source_domain_period() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let period_one = source_domain_request_with_period(1);
    let period_two = source_domain_request_with_period(2);
    let single_one = execute_source_domain_single(&manifest, &bundle_root, period_one.clone());
    let single_two = execute_source_domain_single(&manifest, &bundle_root, period_two.clone());
    let single_one_score = july_fifth_score(&single_one["results"][0]);
    let single_two_score = july_fifth_score(&single_two["results"][0]);
    assert!((single_one_score - 0.10).abs() < 1e-12);
    assert!((single_two_score - (-0.01)).abs() < 1e-12);

    let forward = execute_source_domain_batch(
        &manifest,
        &bundle_root,
        vec![period_one.clone(), period_two.clone()],
    );
    assert_source_domain_cache(&forward, 2, 2);
    let forward_one = july_fifth_score(&forward["result"]["results"][0]);
    let forward_two = july_fifth_score(&forward["result"]["results"][1]);
    assert!((forward_one - single_one_score).abs() < 1e-12);
    assert!((forward_two - single_two_score).abs() < 1e-12);

    let reversed =
        execute_source_domain_batch(&manifest, &bundle_root, vec![period_two, period_one]);
    assert_source_domain_cache(&reversed, 2, 2);
    let reversed_two = july_fifth_score(&reversed["result"]["results"][0]);
    let reversed_one = july_fifth_score(&reversed["result"]["results"][1]);
    assert!((reversed_two - single_two_score).abs() < 1e-12);
    assert!((reversed_one - single_one_score).abs() < 1e-12);
}

#[test]
fn batch_memoizes_one_source_domain_materialization_for_an_identical_resolved_spec() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let first = source_domain_request_with_period_and_label(1, Some("a"));
    let second = source_domain_request_with_period_and_label(1, Some("b"));
    let batch = execute_source_domain_batch(&manifest, &bundle_root, vec![first, second]);

    assert_source_domain_cache(&batch, 2, 1);
    let first_score = july_fifth_score(&batch["result"]["results"][0]);
    let second_score = july_fifth_score(&batch["result"]["results"][1]);
    assert!((first_score - 0.10).abs() < 1e-12);
    assert!((second_score - first_score).abs() < 1e-12);
}

#[test]
fn non_daily_batch_uses_each_cached_source_domain_plan_without_replaying_the_bundle() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let period_one = source_domain_reset_timer_request(1);
    let period_two = source_domain_reset_timer_request(2);
    let single_one = execute_source_domain_single(&manifest, &bundle_root, period_one.clone());
    let single_two = execute_source_domain_single(&manifest, &bundle_root, period_two.clone());
    assert_ne!(
        single_one, single_two,
        "the fixture must distinguish the two source-domain periods"
    );

    let forward = execute_source_domain_batch(
        &manifest,
        &bundle_root,
        vec![period_one.clone(), period_two.clone()],
    );
    assert_eq!(forward["execution_mode"], "sequential");
    assert_source_domain_cache(&forward, 2, 2);
    assert_eq!(forward["results"][0]["result"], single_one);
    assert_eq!(forward["results"][1]["result"], single_two);

    let reversed =
        execute_source_domain_batch(&manifest, &bundle_root, vec![period_two, period_one]);
    assert_eq!(reversed["execution_mode"], "sequential");
    assert_source_domain_cache(&reversed, 2, 2);
    assert_eq!(reversed["results"][0]["result"], single_two);
    assert_eq!(reversed["results"][1]["result"], single_one);
}

#[test]
fn matrix_and_wfa_batch_dispatch_preserve_candidate_specific_source_domain_plans() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    for (workflow_id, run_scope) in [
        ("parameter_matrix", "matrix_batch"),
        ("walk_forward_analysis", "validation_test_window"),
    ] {
        let period_one = source_domain_workflow_request(1, workflow_id, run_scope);
        let period_two = source_domain_workflow_request(2, workflow_id, run_scope);
        let expected_ids = [
            period_one["strategy"]["strategy_id"]
                .as_str()
                .expect("period-one candidate ID")
                .to_string(),
            period_two["strategy"]["strategy_id"]
                .as_str()
                .expect("period-two candidate ID")
                .to_string(),
        ];
        let batch =
            execute_source_domain_batch(&manifest, &bundle_root, vec![period_one, period_two]);

        assert_source_domain_cache(&batch, 2, 2);
        assert_eq!(batch["request_ids"], json!(expected_ids));
        let period_one_score = july_fifth_score(&batch["result"]["results"][0]);
        let period_two_score = july_fifth_score(&batch["result"]["results"][1]);
        assert!((period_one_score - 0.10).abs() < 1e-12);
        assert!((period_two_score - (-0.01)).abs() < 1e-12);
    }
}

fn relabel_source_domain_candidate(mut request: Value, label: &str) -> Value {
    let period = request["workflow"]["resolved_parameters"]["source_period"]
        .as_u64()
        .expect("source period");
    request["workflow"]["parameter_domains"]["candidate_label"] = json!({
        "type": "set",
        "values": [label]
    });
    request["workflow"]["resolved_parameters"]["candidate_label"] = json!(label);
    let base_strategy_id = request["strategy"]["base_strategy_id"]
        .as_str()
        .expect("base strategy ID");
    let workflow_id = request["workflow"]["workflow_id"]
        .as_str()
        .expect("workflow ID");
    let strategy_id =
        format!("{base_strategy_id}:{workflow_id}:candidate_label_{label}_source_period_{period}");
    request["request_id"] = json!(strategy_id);
    request["strategy"]["strategy_id"] = json!(strategy_id);
    rehash_engine_request(request)
}

fn source_domain_request_with_spec_order(reverse: bool, label: &str) -> Value {
    let mut request = source_domain_request_with_period_and_label(1, Some(label));
    let primary = json!({
        "name": "kospi_return",
        "op": "indicator.momentum",
        "source": "kospi_close",
        "period": {"param_ref": "source_period"},
        "evaluation_domain": {
            "kind": "reference_stream",
            "feature_id": "kospi_close"
        }
    });
    let auxiliary = json!({
        "name": "kospi_return_aux",
        "op": "indicator.momentum",
        "source": "kospi_close",
        "period": 2,
        "evaluation_domain": {
            "kind": "reference_stream",
            "feature_id": "kospi_close"
        }
    });
    request["strategy"]["decision_plan"]["computed_fields"] = if reverse {
        json!([auxiliary, primary])
    } else {
        json!([primary, auxiliary])
    };
    rehash_engine_request(request)
}

fn source_domain_calendar_request(period: u64, fixture_index: usize) -> Value {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixture");
    let source = &fixture["requests"][fixture_index];
    let mut request = source_domain_request_with_period(period);
    request["strategy"] = source["strategy"].clone();
    request["simulation"] = source["simulation"].clone();
    request["outputs"] = source["outputs"].clone();
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["decision_plan"]["computed_fields"] = json!([{
        "name": "kospi_return",
        "op": "indicator.momentum",
        "source": "kospi_close",
        "period": {"param_ref": "source_period"},
        "evaluation_domain": {
            "kind": "reference_stream",
            "feature_id": "kospi_close"
        }
    }]);
    request["strategy"]["decision_plan"]["required_operations"]
        .as_array_mut()
        .expect("required operations")
        .push(json!("indicator.momentum"));
    if fixture_index == 3 {
        request["strategy"]["decision_plan"]["signals"]["entry"]["ordinal"] = json!(2);
        request["strategy"]["decision_plan"]["signals"]["entry"]["weekday"] = json!("friday");
    } else {
        assert_eq!(fixture_index, 5, "review covers the two calendar routes");
        request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
        request["strategy"]["profile_contract"]["leg_symbols"] = json!(["SNDK"]);
        request["simulation"]["risk"]["max_positions"] = json!(1);
        request["simulation"]["fill_model"]["baseline_weights"] = json!({"SNDK": 1.0});
        request["simulation"]["fill_model"]["actions"][0]["weights"] = json!({"SNDK": 1.0});
        request["simulation"]["fill_model"]["actions"][1]["weights"] = json!({"SNDK": 0.5});
        request["simulation"]["fill_model"]["actions"][2]["weights"] = json!({"SNDK": 1.0});
    }
    let base_strategy_id = format!("source-domain-calendar-{fixture_index}");
    let strategy_id = format!("{base_strategy_id}:single_backtest:source_period_{period}");
    request["request_id"] = json!(strategy_id);
    request["strategy"]["base_strategy_id"] = json!(base_strategy_id);
    request["strategy"]["strategy_id"] = json!(strategy_id);
    rehash_engine_request(request)
}

fn source_domain_signal_request(period: u64) -> Value {
    let mut request = source_domain_request_with_period(period);
    request["strategy"]["strategy_preset_id"] = json!("single_asset_signal");
    request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    request["strategy"]["profile_contract"]["holdings_cap"] = json!(1);
    request["strategy"]["profile_contract"]["entry_signal_defined"] = json!(true);
    request["strategy"]["profile_contract"]["exit_signal_defined"] = json!(true);
    request["strategy"]["profile_contract"]["allocation_method"] = json!("position_state");
    request["strategy"]["decision_plan"] = json!({
        "factor_pipeline": {},
        "computed_fields": [{
            "name": "kospi_return",
            "op": "indicator.momentum",
            "source": "kospi_close",
            "period": {"param_ref": "source_period"},
            "evaluation_domain": {
                "kind": "reference_stream",
                "feature_id": "kospi_close"
            }
        }],
        "signals": {
            "entry": {"field": "kospi_return", "op": "gt", "right": 0.0},
            "exit": {"field": "kospi_return", "op": "lt", "right": 0.0},
            "side": "long",
            "target_weight": 1.0
        },
        "selection": {},
        "allocation": {
            "method": "position_state",
            "target_weight": 1.0,
            "cash_policy": "keep_unallocated_cash"
        },
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "required_operations": [
            "calendar.every_session", "gt", "lt", "indicator.momentum"
        ],
        "required_actions": ["enter", "exit"]
    });
    request["simulation"]["fill_model"]["timing"] = json!("timeline");
    request["simulation"]["fill_model"]["actions"] = json!([
        {
            "signal": "entry",
            "offset_bars": 1,
            "price": "open",
            "action": "enter"
        },
        {
            "signal": "exit",
            "offset_bars": 1,
            "price": "open",
            "action": "exit"
        }
    ]);
    request["simulation"]["risk"]["max_positions"] = json!(1);
    rehash_engine_request(request)
}

#[test]
fn review_plan_key_preserves_typed_spec_order_without_colliding() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let ordered = source_domain_request_with_spec_order(false, "ordered");
    let reversed = source_domain_request_with_spec_order(true, "reversed");
    let batch = execute_source_domain_batch(&manifest, &bundle_root, vec![ordered, reversed]);

    assert_eq!(batch["execution_mode"], "grouped");
    assert_source_domain_cache(&batch, 2, 2);
}

#[test]
fn review_non_daily_same_plan_requests_keep_the_grouped_runtime() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    for (request, expected_shape) in [
        (source_domain_reset_timer_request(1), "reset_timer"),
        (
            source_domain_calendar_request(1, 3),
            "calendar_same_session",
        ),
        (source_domain_calendar_request(1, 5), "calendar_overlay"),
        (source_domain_signal_request(1), "signal_timeline"),
    ] {
        let first = relabel_source_domain_candidate(request.clone(), "first");
        let second = relabel_source_domain_candidate(request, "second");
        let batch = execute_source_domain_batch(&manifest, &bundle_root, vec![first, second]);

        assert_eq!(batch["execution_mode"], "grouped");
        assert_eq!(batch["shape"], expected_shape);
        assert_source_domain_cache(&batch, 2, 1);
    }
}

#[test]
fn f2b2c_top_level_reset_timer_prehistory_rejects_insufficient_root() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let mut request = source_domain_reset_timer_request(4);
    request["workflow"]["window"] = json!({
        "history_start": "2024-07-03",
        "start": "2024-07-03",
        "end": "2024-07-03"
    });
    request["workflow"]["parameter_domains"]["source_period"]["end"] = json!(4);
    request["data_requirements"]["evaluation_policy"] = json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": "prehistory"
    });
    request = rehash_engine_request(request);

    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequest,
        None,
        json!({
            "engine_request": request,
            "market_data_bundle": manifest,
            "market_data_bundle_root": bundle_root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
    ));
    assert_eq!(
        response.status,
        EngineServiceStatus::Error,
        "unexpected status: {:?}, error: {:?}, result: {:?}",
        response.status,
        response.error,
        response.result
    );
    let error = response.error.expect("strict reset admission error");
    assert!(
        error.message.contains("prehistory_dependency_not_ready"),
        "unexpected strict reset admission error: {}",
        error.message
    );
}

#[test]
fn f2b2c_top_level_reset_timer_prehistory_sufficient_root_executes() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let mut request = source_domain_reset_timer_request(1);
    request["workflow"]["window"] = json!({
        "history_start": "2024-07-03",
        "start": "2024-07-03",
        "end": "2024-07-05"
    });
    request["data_requirements"]["evaluation_policy"] = json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": "prehistory"
    });
    request = rehash_engine_request(request);

    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequest,
        None,
        json!({
            "engine_request": request,
            "market_data_bundle": manifest,
            "market_data_bundle_root": bundle_root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
    ));
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "sufficient sealed reset root should execute: {:?}",
        response.error
    );
}

#[test]
fn f2b2c_top_level_reset_timer_cold_start_keeps_cash_when_root_is_nan() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let mut request = source_domain_reset_timer_request(4);
    request["workflow"]["window"] = json!({
        "history_start": "2024-07-03",
        "start": "2024-07-03",
        "end": "2024-07-03"
    });
    request["workflow"]["parameter_domains"]["source_period"]["end"] = json!(4);
    request["data_requirements"]["evaluation_policy"] = json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": "cold_start"
    });
    request = rehash_engine_request(request);

    let result = execute_source_domain_single(&manifest, &bundle_root, request);
    let candidate = &result["results"][0];
    assert_eq!(candidate["timeline"]["start_equity"], json!(100.0));
    assert_eq!(candidate["timeline"]["final_equity"], json!(100.0));
}

#[test]
fn f2b2c_top_level_reset_timer_prehistory_batch_matches_ready_singles() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let mut first = source_domain_reset_timer_request(1);
    let mut second = source_domain_reset_timer_request(2);
    for request in [&mut first, &mut second] {
        request["workflow"]["window"] = json!({
            "history_start": "2024-07-03",
            "start": "2024-07-03",
            "end": "2024-07-05"
        });
        request["data_requirements"]["evaluation_policy"] = json!({
            "contract_version": "evaluation-policy.v1",
            "start_mode": "prehistory"
        });
    }
    first = rehash_engine_request(first);
    second = rehash_engine_request(second);
    let single_first = execute_source_domain_single(&manifest, &bundle_root, first.clone());
    let single_second = execute_source_domain_single(&manifest, &bundle_root, second.clone());
    let batch = execute_source_domain_batch(&manifest, &bundle_root, vec![first, second]);
    assert_eq!(batch["execution_mode"], "sequential");
    assert_eq!(batch["results"][0]["result"], single_first);
    assert_eq!(batch["results"][1]["result"], single_second);
}

#[test]
fn f2b2c_calendar_schedule_ignores_unused_nan_under_prehistory() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let mut request = source_domain_calendar_request(4, 3);
    request["workflow"]["window"] = json!({
        "history_start": "2024-07-03",
        "start": "2024-07-03",
        "end": "2024-07-05"
    });
    request["workflow"]["parameter_domains"]["source_period"]["end"] = json!(4);
    request["data_requirements"]["evaluation_policy"] = json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": "prehistory"
    });
    request = rehash_engine_request(request);

    let result = execute_source_domain_single(&manifest, &bundle_root, request);
    assert_eq!(
        result["results"][0]["timeline"]["start_equity"],
        json!(100.0)
    );
}

#[test]
fn review_calendar_routes_keep_candidate_plans_isolated_without_rereading() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    for fixture_index in [3, 5] {
        let period_one = source_domain_calendar_request(1, fixture_index);
        let period_two = source_domain_calendar_request(2, fixture_index);
        let single_one = execute_source_domain_single(&manifest, &bundle_root, period_one.clone());
        let single_two = execute_source_domain_single(&manifest, &bundle_root, period_two.clone());

        let forward = execute_source_domain_batch(
            &manifest,
            &bundle_root,
            vec![period_one.clone(), period_two.clone()],
        );
        assert_eq!(forward["execution_mode"], "sequential");
        assert_source_domain_cache(&forward, 2, 2);
        assert_eq!(forward["results"][0]["result"], single_one);
        assert_eq!(forward["results"][1]["result"], single_two);

        let reversed =
            execute_source_domain_batch(&manifest, &bundle_root, vec![period_two, period_one]);
        assert_eq!(reversed["execution_mode"], "sequential");
        assert_source_domain_cache(&reversed, 2, 2);
        assert_eq!(reversed["results"][0]["result"], single_two);
        assert_eq!(reversed["results"][1]["result"], single_one);
    }
}

#[test]
fn review_signal_route_keeps_candidate_plans_isolated_without_rereading() {
    let (_sealed_output, manifest, bundle_root) = seal_source_domain_fixture();
    let period_one = source_domain_signal_request(1);
    let period_two = source_domain_signal_request(2);
    let single_one = execute_source_domain_single(&manifest, &bundle_root, period_one.clone());
    let single_two = execute_source_domain_single(&manifest, &bundle_root, period_two.clone());

    let forward = execute_source_domain_batch(
        &manifest,
        &bundle_root,
        vec![period_one.clone(), period_two.clone()],
    );
    assert_eq!(forward["execution_mode"], "sequential");
    assert_source_domain_cache(&forward, 2, 2);
    assert_eq!(forward["results"][0]["result"], single_one);
    assert_eq!(forward["results"][1]["result"], single_two);

    let reversed =
        execute_source_domain_batch(&manifest, &bundle_root, vec![period_two, period_one]);
    assert_eq!(reversed["execution_mode"], "sequential");
    assert_source_domain_cache(&reversed, 2, 2);
    assert_eq!(reversed["results"][0]["result"], single_two);
    assert_eq!(reversed["results"][1]["result"], single_one);
}

#[test]
fn review_batch_window_and_identity_preflight_before_any_bundle_load() {
    let (_sealed_output, manifest, _bundle_root) = seal_source_domain_fixture();
    let missing_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("definitely-missing-source-domain-plan-review");
    assert!(!missing_root.exists());

    let first =
        source_domain_workflow_request(1, "walk_forward_analysis", "validation_test_window");
    let mut different_window =
        source_domain_workflow_request(2, "walk_forward_analysis", "validation_test_window");
    different_window["workflow"]["window"]["start"] = json!("2024-07-05");
    different_window["workflow"]["window"]["end"] = json!("2024-07-05");
    let different_window = rehash_engine_request(different_window);
    let window_response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        None,
        json!({
            "engine_requests": [first.clone(), different_window],
            "market_data_bundle": manifest.clone(),
            "market_data_bundle_root": missing_root.clone(),
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
    ));
    assert_eq!(window_response.status, EngineServiceStatus::Error);
    assert!(window_response
        .error
        .expect("window preflight rejection")
        .message
        .contains("exact workflow.window"));

    let mut different_identity =
        source_domain_workflow_request(2, "walk_forward_analysis", "validation_test_window");
    different_identity["data_requirements"]["external_features"][0]["field"] = json!("open");
    let different_identity = rehash_engine_request(different_identity);
    let identity_response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        None,
        json!({
            "engine_requests": [first, different_identity],
            "market_data_bundle": manifest,
            "market_data_bundle_root": missing_root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
    ));
    assert_eq!(identity_response.status, EngineServiceStatus::Error);
    let identity_error = identity_response
        .error
        .expect("identity preflight rejection");
    assert!(
        identity_error.message.contains("reference") && identity_error.message.contains("identity"),
        "batch loaded/replayed before validating every identity: {}",
        identity_error.message
    );
}

#[path = "package1_field_namespace.rs"]
mod package1_field_namespace;
