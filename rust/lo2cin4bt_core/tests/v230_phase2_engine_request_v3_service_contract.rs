use lo2cin4bt_core::provider_authority::active_provider_connector_authority;
use lo2cin4bt_core::{
    handle_engine_service_request, EngineRequestV2, EngineResourceBudget, EngineServiceCommand,
    EngineServiceRequest, EngineServiceStatus, ENGINE_SERVICE_PROTOCOL_VERSION,
    MARKET_DATA_BUNDLE_V3_CONTRACT_ID,
};
use serde_json::{json, Value};
use std::path::PathBuf;

const ENGINE_REQUEST_FIXTURES: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);
const MARKET_DATA_BUNDLE_V3_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const EXTERNAL_FEATURE_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/external-feature-time-v1.example.json"
);
const EXECUTION_ONLY_SEAL_HASH: &str =
    "4275bb2962a3eb38654e56b6deac79d256ace6daaf3424eff9c791fab2c1c30f";

fn service_request(command: EngineServiceCommand, payload: Value) -> EngineServiceRequest {
    EngineServiceRequest {
        protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
        request_id: format!("contract-{command:?}"),
        command,
        operation: None,
        payload,
        deadline_unix_ms: None,
        resource_budget: EngineResourceBudget::default(),
    }
}

fn v2_execution_payload(command: EngineServiceCommand) -> Value {
    let request_field = match command {
        EngineServiceCommand::ExecuteEngineRequest => (
            "engine_request",
            json!({"schema_version": "engine_request.v2"}),
        ),
        EngineServiceCommand::ExecuteEngineRequestBatch => (
            "engine_requests",
            json!([{"schema_version": "engine_request.v2"}]),
        ),
        _ => panic!("test helper only accepts EngineRequest execution commands"),
    };
    let mut payload = serde_json::Map::new();
    payload.insert(request_field.0.to_string(), request_field.1);
    payload.insert(
        "market_data_bundle".to_string(),
        json!({"schema_version": "market_data_bundle.v2"}),
    );
    payload.insert(
        "market_data_bundle_root".to_string(),
        json!(env!("CARGO_MANIFEST_DIR")),
    );
    Value::Object(payload)
}

#[test]
fn capabilities_report_the_active_market_data_bundle_authority() {
    let authority =
        active_provider_connector_authority().expect("active provider authority must be valid");
    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::Capabilities,
        Value::Null,
    ));

    assert_eq!(response.status, EngineServiceStatus::Ok);
    let capabilities = response.result.expect("capabilities result");
    assert_eq!(
        capabilities["market_data_bundle_schema_version"],
        authority.bundle_contract
    );
    assert_eq!(
        capabilities["market_data_bundle_contract_id"],
        MARKET_DATA_BUNDLE_V3_CONTRACT_ID
    );
}

#[test]
fn single_and_batch_service_commands_reject_v2_without_deserializing_it_as_a_fallback() {
    for command in [
        EngineServiceCommand::ExecuteEngineRequest,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    ] {
        let response =
            handle_engine_service_request(service_request(command, v2_execution_payload(command)));

        assert_eq!(response.status, EngineServiceStatus::Error);
        let error = response.error.expect("v2 rejection must be explicit");
        assert_eq!(error.code, "unsupported_contract_version");
        assert!(error.message.contains("market_data_bundle.v2"));
        assert!(error.message.contains("market_data_bundle.v3"));
    }
}

fn matching_v3_engine_request() -> Value {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixture");
    let mut request = fixture["requests"][0].clone();
    request["data_requirements"]["bundle_schema_version"] = json!("market_data_bundle.v3");
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["universe_config"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    // This helper is paired with execution_only_v3_manifest(), which
    // intentionally seals no reference streams or reference tables. The
    // production fixture still carries the independently sealed benchmark
    // contract; this execution-only contract must not claim one.
    request["data_requirements"]["external_features"] = json!([]);
    request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    request["strategy"]["profile_contract"]["holdings_cap"] = json!(1);
    request["strategy"]["decision_plan"]["computed_fields"][0]["period"] = json!(1);
    request["strategy"]["decision_plan"]["computed_fields"][1]["period"] = json!(1);
    request["strategy"]["decision_plan"]["selection"]["top_n"] = json!(1);
    request["simulation"]["risk"]["max_positions"] = json!(1);
    rehash_engine_request(request)
}

fn windowed_v3_fixed_allocation_request() -> Value {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixture");
    let mut request = fixture["requests"][1].clone();
    request["data_requirements"]["bundle_schema_version"] = json!("market_data_bundle.v3");
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["universe_config"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    // This helper uses execution_only_v3_manifest(), so the production
    // benchmark feature from the profile fixture must not remain bound to
    // execution_daily after the request is retargeted to execution_1d.
    request["data_requirements"]["external_features"] = json!([]);
    request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    request["strategy"]["profile_contract"]["weight_keys"] = json!(["SNDK"]);
    request["strategy"]["decision_plan"]["allocation"]["weights"] = json!({"SNDK": 1.0});
    request["strategy"]["decision_plan"]["rebalance"]["trigger"]["op"] =
        json!("calendar.every_session");
    request["strategy"]["decision_plan"]["required_operations"] = json!(["calendar.every_session"]);
    request["simulation"]["risk"]["max_positions"] = json!(1);
    request["workflow"]["workflow_id"] = json!("walk_forward_analysis");
    request["workflow"]["run_scope"] = json!("validation_test_window");
    request["workflow"]["window"] = json!({
        "history_start": "2024-03-08",
        "start": "2024-07-03",
        "end": "2024-07-03"
    });
    let base_strategy_id = request["strategy"]["base_strategy_id"]
        .as_str()
        .expect("base strategy id");
    let candidate_id = format!("{base_strategy_id}:walk_forward_analysis:fixed");
    request["request_id"] = json!(candidate_id);
    request["strategy"]["strategy_id"] = json!(candidate_id);
    rehash_engine_request(request)
}

fn windowed_v3_calendar_request(fixture_index: usize) -> Value {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixture");
    let source = &fixture["requests"][fixture_index];
    let mut request = matching_v3_engine_request();
    request["strategy"] = source["strategy"].clone();
    request["simulation"] = source["simulation"].clone();
    request["outputs"] = source["outputs"].clone();
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["decision_plan"]["signals"]["entry"]["ordinal"] = json!(2);
    request["strategy"]["decision_plan"]["signals"]["entry"]["weekday"] = json!("friday");
    request["workflow"]["workflow_id"] = json!("walk_forward_analysis");
    request["workflow"]["run_scope"] = json!("validation_test_window");
    request["workflow"]["parameter_domains"] = json!({});
    request["workflow"]["resolved_parameters"] = json!({});
    request["workflow"]["window"] = json!({
        "history_start": "2024-03-08",
        "start": "2024-07-03",
        "end": "2024-07-03"
    });
    let base_strategy_id = request["strategy"]["base_strategy_id"]
        .as_str()
        .expect("base strategy id");
    let candidate_id = format!("{base_strategy_id}:walk_forward_analysis:fixed");
    request["request_id"] = json!(candidate_id);
    request["strategy"]["strategy_id"] = json!(candidate_id);

    if fixture_index == 5 {
        request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
        request["strategy"]["profile_contract"]["leg_symbols"] = json!(["SNDK"]);
        request["simulation"]["risk"]["max_positions"] = json!(1);
        request["simulation"]["fill_model"]["baseline_weights"] = json!({"SNDK": 1.0});
        request["simulation"]["fill_model"]["actions"][0]["weights"] = json!({"SNDK": 1.0});
        request["simulation"]["fill_model"]["actions"][1]["weights"] = json!({"SNDK": 0.5});
        request["simulation"]["fill_model"]["actions"][2]["weights"] = json!({"SNDK": 1.0});
    }
    rehash_engine_request(request)
}

fn windowed_v3_reset_timer_request() -> Value {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixture");
    let source = &fixture["requests"][5];
    let mut request = matching_v3_engine_request();
    request["strategy"] = source["strategy"].clone();
    request["simulation"] = source["simulation"].clone();
    request["outputs"] = source["outputs"].clone();
    request["strategy"]["base_strategy_id"] = json!("sndk_reset_timer_window_contract");
    request["strategy"]["strategy_profile_id"] = json!("calendar_event_portfolio");
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["profile_contract"] = json!({
        "profile_id": "calendar_event_portfolio",
        "preset_id": "",
        "contract_kind": "calendar_event",
        "symbol_count": 1,
        "timeline_actions_defined": true,
        "timeline_actions_count": 3,
        "allocation_method": "fixed_weights"
    });
    request["strategy"]["decision_plan"] = json!({
        "factor_pipeline": {},
        "computed_fields": [],
        "signals": {
            "entry": {
                "op": "calendar.session_offset_from_month_end",
                "offset_sessions": -1
            },
            "conflict_policy": "reset_timer_on_reentry_signal"
        },
        "selection": {},
        "allocation": {
            "method": "fixed_weights",
            "weights": {"SNDK": 0.0},
            "cash_policy": "keep_unallocated_cash"
        },
        "rebalance": {"trigger": {"op": "calendar.first_session"}},
        "required_operations": [
            "calendar.first_session",
            "calendar.session_offset_from_month_end"
        ],
        "required_actions": ["set_target_weights"]
    });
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
    request["workflow"]["workflow_id"] = json!("walk_forward_analysis");
    request["workflow"]["run_scope"] = json!("validation_test_window");
    request["workflow"]["parameter_domains"] = json!({});
    request["workflow"]["resolved_parameters"] = json!({});
    request["workflow"]["window"] = json!({
        "history_start": "2024-03-08",
        "start": "2024-07-03",
        "end": "2024-07-03"
    });
    let candidate_id = "sndk_reset_timer_window_contract:walk_forward_analysis:fixed";
    request["request_id"] = json!(candidate_id);
    request["strategy"]["strategy_id"] = json!(candidate_id);
    rehash_engine_request(request)
}

fn calendar_result(command: EngineServiceCommand, fixture_index: usize) -> Value {
    let request = windowed_v3_calendar_request(fixture_index);
    let mut payload = valid_v3_payload(command);
    match command {
        EngineServiceCommand::ExecuteEngineRequest => payload["engine_request"] = request,
        EngineServiceCommand::ExecuteEngineRequestBatch => {
            payload["engine_requests"] = json!([request])
        }
        _ => unreachable!(),
    }
    let response = handle_engine_service_request(service_request(command, payload));
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "calendar window execution failed: {:?}",
        response.error
    );
    response.result.expect("calendar result")
}

fn assert_calendar_evaluation_is_isolated(command: EngineServiceCommand, fixture_index: usize) {
    let result = calendar_result(command, fixture_index);
    let candidate = match command {
        EngineServiceCommand::ExecuteEngineRequest => &result["results"][0],
        EngineServiceCommand::ExecuteEngineRequestBatch => &result["result"]["results"][0],
        _ => unreachable!(),
    };
    assert_eq!(candidate["days"], json!(1));
    assert_eq!(candidate["timeline"]["start_equity"], json!(100.0));
    let serialized = serde_json::to_string(candidate).expect("serialize calendar result");
    assert!(!serialized.contains("2024-03-08"));
    assert!(!serialized.contains("2024-03-11"));
    assert!(serialized.contains("2024-07-03"));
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

fn execution_only_v3_manifest() -> Value {
    let mut manifest: Value =
        serde_json::from_str(MARKET_DATA_BUNDLE_V3_FIXTURE).expect("v3 bundle fixture");
    manifest["reference_streams"] = json!([]);
    manifest["calendars"]
        .as_object_mut()
        .expect("calendar map")
        .remove("XKRX");
    manifest["tables"]["reference_rows"] = json!({});
    manifest["tables"]["session_windows"]
        .as_object_mut()
        .expect("session-window map")
        .remove("XKRX");
    manifest["tables"]["eligibility_mapping"] = Value::Null;
    manifest["lineage"]["references"] = json!({});
    let source_units = manifest["lineage"]["source_units"]
        .as_object_mut()
        .expect("source-unit map");
    for table_id in [
        "reference_rows.reference_market_direction",
        "session_windows.XKRX",
        "eligibility_mapping",
    ] {
        source_units.remove(table_id);
    }
    manifest["seal"]["content_hash"] = json!(EXECUTION_ONLY_SEAL_HASH);
    manifest["bundle_id"] = json!(format!("mdbv3-sha256-{EXECUTION_ONLY_SEAL_HASH}"));
    manifest
}

fn valid_v3_payload(command: EngineServiceCommand) -> Value {
    let manifest = execution_only_v3_manifest();
    let request = matching_v3_engine_request();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1")
        .canonicalize()
        .expect("v3 fixture root");
    match command {
        EngineServiceCommand::ExecuteEngineRequest => json!({
            "engine_request": request,
            "market_data_bundle": manifest,
            "market_data_bundle_root": root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
        EngineServiceCommand::ExecuteEngineRequestBatch => json!({
            "engine_requests": [request],
            "market_data_bundle": manifest,
            "market_data_bundle_root": root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
        _ => panic!("test helper only accepts EngineRequest execution commands"),
    }
}

fn reference_binding_payload(
    command: EngineServiceCommand,
    request: Value,
    manifest: Value,
) -> Value {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1")
        .canonicalize()
        .expect("v3 fixture root");
    match command {
        EngineServiceCommand::ExecuteEngineRequest => json!({
            "engine_request": request,
            "market_data_bundle": manifest,
            "market_data_bundle_root": root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
        EngineServiceCommand::ExecuteEngineRequestBatch => json!({
            "engine_requests": [request],
            "market_data_bundle": manifest,
            "market_data_bundle_root": root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
        _ => panic!("test helper only accepts EngineRequest execution commands"),
    }
}

#[test]
fn single_and_batch_service_commands_execute_the_same_sealed_v3_bundle() {
    for command in [
        EngineServiceCommand::ExecuteEngineRequest,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    ] {
        let response =
            handle_engine_service_request(service_request(command, valid_v3_payload(command)));

        assert_eq!(
            response.status,
            EngineServiceStatus::Ok,
            "v3 execution failed: {:?}",
            response.error
        );
        assert!(response.result.is_some());
    }
}

#[test]
fn public_service_rejects_reference_identity_cardinality_duplicates_and_order() {
    let feature: Value =
        serde_json::from_str(EXTERNAL_FEATURE_FIXTURE).expect("external feature fixture");
    let reference_manifest: Value =
        serde_json::from_str(MARKET_DATA_BUNDLE_V3_FIXTURE).expect("v3 bundle fixture");

    for command in [
        EngineServiceCommand::ExecuteEngineRequest,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    ] {
        let mut one_feature = matching_v3_engine_request();
        one_feature["data_requirements"]["external_features"] = json!([feature.clone()]);
        let one_feature = rehash_engine_request(one_feature);
        let cardinality = handle_engine_service_request(service_request(
            command,
            reference_binding_payload(command, one_feature, execution_only_v3_manifest()),
        ));
        assert_eq!(cardinality.status, EngineServiceStatus::Error);
        let error = cardinality.error.expect("reference cardinality rejection");
        assert!(error.message.contains("reference") && error.message.contains("identity"));

        let mut duplicate = matching_v3_engine_request();
        duplicate["data_requirements"]["external_features"] =
            json!([feature.clone(), feature.clone()]);
        let duplicate = rehash_engine_request(duplicate);
        let duplicate_response = handle_engine_service_request(service_request(
            command,
            reference_binding_payload(command, duplicate, reference_manifest.clone()),
        ));
        assert_eq!(duplicate_response.status, EngineServiceStatus::Error);
        let error = duplicate_response
            .error
            .expect("duplicate reference identity rejection");
        assert!(error.message.contains("external feature identity"));

        let mut second_feature = feature.clone();
        second_feature["feature_id"] = json!("reference_market_close");
        second_feature["field"] = json!("open");
        let mut ordered_request = matching_v3_engine_request();
        ordered_request["data_requirements"]["external_features"] =
            json!([feature.clone(), second_feature.clone()]);
        let ordered_request = rehash_engine_request(ordered_request);

        let mut reversed_manifest = reference_manifest.clone();
        let mut second_stream = reversed_manifest["reference_streams"][0].clone();
        second_stream["feature_id"] = json!("reference_market_close");
        second_stream["feature_identity"]["feature_id"] = json!("reference_market_close");
        second_stream["feature_identity"]["field"] = json!("open");
        reversed_manifest["reference_streams"] = json!([
            second_stream,
            reversed_manifest["reference_streams"][0].clone()
        ]);
        let order_response = handle_engine_service_request(service_request(
            command,
            reference_binding_payload(command, ordered_request, reversed_manifest),
        ));
        assert_eq!(order_response.status, EngineServiceStatus::Error);
        let error = order_response.error.expect("reference order rejection");
        assert!(error.message.contains("reference") && error.message.contains("identity"));
    }
}

fn escaping_v3_payload(command: EngineServiceCommand) -> Value {
    let mut manifest = execution_only_v3_manifest();
    manifest["tables"]["execution_rows"]["path"] = json!("../outside.parquet");
    let request = matching_v3_engine_request();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1")
        .canonicalize()
        .expect("v3 fixture root");
    match command {
        EngineServiceCommand::ExecuteEngineRequest => json!({
            "engine_request": request,
            "market_data_bundle": manifest,
            "market_data_bundle_root": root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
        EngineServiceCommand::ExecuteEngineRequestBatch => json!({
            "engine_requests": [request],
            "market_data_bundle": manifest,
            "market_data_bundle_root": root,
            "artifact_output_dir": null,
            "artifact_run_id": null
        }),
        _ => panic!("test helper only accepts EngineRequest execution commands"),
    }
}

#[test]
fn single_and_batch_v3_execution_reject_table_paths_that_escape_bundle_root() {
    for command in [
        EngineServiceCommand::ExecuteEngineRequest,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    ] {
        let response =
            handle_engine_service_request(service_request(command, escaping_v3_payload(command)));

        assert_eq!(response.status, EngineServiceStatus::Error);
        let error = response.error.expect("path escape must be rejected");
        assert!(
            error.message.contains("unsafe MarketDataBundle table path")
                || error.message.contains("escapes bundle root"),
            "unexpected path rejection: {}",
            error.message
        );
    }
}

#[test]
fn batch_rejects_every_request_whose_execution_identity_differs_from_the_sealed_bundle() {
    let first = matching_v3_engine_request();
    let mut second = first.clone();
    second["request_id"] = json!("mismatched-second-request");
    second["strategy"]["base_strategy_id"] =
        json!("us_etf_selection_timing_momentum_sma_yfinance_example_mismatch");
    second["strategy"]["strategy_id"] = json!(
        "us_etf_selection_timing_momentum_sma_yfinance_example_mismatch:single_backtest:fixed"
    );
    second["data_requirements"]["bar_time"]["streams"][0]["stream_id"] =
        json!("different_execution_1d");
    second["strategy"]["stream_binding"]["execution_stream_id"] = json!("different_execution_1d");
    second["strategy"]["stream_binding"]["decision_stream_id"] = json!("different_execution_1d");
    let second = rehash_engine_request(second);
    let mut payload = valid_v3_payload(EngineServiceCommand::ExecuteEngineRequestBatch);
    payload["engine_requests"] = json!([first, second]);

    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        payload,
    ));

    assert_eq!(response.status, EngineServiceStatus::Error);
    let error = response
        .error
        .expect("a mismatched request must receive a typed rejection");
    assert!(
        error.message.contains("identity") || error.message.contains("exactly match"),
        "unexpected identity rejection: {}",
        error.message
    );
}

fn windowed_engine_request() -> Value {
    let mut request = matching_v3_engine_request();
    request["workflow"]["workflow_id"] = json!("walk_forward_analysis");
    request["workflow"]["run_scope"] = json!("validation_test_window");
    request["workflow"]["window"] = json!({
        "history_start": "2024-03-08",
        "start": "2024-07-03",
        "end": "2024-07-03"
    });
    request["strategy"]["strategy_id"] =
        json!("us_etf_selection_timing_momentum_sma_yfinance_example:walk_forward_analysis:fixed");
    rehash_engine_request(request)
}

fn assert_validation_window_is_applied(command: EngineServiceCommand) {
    let request = windowed_engine_request();
    let mut payload = valid_v3_payload(command);
    match command {
        EngineServiceCommand::ExecuteEngineRequest => {
            payload["engine_request"] = request;
        }
        EngineServiceCommand::ExecuteEngineRequestBatch => {
            payload["engine_requests"] = json!([request]);
        }
        _ => unreachable!(),
    }
    let response = handle_engine_service_request(service_request(command, payload));
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "windowed v3 execution failed: {:?}",
        response.error
    );
    let result = response.result.expect("windowed result");
    let days = match command {
        EngineServiceCommand::ExecuteEngineRequest => result["results"][0]["days"].clone(),
        EngineServiceCommand::ExecuteEngineRequestBatch => {
            result["result"]["results"][0]["days"].clone()
        }
        _ => unreachable!(),
    };
    assert_eq!(
        days,
        json!(1),
        "validation window must contain only the requested session"
    );
}

#[test]
fn single_validation_window_limits_the_result_to_the_requested_sessions() {
    assert_validation_window_is_applied(EngineServiceCommand::ExecuteEngineRequest);
}

#[test]
fn batch_validation_window_limits_the_result_to_the_requested_sessions() {
    assert_validation_window_is_applied(EngineServiceCommand::ExecuteEngineRequestBatch);
}

#[test]
fn validation_window_uses_declared_history_without_trading_or_equity_before_start() {
    let mut request = windowed_engine_request();
    // Both fields need rows before 2024-07-03.  The every-session strategy
    // creates a real candidate throughout that warm-up interval, but the
    // accounting state must be born at the declared evaluation start.
    request["strategy"]["decision_plan"]["computed_fields"][0]["period"] = json!(3);
    request["strategy"]["decision_plan"]["computed_fields"][1]["period"] = json!(2);
    let request = rehash_engine_request(request);
    let mut payload = valid_v3_payload(EngineServiceCommand::ExecuteEngineRequest);
    payload["engine_request"] = request;

    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequest,
        payload,
    ));

    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "warm-up execution failed: {:?}",
        response.error
    );
    let result = response.result.expect("warm-up result");
    assert_eq!(result["results"][0]["days"], json!(1));
    assert_eq!(
        result["results"][0]["summary"]["start_equity"],
        json!(100.0),
        "warm-up activity must not alter evaluation starting equity"
    );
    let serialized = serde_json::to_string(&result).expect("serialize result");
    assert!(!serialized.contains("2024-03-08"));
    assert!(!serialized.contains("2024-03-11"));
    assert!(serialized.contains("2024-07-03"));
}

#[test]
fn fixed_allocation_history_rows_cannot_trade_charge_costs_or_change_equity() {
    let request = windowed_v3_fixed_allocation_request();
    let mut payload = valid_v3_payload(EngineServiceCommand::ExecuteEngineRequest);
    payload["engine_request"] = request;

    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequest,
        payload,
    ));

    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "fixed-allocation window execution failed: {:?}",
        response.error
    );
    let result = response.result.expect("fixed-allocation result");
    assert_eq!(result["start_equity"], json!(100.0));
    assert_eq!(result["checkpoints"], json!(1));
    assert_eq!(result["active_rebalances"], json!(1));
    assert_eq!(result["events"].as_array().map(Vec::len), Some(1));
    let serialized = serde_json::to_string(&result).expect("serialize result");
    assert!(!serialized.contains("2024-03-08"));
    assert!(!serialized.contains("2024-03-11"));
    assert!(serialized.contains("2024-07-03"));
}

#[test]
fn calendar_same_session_history_rows_cannot_trade_charge_costs_or_change_equity() {
    for command in [
        EngineServiceCommand::ExecuteEngineRequest,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    ] {
        assert_calendar_evaluation_is_isolated(command, 3);
    }
}

#[test]
fn calendar_overlay_history_rows_cannot_trade_charge_costs_or_change_equity() {
    for command in [
        EngineServiceCommand::ExecuteEngineRequest,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    ] {
        assert_calendar_evaluation_is_isolated(command, 5);
    }
}

#[test]
fn reset_timer_history_signal_cannot_open_reset_charge_costs_or_change_equity() {
    for command in [
        EngineServiceCommand::ExecuteEngineRequest,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    ] {
        let request = windowed_v3_reset_timer_request();
        let mut payload = valid_v3_payload(command);
        match command {
            EngineServiceCommand::ExecuteEngineRequest => payload["engine_request"] = request,
            EngineServiceCommand::ExecuteEngineRequestBatch => {
                payload["engine_requests"] = json!([request])
            }
            _ => unreachable!(),
        }
        let response = handle_engine_service_request(service_request(command, payload));
        assert_eq!(
            response.status,
            EngineServiceStatus::Ok,
            "reset-timer window execution failed: {:?}",
            response.error
        );
        let result = response.result.expect("reset-timer result");
        let candidate = match command {
            EngineServiceCommand::ExecuteEngineRequest => &result["results"][0],
            EngineServiceCommand::ExecuteEngineRequestBatch => &result["result"]["results"][0],
            _ => unreachable!(),
        };
        assert_eq!(candidate["days"], json!(1));
        assert_eq!(candidate["timeline"]["start_equity"], json!(100.0));
        assert_eq!(candidate["timeline"]["final_equity"], json!(100.0));
        let events = candidate["timeline"]["events"]
            .as_array()
            .expect("reset-timer events");
        assert_eq!(
            events.len(),
            2,
            "one evaluation session has open and close phases"
        );
        assert!(events
            .iter()
            .all(|event| event["trade_cost"].as_f64() == Some(0.0)));
        assert!(events.iter().all(|event| event["date"]
            .as_str()
            .is_some_and(|date| date.starts_with("2024-07-03"))));
        let serialized = serde_json::to_string(candidate).expect("serialize reset-timer result");
        assert!(!serialized.contains("2024-03-08"));
        assert!(!serialized.contains("2024-03-11"));
        assert!(serialized.contains("2024-07-03"));
    }
}

#[test]
fn phase4_summary_only_batch_returns_metrics_without_timelines_or_artifacts() {
    let request = windowed_v3_reset_timer_request();
    let mut payload = valid_v3_payload(EngineServiceCommand::ExecuteEngineRequestBatch);
    payload["engine_requests"] = json!([request.clone()]);
    payload["result_materialization"] = json!("summary_only");

    let response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        payload,
    ));
    assert_eq!(
        response.status,
        EngineServiceStatus::Ok,
        "summary-only execution failed: {:?}",
        response.error
    );
    let result = response.result.expect("summary-only result");
    let summary = &result["result"];
    let candidate = &summary["results"][0];
    assert!(candidate.get("timeline").is_none());
    assert!(summary.get("artifact_bundle").is_none());
    for field in [
        "candidate_id",
        "final_equity",
        "total_return",
        "cagr",
        "sharpe",
        "max_drawdown",
        "exposure_ratio",
        "nonzero_return_days",
        "result_validation",
        "execution_identity",
    ] {
        assert!(!candidate[field].is_null(), "missing compact field {field}");
    }

    let mut full_payload = valid_v3_payload(EngineServiceCommand::ExecuteEngineRequestBatch);
    full_payload["engine_requests"] = json!([request]);
    full_payload["result_materialization"] = json!("full");
    let full_response = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        full_payload,
    ));
    assert_eq!(full_response.status, EngineServiceStatus::Ok);
    let full_result = full_response.result.expect("full result");
    let full_candidate = &full_result["result"]["results"][0];
    for field in [
        "candidate_id",
        "final_equity",
        "total_return",
        "cagr",
        "sharpe",
        "max_drawdown",
        "exposure_ratio",
        "nonzero_return_days",
        "execution_identity",
    ] {
        assert_eq!(
            candidate[field], full_candidate[field],
            "compact/full drift in {field}"
        );
    }
}
