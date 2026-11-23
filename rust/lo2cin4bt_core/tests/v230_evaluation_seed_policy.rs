use lo2cin4bt_core::{
    engine_runtime::ResultMaterializationV1, execute_engine_request_batch_v3,
    execute_engine_request_v3, EngineRequestBatchExecutionV3Input, EngineRequestExecutionV3Input,
    EngineRequestV2, MarketDataBundleV3,
};
use serde_json::{json, Value};

const MANIFEST_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);
const REQUEST_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
);

fn fixture_request(manifest: &MarketDataBundleV3) -> EngineRequestV2 {
    let fixture: Value = serde_json::from_str(REQUEST_FIXTURE).expect("request fixture");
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
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["decision_plan"]["computed_fields"] = json!([]);
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["universe_config"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    let mut feature = serde_json::to_value(&manifest.reference_streams[0].feature_identity)
        .expect("reference identity");
    feature["availability"]["display_value"] = json!("F2A seed policy fixture availability");
    request["data_requirements"]["external_features"] = json!([feature]);
    serde_json::from_value(request).expect("request must deserialize")
}

#[test]
fn explicit_policy_without_workflow_window_fails_before_runtime_replay() {
    let manifest: MarketDataBundleV3 =
        serde_json::from_str(MANIFEST_FIXTURE).expect("manifest fixture");
    let mut request: Value =
        serde_json::to_value(fixture_request(&manifest)).expect("typed request");
    request["data_requirements"]["evaluation_policy"] = json!({
        "contract_version": "evaluation-policy.v1",
        "start_mode": "cold_start"
    });
    request["workflow"]["window"] = Value::Null;
    let mut request: EngineRequestV2 = serde_json::from_value(request).expect("policy request");
    request.request_hash = request.computed_hash().expect("policy request hash");

    let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request.clone(),
        market_data_bundle: manifest.clone(),
        market_data_bundle_root: "tests/fixtures/v230/cross-market-replay-v1".to_string(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("explicit policy without window must fail closed");
    assert!(
        error
            .to_string()
            .contains("evaluation_policy_requires_workflow_window"),
        "unexpected admission error: {error}"
    );

    let batch_error = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
        engine_requests: vec![request.clone(), request],
        market_data_bundle: manifest,
        market_data_bundle_root: "tests/fixtures/v230/cross-market-replay-v1".to_string(),
        artifact_output_dir: None,
        artifact_run_id: None,
        result_materialization: ResultMaterializationV1::Full,
        workload_plan: None,
        candidate_artifact_run_ids: None,
    })
    .expect_err("explicit policy without window must fail closed in batch admission");
    assert!(
        batch_error
            .to_string()
            .contains("evaluation_policy_requires_workflow_window"),
        "unexpected batch admission error: {batch_error}"
    );
}
