use lo2cin4bt_core::{
    execute_engine_request_v3, EngineRequestExecutionV3Input, EngineRequestV2, MarketDataBundleV3,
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
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["decision_plan"]["computed_fields"] = json!([]);
    request["data_requirements"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["universe_config"]["symbols"] = json!(["SNDK"]);
    request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
    let mut feature = serde_json::to_value(&manifest.reference_streams[0].feature_identity)
        .expect("reference identity");
    feature["availability"]["display_value"] = json!("B2c runtime fixture availability");
    request["data_requirements"]["external_features"] = json!([feature]);
    serde_json::from_value(request).expect("request must deserialize")
}

#[test]
fn runtime_rejects_manifest_coverage_without_request_before_replay() {
    let mut manifest: MarketDataBundleV3 =
        serde_json::from_str(MANIFEST_FIXTURE).expect("manifest fixture");
    let request = fixture_request(&manifest);
    manifest.request_coverage_contract_version = Some("xm2c-1".to_string());
    let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
        engine_request: request,
        market_data_bundle: manifest,
        market_data_bundle_root: "tests/fixtures/v230/cross-market-replay-v1".to_string(),
        artifact_output_dir: None,
        artifact_run_id: None,
    })
    .expect_err("coverage opt-in without request must fail closed");
    let text = error.to_string();
    assert!(!text.is_empty());
}
