use lo2cin4bt_core::{
    handle_engine_service_request, EngineRequestV2, EngineResourceBudget, EngineServiceCommand,
    EngineServiceRequest, EngineServiceStatus, ExternalFeatureTimeV1,
    ENGINE_SERVICE_PROTOCOL_VERSION,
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
const LOCAL_EXTERNAL_FEATURE_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/external-feature-time-local-file-v1.example.json"
);

fn service_request(command: EngineServiceCommand, payload: Value) -> EngineServiceRequest {
    EngineServiceRequest {
        protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
        request_id: format!("reference-identity-r1-review-{command:?}"),
        command,
        operation: None,
        payload,
        deadline_unix_ms: None,
        resource_budget: EngineResourceBudget::default(),
    }
}

fn rehash_engine_request(mut request: Value) -> Value {
    request["request_hash"] = json!("");
    let mut typed: EngineRequestV2 =
        serde_json::from_value(request).expect("review request must deserialize");
    typed.request_hash = typed.computed_hash().expect("request hash");
    serde_json::to_value(typed).expect("request serialization")
}

fn reference_request() -> Value {
    let fixture: Value = serde_json::from_str(ENGINE_REQUEST_FIXTURES).expect("request fixture");
    let feature: Value =
        serde_json::from_str(EXTERNAL_FEATURE_FIXTURE).expect("external feature fixture");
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
    request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
    request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
    request["strategy"]["profile_contract"]["symbol_count"] = json!(1);
    request["strategy"]["profile_contract"]["holdings_cap"] = json!(1);
    request["strategy"]["decision_plan"]["computed_fields"][0]["period"] = json!(1);
    request["strategy"]["decision_plan"]["computed_fields"][1]["period"] = json!(1);
    request["strategy"]["decision_plan"]["selection"]["top_n"] = json!(1);
    request["simulation"]["risk"]["max_positions"] = json!(1);
    request["data_requirements"]["external_features"] = json!([feature]);
    rehash_engine_request(request)
}

fn execution_payload(command: EngineServiceCommand, request: Value) -> Value {
    let manifest: Value =
        serde_json::from_str(MARKET_DATA_BUNDLE_V3_FIXTURE).expect("v3 manifest fixture");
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
        _ => panic!("review covers EngineRequest service commands only"),
    }
}

fn execute(command: EngineServiceCommand, request: Value) -> lo2cin4bt_core::EngineServiceResponse {
    handle_engine_service_request(service_request(
        command,
        execution_payload(command, request),
    ))
}

#[test]
fn public_service_binds_complete_reference_identity_but_excludes_display_text() {
    for command in [
        EngineServiceCommand::ExecuteEngineRequest,
        EngineServiceCommand::ExecuteEngineRequestBatch,
    ] {
        let request = reference_request();
        let baseline = execute(command, request.clone());
        assert_eq!(
            baseline.status,
            EngineServiceStatus::Ok,
            "valid sealed identity failed: {:?}",
            baseline.error
        );

        let mut display_only = request.clone();
        display_only["data_requirements"]["external_features"][0]["availability"]
            ["display_value"] = json!("Presentation-only review change");
        let display_only = rehash_engine_request(display_only);
        let display_response = execute(command, display_only);
        assert_eq!(
            display_response.status,
            EngineServiceStatus::Ok,
            "display-only text must not alter sealed identity: {:?}",
            display_response.error
        );

        for (path, changed) in [
            (&["source", "provider_id"][..], json!("review-provider")),
            (
                &["source", "window", "start"][..],
                json!("2024-03-01T00:00:01Z"),
            ),
            (&["field"][..], json!("open")),
            (&["bar_spec", "step"][..], json!(2)),
            (&["calendar_id"][..], json!("XREVIEW")),
            (&["timezone"][..], json!("UTC")),
            (&["availability", "max_age"][..], json!("PT1H")),
            (
                &["alignment", "order_cutoff", "comparison"][..],
                json!("available_time < order_cutoff <= destination_session_open"),
            ),
            (
                &["validator_replay", "evidence_fields"][..],
                json!([
                    "value",
                    "source_row_id",
                    "event_timestamp",
                    "available_timestamp",
                    "source_session_label",
                    "destination_session_label",
                    "order_cutoff_timestamp",
                    "destination_open_timestamp",
                    "scheduled_close_timestamp"
                ]),
            ),
        ] {
            let mut tampered = request.clone();
            let mut target = &mut tampered["data_requirements"]["external_features"][0];
            for component in &path[..path.len() - 1] {
                target = &mut target[*component];
            }
            target[path[path.len() - 1]] = changed;
            let tampered = rehash_engine_request(tampered);
            let response = execute(command, tampered);
            assert_eq!(response.status, EngineServiceStatus::Error);
            let error = response.error.expect("typed reference identity rejection");
            assert!(
                error.message.contains("reference") && error.message.contains("identity"),
                "unexpected reference identity rejection: {}",
                error.message
            );
        }
    }
}

#[test]
fn provider_and_local_external_feature_types_are_closed() {
    for raw in [EXTERNAL_FEATURE_FIXTURE, LOCAL_EXTERNAL_FEATURE_FIXTURE] {
        let value: Value = serde_json::from_str(raw).expect("external feature fixture");
        serde_json::from_value::<ExternalFeatureTimeV1>(value.clone())
            .expect("declared provider/local source must deserialize");

        let mut unknown_top_level = value.clone();
        unknown_top_level["review_unknown"] = json!(true);
        assert!(serde_json::from_value::<ExternalFeatureTimeV1>(unknown_top_level).is_err());

        let mut unknown_source = value;
        unknown_source["source"]["review_unknown"] = json!(true);
        assert!(serde_json::from_value::<ExternalFeatureTimeV1>(unknown_source).is_err());
    }
}

#[test]
fn single_and_batch_preflight_reference_identity_before_any_bundle_load() {
    let request = reference_request();
    let mut tampered = request.clone();
    tampered["data_requirements"]["external_features"][0]["field"] = json!("open");
    let tampered = rehash_engine_request(tampered);
    let missing_root =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("definitely-missing-r1-reference-review");
    assert!(!missing_root.exists());

    let manifest: Value =
        serde_json::from_str(MARKET_DATA_BUNDLE_V3_FIXTURE).expect("v3 manifest fixture");
    let single_payload = json!({
        "engine_request": tampered.clone(),
        "market_data_bundle": manifest.clone(),
        "market_data_bundle_root": missing_root.clone(),
        "artifact_output_dir": null,
        "artifact_run_id": null
    });
    let single = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequest,
        single_payload,
    ));
    assert_eq!(single.status, EngineServiceStatus::Error);
    let single_error = single.error.expect("single preflight rejection");
    assert!(
        single_error.message.contains("reference") && single_error.message.contains("identity"),
        "single service loaded/replayed before identity preflight: {}",
        single_error.message
    );

    let batch_payload = json!({
        "engine_requests": [request, tampered],
        "market_data_bundle": manifest,
        "market_data_bundle_root": missing_root,
        "artifact_output_dir": null,
        "artifact_run_id": null
    });
    let batch = handle_engine_service_request(service_request(
        EngineServiceCommand::ExecuteEngineRequestBatch,
        batch_payload,
    ));
    assert_eq!(batch.status, EngineServiceStatus::Error);
    let batch_error = batch.error.expect("batch preflight rejection");
    assert!(
        batch_error.message.contains("reference") && batch_error.message.contains("identity"),
        "batch loaded/replayed before validating every identity: {}",
        batch_error.message
    );
}
