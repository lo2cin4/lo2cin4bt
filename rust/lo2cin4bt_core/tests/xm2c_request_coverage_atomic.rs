// Reuse the certified atomic descriptor fixture without changing the legacy test.
include!("v230_phase2_atomic_ingress_request.rs");

use lo2cin4bt_core::engine_request::{
    CalendarIdentityV1, MaterializedCoverageV1, StreamRequestCoverageV1, WindowIdentityBoundaryV1,
    WindowIdentityKindV1, WindowIdentityV1, REQUEST_COVERAGE_CONTRACT_VERSION,
};

fn coverage(calendar_id: &str, timezone: &str) -> serde_json::Value {
    let mut window = WindowIdentityV1 {
        kind: WindowIdentityKindV1::SessionDate,
        start: "2000-01-03".to_owned(),
        end_exclusive: "2000-02-01".to_owned(),
        boundary: WindowIdentityBoundaryV1::LeftClosedRightOpen,
        calendar_id: calendar_id.to_owned(),
        timezone: timezone.to_owned(),
        calendar_rules_version: "fixture-v1".to_owned(),
        calendar_logical_rows_hash: "a".repeat(64),
        identity_hash: String::new(),
    };
    window.identity_hash = window.computed_identity_hash().unwrap();
    let mut materialized = MaterializedCoverageV1 {
        coverage_kind: "session_windows".to_owned(),
        calendar_identity: CalendarIdentityV1 {
            calendar_id: calendar_id.to_owned(),
            timezone: timezone.to_owned(),
            calendar_rules_version: "fixture-v1".to_owned(),
            logical_rows_hash: "a".repeat(64),
        },
        requested_window_identity_hash: window.identity_hash.clone(),
        session_window_table: "session_windows_fixture".to_owned(),
        session_window_table_logical_hash: "b".repeat(64),
        first_session_label: None,
        last_session_label: None,
        session_count: 0,
        row_count: 0,
        coverage_identity_hash: String::new(),
    };
    materialized.coverage_identity_hash = materialized.computed_identity_hash().unwrap();
    serde_json::to_value(StreamRequestCoverageV1 {
        declared_request_window: window,
        materialized_coverage: Some(materialized),
    })
    .unwrap()
}

#[test]
fn atomic_preflight_preserves_independent_stream_coverage_and_all_closed_zero() {
    let root = tempfile::tempdir().unwrap();
    let mut input = request(root.path().to_str().unwrap());
    input.execution_artifact.request_coverage = Some(coverage("XNYS", "America/New_York"));
    input.reference_artifacts[0].request_coverage = Some(coverage("XKRX", "Asia/Seoul"));
    validate_market_data_bundle_v3_atomic_ingress_request(&input).unwrap();
    assert_eq!(
        input.execution_artifact.request_coverage.as_ref().unwrap()["materialized_coverage"]
            ["row_count"],
        0
    );
    assert_ne!(
        input.execution_artifact.request_coverage,
        input.reference_artifacts[0].request_coverage
    );
    assert_eq!(REQUEST_COVERAGE_CONTRACT_VERSION, "xm2c-1");
}

#[test]
fn atomic_preflight_rejects_missing_reference_coverage() {
    let root = tempfile::tempdir().unwrap();
    let mut input = request(root.path().to_str().unwrap());
    input.execution_artifact.request_coverage = Some(coverage("XNYS", "America/New_York"));
    let error = validate_market_data_bundle_v3_atomic_ingress_request(&input).unwrap_err();
    assert!(error.contains("every reference"));
}

#[test]
fn atomic_preflight_rejects_coverage_hash_tamper() {
    let root = tempfile::tempdir().unwrap();
    let mut input = request(root.path().to_str().unwrap());
    let mut execution = coverage("XNYS", "America/New_York");
    execution["declared_request_window"]["identity_hash"] = json!("0".repeat(64));
    input.execution_artifact.request_coverage = Some(execution.clone());
    input.reference_artifacts[0].request_coverage = Some(execution);
    let error = validate_market_data_bundle_v3_atomic_ingress_request(&input).unwrap_err();
    assert!(error.contains("identity_hash") || error.contains("hash"));
}
#[test]
fn manifest_replay_input_rejects_coverage_identity_tamper_at_deserialize() {
    let mut value: serde_json::Value = serde_json::from_str(include_str!(
        "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
    ))
    .unwrap();
    let valid = coverage("XNYS", "America/New_York");
    value["execution_stream"]["request_coverage"] = valid;
    serde_json::from_value::<lo2cin4bt_core::market_data_kernel::MarketDataBundleV3>(value.clone())
        .unwrap();
    value["execution_stream"]["request_coverage"]["declared_request_window"]["identity_hash"] =
        json!("0".repeat(64));
    assert!(
        serde_json::from_value::<lo2cin4bt_core::market_data_kernel::MarketDataBundleV3>(value)
            .is_err()
    );
}
