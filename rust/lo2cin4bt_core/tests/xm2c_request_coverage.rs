use std::collections::BTreeMap;

use lo2cin4bt_core::engine_request::{
    CalendarIdentityV1, MaterializedCoverageV1, RequestCoverageContractV1, StreamRequestCoverageV1,
    WindowIdentityBoundaryV1, WindowIdentityKindV1, WindowIdentityV1,
    REQUEST_COVERAGE_CONTRACT_VERSION,
};

fn window(end_exclusive: &str) -> WindowIdentityV1 {
    let mut value = WindowIdentityV1 {
        kind: WindowIdentityKindV1::Instant,
        start: "2000-01-03T00:00:00Z".to_owned(),
        end_exclusive: end_exclusive.to_owned(),
        boundary: WindowIdentityBoundaryV1::LeftClosedRightOpen,
        calendar_id: "XNYS".to_owned(),
        timezone: "America/New_York".to_owned(),
        calendar_rules_version: "xnys-test-v1".to_owned(),
        calendar_logical_rows_hash: "a".repeat(64),
        identity_hash: String::new(),
    };
    value.identity_hash = value.computed_identity_hash().unwrap();
    value
}

#[test]
fn same_calendar_different_windows_have_distinct_hashes() {
    assert_eq!(
        window("2000-01-06T00:00:00Z").identity_hash,
        "6e1258b110256b4f8266a1e176d0ab994449435a3d58e6e13fd10791304cc16d"
    );
    assert_ne!(
        window("2000-01-06T00:00:00Z").identity_hash,
        window("2000-02-01T00:00:00Z").identity_hash
    );
}

#[test]
fn all_closed_coverage_is_valid_and_preserves_declared_window() {
    let declared = window("2000-01-04T00:00:00Z");
    let mut coverage = MaterializedCoverageV1 {
        coverage_kind: "session_windows".to_owned(),
        calendar_identity: CalendarIdentityV1 {
            calendar_id: declared.calendar_id.clone(),
            timezone: declared.timezone.clone(),
            calendar_rules_version: declared.calendar_rules_version.clone(),
            logical_rows_hash: declared.calendar_logical_rows_hash.clone(),
        },
        requested_window_identity_hash: declared.identity_hash.clone(),
        session_window_table: "xnys_sessions".to_owned(),
        session_window_table_logical_hash: "b".repeat(64),
        first_session_label: None,
        last_session_label: None,
        session_count: 0,
        row_count: 0,
        coverage_identity_hash: String::new(),
    };
    coverage.coverage_identity_hash = coverage.computed_identity_hash().unwrap();
    let contract = RequestCoverageContractV1 {
        contract_version: REQUEST_COVERAGE_CONTRACT_VERSION.to_owned(),
        execution: StreamRequestCoverageV1 {
            declared_request_window: declared,
            materialized_coverage: Some(coverage),
        },
        references: BTreeMap::new(),
    };
    contract.validate().unwrap();
}

#[test]
fn hash_mismatch_and_unknown_fields_fail_closed() {
    let mut invalid = window("2000-01-06T00:00:00Z");
    invalid.identity_hash = "0".repeat(64);
    assert!(invalid.validate().is_err());

    let contract = RequestCoverageContractV1 {
        contract_version: REQUEST_COVERAGE_CONTRACT_VERSION.to_owned(),
        execution: StreamRequestCoverageV1 {
            declared_request_window: window("2000-01-06T00:00:00Z"),
            materialized_coverage: None,
        },
        references: BTreeMap::new(),
    };
    let mut value = serde_json::to_value(contract).unwrap();
    value["execution"]["unknown"] = serde_json::json!(true);
    assert!(serde_json::from_value::<RequestCoverageContractV1>(value).is_err());
}
