use lo2cin4bt_core::{
    validate_market_data_bundle_v3_atomic_ingress_request,
    MarketDataBundleV3AtomicIngressSealRequest,
};
use serde_json::json;
use tempfile::tempdir;

fn descriptor(root: &str, role: &str, token: &str) -> serde_json::Value {
    let feature = if role == "reference" {
        Some(json!({
            "schema_version": "external_feature_time.v1",
            "feature_id": "ref_a"
        }))
    } else {
        None
    };
    let mut value = json!({
        "artifact_root": root,
        "artifact_relative_path": "raw.parquet",
        "content_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "capability": {
            "ownership_token": token,
            "allocator_root": root,
            "artifact_relative_path": "raw.parquet",
            "expected_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        },
        "metadata_accounting": {
            "reserved_rows": 1,
            "reserved_encoded_bytes": 10,
            "reservation_phase": "before_python_materialization"
        },
        "provider_id": "yfinance",
        "connector_id": "yfinance_python_v1",
        "source_identity": {},
        "session_windows": [{"session_label": "2024-03-11"}],
        "calendar_rules_version": "fixture-v1"
    });
    if let Some(feature) = feature {
        value["feature_spec"] = feature;
        value.as_object_mut().unwrap().remove("provider_id");
    }
    value
}

fn request(root: &str) -> MarketDataBundleV3AtomicIngressSealRequest {
    serde_json::from_value(json!({
        "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": descriptor(root, "execution", "loader-cap-exec"),
        "reference_artifacts": [descriptor(root, "reference", "loader-cap-ref")],
        "aggregate_metadata": {
            "reserved_rows": 2,
            "reserved_encoded_bytes": 20,
            "max_rows": 8192,
            "max_encoded_bytes": 67108864,
            "reservation_mode": "streaming_before_materialize"
        }
    }))
    .unwrap()
}

#[test]
fn descriptor_preflight_is_side_effect_free_and_accepts_valid_request() {
    let root = tempdir().unwrap();
    let input = request(root.path().to_str().unwrap());
    validate_market_data_bundle_v3_atomic_ingress_request(&input).unwrap();
    assert!(root.path().exists());
}

#[test]
fn descriptor_preflight_rejects_duplicate_capability_tokens() {
    let root = tempdir().unwrap();
    let mut input = request(root.path().to_str().unwrap());
    input.reference_artifacts[0].capability["ownership_token"] = json!("loader-cap-exec");
    let error = validate_market_data_bundle_v3_atomic_ingress_request(&input).unwrap_err();
    assert!(error.contains("ownership tokens must be unique"));
}

#[test]
fn descriptor_preflight_rejects_aggregate_mismatch_before_io() {
    let root = tempdir().unwrap();
    let mut input = request(root.path().to_str().unwrap());
    input.aggregate_metadata.reserved_rows = 3;
    let error = validate_market_data_bundle_v3_atomic_ingress_request(&input).unwrap_err();
    assert!(error.contains("aggregate reservation does not match"));
}

#[path = "xm2c_request_coverage_atomic.rs"]
mod xm2c_request_coverage_atomic;
