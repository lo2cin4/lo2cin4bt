// Reuse the certified Arrow fixture helpers without changing the legacy test.
include!("v230_phase2_python_connector_ingress.rs");

#[test]
fn request_coverage_round_trip_is_preserved_by_rust_transport() {
    let scratch = tempdir().expect("scratch");
    let output = tempdir().expect("output");
    let token = "0123456789abcdef0123456789abcdef";
    let (manifest_path, _manifest_hash, transport_hash) =
        write_transport(scratch.path(), Role::Execution, Tamper::None, token);
    let mut manifest: Value =
        serde_json::from_slice(&fs::read(&manifest_path).expect("manifest bytes"))
            .expect("manifest json");
    let mut window = serde_json::json!({
        "kind": "instant",
        "start": "2000-01-03T00:00:00Z",
        "end_exclusive": "2000-02-01T00:00:00Z",
        "boundary": "left_closed_right_open",
        "calendar_id": "XNYS",
        "timezone": "America/New_York",
        "calendar_rules_version": "xnys-test-v1",
        "calendar_logical_rows_hash": "a".repeat(64)
    });
    let identity_hash = sha256(&serde_jcs::to_vec(&window).expect("window jcs"));
    window["identity_hash"] = Value::String(identity_hash);
    let coverage = serde_json::json!({"declared_request_window": window});
    manifest["request_identity"]["request_coverage"] = coverage.clone();
    let manifest_bytes = serde_jcs::to_vec(&manifest).expect("manifest jcs");
    fs::write(&manifest_path, &manifest_bytes).expect("manifest rewrite");
    let mut input = request(
        scratch.path(),
        output.path(),
        Role::Execution,
        token,
        &manifest_path,
        &sha256(&manifest_bytes),
        &transport_hash,
    );
    input["request_coverage"] = coverage;

    let result = run_python_connector_ingress(input).expect("valid coverage transport");
    assert_eq!(
        result["request_coverage"]["declared_request_window"]["calendar_id"],
        "XNYS"
    );
}
