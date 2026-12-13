use lo2cin4bt_core::provider_authority::{
    active_provider_connector_authority, parse_active_provider_connector_authority,
};

#[test]
fn rust_reads_the_same_active_registry_and_rejects_the_blueprint() {
    let authority = active_provider_connector_authority().expect("active registry must parse");
    assert_eq!(authority.registry_role, "active_runtime");
    assert_eq!(authority.bundle_contract, "market_data_bundle.v3");
    assert_eq!(authority.connectors.len(), 7);
    assert!(!authority.connectors.contains_key("xlsx"));
    assert!(!authority.aliases.contains_key(".xlsx"));
    for (source_id, connector_id) in [
        ("binance", "binance_rust_v1"),
        ("coinbase", "coinbase_rust_v1"),
        ("yfinance", "yahoo_v8_rust_v1"),
        ("futu", "futu_rust_v1"),
        ("ibkr", "ibkr_rust_v1"),
        ("csv", "csv_rust_v1"),
        ("parquet", "parquet_rust_v1"),
    ] {
        let connector = &authority.connectors[source_id];
        assert_eq!(connector.connector_id, connector_id);
        assert_eq!(connector.language, "rust");
        let kind = match source_id {
            "csv" | "parquet" => "file_source",
            _ => "provider",
        };
        assert_eq!(connector.source_kind, kind);
        assert_eq!(
            connector.supported_scopes,
            ["execution", "reference"]
        );
        assert_eq!(
            connector.output_contract.as_deref(),
            Some("market_data_ingress_batch.v1")
        );
        assert_eq!(connector.transport_shape, "arrow_record_batch");
    }

    let blueprint = include_str!(
        "../../../backtester/contracts/runtime/examples/provider-connector-authority-v1.example.json"
    );
    let error = parse_active_provider_connector_authority(blueprint)
        .expect_err("target blueprint must never be executable");
    let message = error.to_string();
    assert!(
        message.contains("registry_role=target_blueprint"),
        "{message}"
    );
    assert!(!message.contains("unknown field"), "{message}");
    assert!(!message.contains("invalid JSON"), "{message}");
}

#[test]
fn target_schema_fields_reach_activation_prerequisite_validation() {
    active_provider_connector_authority().expect("current production registry must remain valid");

    let blueprint = include_str!(
        "../../../backtester/contracts/runtime/examples/provider-connector-authority-v1.example.json"
    );
    let mut value: serde_json::Value = serde_json::from_str(blueprint).unwrap();
    value["registry_role"] = serde_json::json!("active_runtime");
    for connector in value["connectors"].as_object_mut().unwrap().values_mut() {
        connector["activation_state"] = serde_json::json!("active");
    }
    value["activation_prerequisites"][0]["status"] = serde_json::json!("blocked");

    let error = parse_active_provider_connector_authority(&value.to_string())
        .expect_err("blocked prerequisite must prevent activation");
    let message = error.to_string();
    assert!(
        message
            .contains("activation prerequisite legacy_xls_public_contract_resolution is blocked"),
        "{message}"
    );
    assert!(!message.contains("unknown field"), "{message}");
    assert!(!message.contains("invalid JSON"), "{message}");
}

#[test]
fn active_v3_requires_every_connector_to_emit_arrow_ingress() {
    let active =
        include_str!("../../../backtester/contracts/runtime/provider-connector-authority-v1.json");
    let value: serde_json::Value = serde_json::from_str(active).unwrap();
    for source in value["connectors"].as_object().unwrap().keys() {
        for field in ["output_contract", "transport_shape"] {
            let mut invalid = value.clone();
            invalid["connectors"][source][field] = match field {
                "output_contract" => serde_json::Value::Null,
                _ => serde_json::json!("unsupported_transport"),
            };
            let error = parse_active_provider_connector_authority(&invalid.to_string())
                .expect_err("v3 requires Arrow ingress for every native connector");
            assert!(
                error.to_string().contains(&format!(
                    "canonical source {source} must provide native Arrow ingress"
                )),
                "{source}.{field}: {error}"
            );
        }
    }
    parse_active_provider_connector_authority(&value.to_string())
        .expect("all-Arrow active v3 registry must be valid");
}

#[test]
fn active_runtime_rejects_the_retired_v2_bundle_contract() {
    let active =
        include_str!("../../../backtester/contracts/runtime/provider-connector-authority-v1.json");
    let mut value: serde_json::Value = serde_json::from_str(active).unwrap();
    value["bundle_contract"] = serde_json::json!("market_data_bundle.v2");

    let error = parse_active_provider_connector_authority(&value.to_string())
        .expect_err("the active runtime has exactly one v3 bundle route");
    assert!(error.to_string().contains("active contract"));
}
