use lo2cin4bt_core::provider_authority::{
    active_provider_connector_authority, parse_active_provider_connector_authority,
};

#[test]
fn rust_reads_the_same_active_registry_and_rejects_the_blueprint() {
    let authority = active_provider_connector_authority().expect("active registry must parse");
    assert_eq!(authority.registry_role, "active_runtime");
    assert_eq!(authority.bundle_contract, "market_data_bundle.v3");
    assert_eq!(
        authority.connectors["binance"].connector_id,
        "binance_rust_v1"
    );
    assert_eq!(authority.connectors["csv"].source_kind, "file_source");
    assert_eq!(
        authority.connectors["xlsx"].supported_scopes,
        ["execution", "reference"]
    );
    for source_id in ["binance", "coinbase", "yfinance", "futu", "ibkr"] {
        assert_eq!(authority.connectors[source_id].source_kind, "provider");
        assert_eq!(
            authority.connectors[source_id].supported_scopes,
            ["execution", "reference"]
        );
        assert_eq!(
            authority.connectors[source_id].output_contract.as_deref(),
            Some("market_data_ingress_batch.v1")
        );
        assert_eq!(
            authority.connectors[source_id].transport_shape,
            "arrow_record_batch"
        );
    }
    for source_id in ["csv", "parquet", "xlsx"] {
        assert_eq!(authority.connectors[source_id].source_kind, "file_source");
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
    let mut value: serde_json::Value = serde_json::from_str(active).unwrap();
    value["connectors"]["binance"]["output_contract"] = serde_json::Value::Null;
    value["connectors"]["binance"]["transport_shape"] =
        serde_json::json!("python_dict_of_wide_dataframes");
    let error = parse_active_provider_connector_authority(&value.to_string())
        .expect_err("v3 cannot retain an internal v2 connector transport");
    assert!(error.to_string().contains("must emit Arrow ingress v1"));

    for connector in value["connectors"].as_object_mut().unwrap().values_mut() {
        connector["output_contract"] = serde_json::json!("market_data_ingress_batch.v1");
        connector["transport_shape"] = serde_json::json!("arrow_record_batch");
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
