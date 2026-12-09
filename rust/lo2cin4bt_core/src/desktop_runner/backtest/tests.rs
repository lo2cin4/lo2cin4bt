use super::*;

const PERPETUAL: &str =
    include_str!("../../../../../tests/fixtures/perpetual/strategy-run-config-binding.json");

fn submit(config: &Value) -> Value {
    run(json!({"content":config.to_string()}), &|| false, &|_| {}).unwrap()
}

#[test]
fn unsupported_sources_and_workflows_fall_back_before_compilation() {
    let mut config: Value = serde_json::from_str(PERPETUAL).unwrap();
    for provider in ["futu", "ibkr"] {
        config["data"]["provider"] = json!(provider);
        assert_eq!(submit(&config)["code"], "broker_sdk");
    }
    config["data"]["provider"] = json!("binance");
    config["platform"]["workflow_id"] = json!("rolling_validation");
    assert_eq!(submit(&config)["code"], "workflow_contract");
    assert_eq!(submit(&json!({"dataloader":{}}))["code"], "legacy_config");
}

#[test]
fn sidecar_admission_checks_compiler_evidence_roles() {
    let request = json!({"data_requirements":{"provider":"binance"}});
    let plan = |role| json!({"required_evidence":["execution_rows","session_windows",role]});
    assert!(sidecar_boundary(&request, &plan("execution_stream.account_inputs")).is_none());
    for role in [
        "reference_rows.rate",
        "stock_basis_action_evidence",
        "cash_execution_evidence",
    ] {
        assert_eq!(
            sidecar_boundary(&request, &plan(role)).unwrap()["code"],
            "unsupported_sidecar"
        );
    }
    for provider in ["csv", "parquet", "yfinance", "coinbase"] {
        let request = json!({"data_requirements":{"provider":provider}});
        assert_eq!(
            sidecar_boundary(&request, &plan("execution_stream.account_inputs")).unwrap()["code"],
            "unsupported_sidecar"
        );
    }
}

#[test]
fn resolved_perpetual_candidates_rebind_account_identity_and_hash() {
    let compiled = strategy_compiler::compile(PERPETUAL.as_bytes(), false).unwrap();
    let request = &compiled["engine_request"];
    assert_eq!(
        resolve_candidate(request, &BTreeMap::new()).unwrap(),
        *request
    );

    let mut config: Value = serde_json::from_str(PERPETUAL).unwrap();
    config["platform"]["workflow_id"] = json!("parameter_matrix");
    config["computed_fields"][0]["period"] = json!({"param_ref":"period"});
    config["parameter_domains"] = json!({"period":{"type":"range","start":20,"end":50,"step":30}});
    let compiled = strategy_compiler::compile(config.to_string().as_bytes(), false).unwrap();
    let rows = candidate_parameters(&compiled).unwrap();
    assert_eq!(rows.len(), 2);
    for (row, period) in rows.iter().zip([20, 50]) {
        let result = resolve_candidate(&compiled["engine_request"], row).unwrap();
        let id = format!("generic_perpetual_config:parameter_matrix:period_{period}");
        assert_eq!(result["request_id"], id);
        assert_eq!(result["strategy"]["strategy_id"], id);
        let identity = &result["simulation"]["perpetual_execution_spec"]["account"]["identity"];
        for key in ["candidate_id", "execution_id", "strategy_id"] {
            assert_eq!(identity[key], id);
        }
        assert_ne!(result["request_hash"], compiled["request_hash"]);
        prepared_plan(&result).unwrap();
    }
    assert_eq!(submit(&config)["code"], "app_publication_unverified");
}

#[test]
fn canceled_admission_does_not_process_payload() {
    assert_eq!(
        run(Value::Null, &|| true, &|_| panic!(
            "canceled work emitted progress"
        ))
        .unwrap_err(),
        "Backtest canceled"
    );
}
