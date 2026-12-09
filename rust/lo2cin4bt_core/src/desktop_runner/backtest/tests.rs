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
    config["data"]["provider"] = json!("csv");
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
fn generic_file_provider_resolves_the_connector_before_request_admission() {
    let mut config = json!({"data":{"provider":"file","open":{"path":"open.pq"},
        "stream_binding":{"execution_stream_id":"execution"},
        "bar_time":{"streams":[{"stream_id":"execution","source":{"kind":"external","provider_id":"file"}}]}
    }});
    ingress::resolve_file_provider(&mut config).unwrap();
    assert_eq!(config["data"]["provider"], "parquet");
    assert_eq!(
        config["data"]["bar_time"]["streams"][0]["source"]["provider_id"],
        "parquet"
    );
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
    for period in [20, 50] {
        let row = BTreeMap::from([("period".to_owned(), json!(period))]);
        let result = resolve_candidate(&compiled["engine_request"], &row).unwrap();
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
    config["data"]["provider"] = json!("csv");
    assert_eq!(submit(&config)["code"], "workflow_contract");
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

#[test]
fn cancellation_during_ingress_removes_the_owned_snapshot() {
    use std::{cell::Cell, fs, path::Path};

    let root = tempfile::tempdir().unwrap();
    let config_path = root.path().join("single.json");
    let mut config: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/weight_baseline/qqq_sma_cross.json"
    ))
    .unwrap();
    config["platform"]["workflow_id"] = json!("single_backtest");
    config["universe"]["symbols"] = json!(["AAA"]);
    config["parameter_domains"] = json!({});
    config["combo_limits"] = json!({});
    config["simulation"]["account"]["balance_mode"] = json!("normalized_equity");
    config["computed_fields"][0]["period"] = json!(2);
    config["computed_fields"][1]["period"] = json!(9);
    config["data"]["provider"] = json!("csv");
    config["data"].as_object_mut().unwrap().remove("benchmark");
    config["data"]["start_date"] = json!("2024-03-08");
    config["data"]["end_date"] = json!("2024-07-06");
    config["data"]["bar_time"]["streams"][0]["source"] =
        json!({"kind":"external","provider_id":"csv"});
    let calendar_table = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(
            "../../tests/fixtures/v230/cross-market-replay-v1/tables/session_windows_xnys.parquet",
        )
        .canonicalize()
        .unwrap();
    config["data"]["session_window_authority"] = json!({
        "calendar_id":"XNYS","rules_version":"fixture-2024-v1",
        "logical_rows_hash":"5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4",
        "table_path":calendar_table
    });
    for (name, value) in [
        ("open", 100),
        ("high", 102),
        ("low", 98),
        ("close", 101),
        ("volume", 1000),
    ] {
        let path = root.path().join(format!("{name}.csv"));
        fs::write(&path, format!("Time,AAA\n2024-03-08,{value}\n")).unwrap();
        config["data"][name] = json!({"path":path});
    }
    fs::write(&config_path, config.to_string()).unwrap();
    let canceled = Cell::new(false);
    let outcome = run(
        json!({"content":config.to_string(),"repo_root":root.path(),"run_id":"native-cancel",
        "config_path":config_path,"config_filename":"single.json","server_session_id":"test",
        "owner_pid":std::process::id(),"owner_process_started_at":null}),
        &|| canceled.get(),
        &|event| {
            if event["step"] == "market_data_ingress" {
                canceled.set(true);
            }
        },
    );
    assert!(canceled.get(), "{outcome:?}");
    assert!(outcome.is_err(), "{outcome:?}");
    let app = root.path().join("outputs/app");
    for directory in [
        "run_registry",
        "result_packages",
        "chart_payloads",
        "run_snapshots",
    ] {
        assert_eq!(
            fs::read_dir(app.join(directory))
                .map(|files| files.count())
                .unwrap_or(0),
            0
        );
    }
}
