use std::fs;
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::time::Duration;

use approx::assert_abs_diff_eq;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};

pub(in crate::desktop_runner) const BARS: [(&str, f64); 9] = [
    ("2024-01-02", 10.0),
    ("2024-01-03", 9.0),
    ("2024-01-04", 8.0),
    ("2024-01-05", 11.0),
    ("2024-01-08", 12.0),
    ("2024-01-09", 8.0),
    ("2024-01-10", 9.0),
    ("2024-01-11", 11.0),
    ("2024-01-12", 10.0),
];

pub(in crate::desktop_runner) fn listen() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").unwrap()
}

pub(in crate::desktop_runner) fn accept(listener: TcpListener) -> TcpStream {
    listener.set_nonblocking(true).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let socket = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("Mock accept: {error}"),
        }
    };
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
}

fn config(provider: &str, port: u16, matrix: bool) -> Value {
    let mut config: Value = serde_json::from_str(include_str!(
        "../../../../../../backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    )).unwrap();
    let data = config["data"].as_object_mut().unwrap();
    data.remove("provider");
    data.remove("tradable_benchmark");
    data.remove("benchmark");
    config["data"]["source"] = json!(provider);
    config["data"]["provider_options"] = json!({"host":"127.0.0.1","port":port});
    config["data"]["bar_time"]["streams"][0]["source"]["provider_id"] = json!(provider);
    config["data"]["bar_time"]["price_model"] = json!({
        "price_basis":if provider == "futu" { "raw" } else { "split_adjusted" },
        "corporate_action_policy":if provider == "futu" { "not_available" } else { "provider_applied" }
    });
    config["data"]["start_date"] = json!("2024-01-02");
    config["data"]["end_date"] = json!("2024-01-13");
    config["data"]["start_policy"] = json!("common_available");
    config["simulation"] = json!({"account":{"starting_balance":10_000.0}});
    config["computed_fields"] = json!([
        {"name":"short_ma","type":"formula","definition":"fast"},
        {"name":"long_ma","type":"formula","expression":"sma(close, slow)"}
    ]);
    config["params"] = json!({"slow":3,"fast":1});
    config["parameter_domains"] = if matrix {
        json!({"fast":[1,2]})
    } else {
        json!({})
    };
    config["combo_limits"] = json!({"warn_combos":10,"hard_cap_combos":20});
    config["platform"]["display_label"] =
        json!(format!("QQQ | Formula history fixture | {provider}"));
    config["platform"]["workflow_id"] = json!(if matrix {
        "parameter_matrix"
    } else {
        "single_backtest"
    });
    config
}

fn submission(root: &Path, provider: &str, port: u16, matrix: bool) -> Value {
    let path = root.join("workspace/runs/test.json");
    let definitions = root.join("workspace/indicators/custom");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::create_dir_all(&definitions).unwrap();
    fs::write(
        definitions.join("fast.json"),
        r#"{"expression":"sma(CLOSE, fast)","params":{"fast":2}}"#,
    )
    .unwrap();
    let mut config = config(provider, port, matrix);
    if provider == "futu" && matrix {
        config["data"]["benchmark"] = json!({"provider": "futu", "symbol": "QQQ", "label": "QQQ"});
    }
    fs::write(&path, config.to_string()).unwrap();
    json!({"content":config.to_string(),"repo_root":root,"config_path":path,
        "admission":crate::desktop_runner::test_admission(root,&config,None),
        "config_filename":"test.json","run_id":"broker-test","server_session_id":"broker-test",
        "owner_pid":std::process::id(),"owner_process_started_at":null})
}

pub(in crate::desktop_runner) fn backtest(provider: &str, port: u16, matrix: bool) {
    let root = tempfile::tempdir().unwrap();
    let result = super::super::super::backtest::run_with_ingress(
        crate::strategy_compiler::AdmissionIntent::CompatibilityVerification,
        submission(root.path(), provider, port, matrix),
        &|| false,
        &|_| {},
        &super::super::run,
    )
    .unwrap();
    assert_eq!(result["status"], "completed", "{result}");
    let app = root.path().join("outputs/app");
    let read = super::super::super::selected_replay::read_json;
    let registry = read(&app.join("run_registry/broker-test.json")).unwrap();
    let locator = registry["market_data_bundle_manifest"].as_str().unwrap();
    assert!(crate::saved_result_path::relative_path(locator));
    let manifest_path = app.join(locator);
    let manifest = read(&manifest_path).unwrap();
    assert_eq!(
        manifest["execution_stream"]["connector_id"],
        format!("{provider}_rust_v1")
    );
    assert_eq!(
        manifest["tables"]["execution_rows"]["row_count"],
        BARS.len()
    );
    let rows = &manifest["tables"]["execution_rows"];
    let file = fs::File::open(
        manifest_path
            .parent()
            .unwrap()
            .join(rows["path"].as_str().unwrap()),
    )
    .unwrap();
    let batch = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    for (name, difference) in [
        ("open", 0.0),
        ("high", 1.0),
        ("low", -1.0),
        ("close", 0.0),
        ("volume", 0.0),
    ] {
        let column = batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        for (i, &(_, close)) in BARS.iter().enumerate() {
            assert_eq!(
                column.value(i),
                if name == "volume" {
                    100.0
                } else {
                    close + difference
                }
            );
        }
    }
    let package = read(&app.join("result_packages/broker-test.json")).unwrap();
    assert_eq!(package["status"], "committed");
    let candidates = package["candidates"].as_array().unwrap();
    assert_eq!(candidates.len(), if matrix { 2 } else { 1 });
    // On these bars both fast periods cross on the same dates. The file and
    // inline formula pair must produce the same returns on both connectors.
    let summary =
        read(&app.join("run_snapshots/broker-test/portfolio_matrix_summary.json")).unwrap();
    let rows = summary["rows"].as_array().unwrap();
    assert_eq!(rows.len(), candidates.len());
    for row in rows {
        assert_eq!(row["trade_count"], 3);
        assert_abs_diff_eq!(
            row["total_return"].as_f64().unwrap(),
            -0.25336994003125,
            epsilon = 1e-12
        );
        assert_abs_diff_eq!(
            row["max_drawdown"].as_f64().unwrap(),
            -0.33433333333333337,
            epsilon = 1e-12
        );
    }
    if matrix {
        for (candidate, fast) in candidates.iter().zip([1, 2]) {
            assert!(candidate["candidate_id"]
                .as_str()
                .unwrap()
                .ends_with(&format!("fast_{fast}")));
        }
    }
    if provider == "futu" {
        assert_eq!(
            manifest["tables"]["reference_rows"]["benchmark_qqq"]["row_count"],
            BARS.len()
        );
    }
    let mut payload = submission(root.path(), provider, port, matrix);
    let mut strategy: Value = serde_json::from_str(payload["content"].as_str().unwrap()).unwrap();
    strategy["data"]["sealed_bundle_reuse"] = json!({"source_run_id":"broker-test",
        "bundle_id":manifest["bundle_id"],"content_hash":manifest["seal"]["content_hash"]});
    fs::write(root.path().join("workspace/runs/test.json"), strategy.to_string()).unwrap();
    payload["content"] = json!(strategy.to_string());
    payload["admission"] = json!(crate::desktop_runner::test_admission(root.path(), &strategy, None));
    payload["run_id"] = json!("broker-offline");
    let result = super::super::super::backtest::run_with_ingress(
        crate::strategy_compiler::AdmissionIntent::CompatibilityVerification,
        payload, &|| false, &|_| {}, &|_, _, _| panic!("Unexpected broker connection"),
    ).unwrap();
    assert_eq!(result["status"], "completed");
}

pub(in crate::desktop_runner) fn wfa(provider: &str, port: u16) {
    let root = tempfile::tempdir().unwrap();
    let mut payload = submission(root.path(), provider, port, true);
    let config = json!({
        "schema_version":"wfa_run","strategy_run_path":"workspace/runs/test.json",
        "platform":{"workflow_id":"walk_forward_analysis"},
        "windowing":{"mode":"rolling","size_mode":"fixed","train_size":3,"test_size":3},
        "optimizer":{"type":"grid","objectives":["total_return","sharpe"]}
    });
    let path = root.path().join("workspace/wfa/test.json");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, config.to_string()).unwrap();
    let strategy: Value = serde_json::from_str(payload["content"].as_str().unwrap()).unwrap();
    payload["admission"] = json!(crate::desktop_runner::test_admission(
        root.path(),
        &config,
        Some(&strategy)
    ));
    payload["content"] = json!(config.to_string());
    payload["config_path"] = json!(path);
    let result = super::super::super::wfa::run_with_intent(|_, _| crate::strategy_compiler::AdmissionIntent::CompatibilityVerification, payload, &|| false, &|_| {}).unwrap();
    assert_eq!(result["status"], "completed", "{result}");
    let app = root.path().join("outputs/app");
    let snapshot = app.join("run_snapshots/broker-test");
    let read = super::super::super::selected_replay::read_json;
    let bundle = read(&snapshot.join("market_data_bundle_ref.json")).unwrap();
    let dashboard = read(
        &root
            .path()
            .join("outputs/app/chart_payloads/broker-test/wfa_dashboard_payload.json"),
    )
    .unwrap();
    let rows = dashboard["rows"].as_array().unwrap();
    assert_eq!(dashboard["batch_metadata"]["search_candidate_count"], 2);
    assert_eq!(rows.len(), 2);
    // The tied IS candidates select the first fast period. The first OOS
    // account enters at 12 and marks at 8. The second only incurs entry costs.
    for (row, (window, expected)) in rows.iter().zip([(1, -0.33433333333333337), (2, -0.0015)]) {
        assert_eq!(row["window_id"], window);
        assert_eq!(row["objective"], "total_return");
        assert_eq!(
            row["candidate_id"],
            "qqq_daily_sma_cross_yfinance_example:walk_forward_analysis:fast_1"
        );
        assert_abs_diff_eq!(
            row["oos_total_return"].as_f64().unwrap(),
            expected,
            epsilon = 1e-12
        );
    }
    let stitched = &dashboard["stitched_oos"];
    assert_eq!(stitched["sharpe"]["window_count"], 1);
    assert_eq!(stitched["total_return"]["window_count"], 2);
    assert_abs_diff_eq!(
        stitched["total_return"]["metrics"]["total_return"]
            .as_f64()
            .unwrap(),
        -0.3353318333333334,
        epsilon = 1e-12
    );
    let locator = bundle["manifest_path"].as_str().unwrap();
    assert!(crate::saved_result_path::relative_path(locator));
    let manifest = read(&app.join(locator)).unwrap();
    assert_eq!(
        manifest["execution_stream"]["connector_id"],
        format!("{provider}_rust_v1")
    );
    assert_eq!(
        manifest["tables"]["execution_rows"]["row_count"],
        BARS.len()
    );
}

#[test]
fn g06_formula_inline_file_matrix() {
    use crate::computed_fields::{NumericHistory, StoredField};
    use std::collections::BTreeMap;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let payload = submission(root, "futu", 11111, true);
    let mut config: Value = serde_json::from_str(payload["content"].as_str().unwrap()).unwrap();
    let compile = |config: &Value| {
        crate::strategy_compiler::compile_in(config.to_string().as_bytes(), crate::strategy_compiler::AdmissionIntent::CompatibilityVerification, root)
    };
    let file = compile(&config).unwrap();
    config["computed_fields"][0] = json!({
        "name":"short_ma","type":"formula","expression":"sma(CLOSE, fast)"
    });
    let inline = compile(&config).unwrap();
    assert_eq!(file["candidate_count"], 2);
    assert_eq!(file["engine_request"], inline["engine_request"]);
    let fields = BTreeMap::from([(
        "close".to_owned(),
        StoredField::new(NumericHistory::from_slice(&[10., 9., 8., 11.]).unwrap()),
    )]);
    for (period, expected) in [(1., [10., 9., 8., 11.]), (2., [f64::NAN, 9.5, 8.5, 9.5])] {
        let expression = file["normalized_config"]["computed_fields"][0]["expression"]
            .as_str()
            .unwrap();
        let actual = crate::formula_indicator::evaluate(
            expression,
            &BTreeMap::from([("fast".to_owned(), period)]),
            &fields,
            4,
            1,
        )
        .unwrap();
        for (price, average) in actual.as_slice().iter().zip(expected) {
            assert!((*price == average) || (price.is_nan() && average.is_nan()));
        }
    }
    assert!(crate::formula_indicator::evaluate(
        "sma(close, 2)",
        &BTreeMap::new(),
        &BTreeMap::new(),
        4,
        1
    )
    .is_err());
    for domain in [json!([1, 0]), json!([1, 1.5]), json!([1, 10001])] {
        config["parameter_domains"]["fast"] = domain;
        assert!(compile(&config).is_err());
    }
}

#[test]
fn compile_rejects_invalid_formula_domains_and_workspace_paths() {
    let root = tempfile::tempdir().unwrap();
    let mut config = config("futu", 11111, true);
    config["computed_fields"][0] =
        json!({"name":"short_ma","type":"formula","expression":"lag(close, fast)"});
    config["parameter_domains"]["fast"] = json!([0, -1]);
    let compile = |config: &Value| {
        crate::strategy_compiler::compile_in(config.to_string().as_bytes(), crate::strategy_compiler::AdmissionIntent::CompatibilityVerification, root.path())
    };
    assert!(compile(&config)
        .unwrap_err()
        .to_string()
        .contains("window must be an integer"));
    config["computed_fields"][0] =
        json!({"name":"short_ma","type":"formula","definition":"../untrusted"});
    assert!(compile(&config)
        .unwrap_err()
        .to_string()
        .contains("definition must be a name"));
}
