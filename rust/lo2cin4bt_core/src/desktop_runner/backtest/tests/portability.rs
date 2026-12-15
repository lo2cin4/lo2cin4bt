use super::*;
use crate::desktop_runner::{market_data_ingress, selected_replay::read_json, test_admission};
use crate::yahoo_market_data_ingress::{
    YahooChartTransport, YahooChartWindow, YahooHttpError, YahooHttpResponse,
};
use std::{fs, path::Path};

struct Stock;
mod account_sections;
mod reuse;
impl YahooChartTransport for Stock {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        window: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError> {
        assert!(matches!(symbol, "QQQ" | "SPY"));
        assert_eq!(interval, "1d");
        let mut times = Vec::new();
        let mut close = Vec::new();
        for (day, price) in [
            (11, 105),
            (12, 102),
            (13, 99),
            (14, 106),
            (15, 108),
            (18, 110),
            (19, 110),
        ] {
            let time =
                chrono::DateTime::parse_from_rfc3339(&format!("2024-03-{day}T13:30:00Z")).unwrap();
            if time >= window.start && time < window.end_exclusive {
                times.push(time.timestamp());
                close.push(price);
            }
        }
        let n = times.len();
        let body = json!({"chart":{"error":null,"result":[{
            "meta":{"symbol":symbol,"currency":"USD","exchangeTimezoneName":"America/New_York"},
            "timestamp":times,"events":{"splits":{},"dividends":{}},
            "indicators":{"quote":[{"open":vec![100;n],"high":vec![115;n],
             "low":vec![95;n],"close":close,"volume":vec![1000000;n]}],
             "adjclose":[{"adjclose":close}]}
        }]}})
        .to_string();
        Ok(YahooHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })
    }
}

fn cash_fixture(root: &Path) {
    for (id, matrix) in [("cash-single", false), ("cash-matrix", true)] {
        let mut config:Value=serde_json::from_str(include_str!("../../../../../../backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json")).unwrap();
        config["data"]["start_date"] = json!("2024-03-11");
        config["data"]["end_date"] = json!("2024-03-19");
        config["data"].as_object_mut().unwrap().remove("benchmark");
        config["parameter_domains"] = json!({"short_ma":[1,2],"long_ma":[3]});
        config["combo_limits"] = json!({});
        config["fill_model"]["cost"] = json!({"slippage":0.0,"transaction_cost":0.0});
        config["simulation"]["cash_quantity_capability"]["fee_model"]["notional_bps"] = json!(0);
        config["simulation"]["cash_quantity_capability"]["slippage_model"]["bps"] = json!(0);
        if !matrix {
            config["platform"]["workflow_id"] = json!("single_backtest");
            config["parameter_domains"] = json!({});
            config["computed_fields"][0]["period"] = json!(1);
            config["computed_fields"][1]["period"] = json!(3);
        }
        publish_stock(root, id, &config);
    }
}

fn publish_stock(root: &Path, id: &str, config: &Value) {
    let path = root.join(format!("{id}.json"));
    fs::write(&path, config.to_string()).unwrap();
    let result = run_with_ingress(
        AdmissionIntent::NewRun,
        json!({"content":config.to_string(),"repo_root":root,"run_id":id,
            "admission":test_admission(root,config,None),"config_path":path,
            "config_filename":format!("{id}.json"),"server_session_id":"test","owner_pid":std::process::id()}),
        &|| false,
        &|_| {},
        &|plan, cancel, progress| {
            market_data_ingress::run_with_yahoo_transport(plan, cancel, progress, &mut Stock)
        },
    )
    .unwrap();
    assert_eq!(result["status"], "completed", "{result}");
}

#[test]
fn margin_and_benchmark_publish_verified_parquet_without_scratch_journals() {
    fn check_snapshot(dir: &Path) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                check_snapshot(&path);
            } else {
                assert!(
                    !path.to_string_lossy().ends_with(".in_progress.sqlite3"),
                    "{path:?}"
                );
            }
        }
    }

    let root = tempfile::tempdir().unwrap();
    let mut config: Value = serde_json::from_str(include_str!(
        "../../../../../../backtester/contracts/strategy/examples/strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json"
    ))
    .unwrap();
    // March 11 supplies the previous completed close for the first session.
    config["data"]["start_date"] = json!("2024-03-12");
    config["data"]["end_date"] = json!("2024-03-19");
    config["signals"]["entry"]["ordinal"] = json!(3);
    publish_stock(root.path(), "margin", &config);

    let app = root.path().join("outputs/app").canonicalize().unwrap();
    let snapshot = app.join("run_snapshots/margin");
    check_snapshot(&snapshot);
    let package = read_json(&app.join("result_packages/margin.json")).unwrap();
    assert_eq!(package["status"], "committed");
    let mut tables = std::collections::BTreeSet::new();
    for record in package["artifacts"].as_array().unwrap() {
        assert_ne!(record["artifact_type"], "cash_account_journal.v1");
        let path =
            crate::desktop_runner::selected_replay::record_path(&app, record, &|| false).unwrap();
        if path.extension().is_some_and(|ext| ext == "parquet") {
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                fs::File::open(&path).unwrap(),
            )
            .unwrap();
            assert_eq!(record["row_count"], reader.metadata().file_metadata().num_rows());
            let benchmark = path.starts_with(snapshot.join("managed_artifacts/benchmark_accounts"));
            tables.insert((benchmark, path.file_name().unwrap().to_owned()));
        }
    }
    for name in [
        "cash_financial_events.v1.parquet",
        "cash_execution_projection.v1.parquet",
        "cash_fill_lineage.v1.parquet",
        "cash_valuation_series.v1.parquet",
        "cash_equity_curve.v1.parquet",
    ] {
        for benchmark in [false, true] {
            assert!(tables.contains(&(benchmark, name.into())), "{name}, benchmark={benchmark}");
        }
    }
    let bundle = read_json(&snapshot.join("canonical_result_bundle.json")).unwrap();
    let candidate = &bundle["candidates"][0];
    let report = &candidate["run_validation"]["result_validation"];
    assert_eq!(report["status"], "valid");
    assert!(report["table_row_counts"]["fill_lineage"].as_u64().unwrap() > 0);
    let reply = crate::composition_files::desktop::selection::select(
        json!({"repo_root":root.path(),"run_id":"margin","candidate_id":candidate["strategy_id"]}),
        &|| false,
    )
    .unwrap();
    assert_eq!(reply["status"], 200, "{reply}");
    assert_eq!(reply["body"]["identity"]["candidate_id"], candidate["strategy_id"]);
}

#[test]
fn g01_cash_single_matrix_equivalence() {
    let root = tempfile::tempdir().unwrap();
    cash_fixture(root.path());
    let app = root.path().join("outputs/app");
    for id in ["cash-single", "cash-matrix"] {
        let summary =
            read_json(&app.join(format!("run_snapshots/{id}/portfolio_matrix_summary.json")))
                .unwrap();
        let rows = summary["rows"].as_array().unwrap();
        assert_eq!(rows.len(), if id == "cash-single" { 1 } else { 2 });
        let row = rows
            .iter()
            .find(|r| id == "cash-single" || r["semantic_combo"]["short_ma"] == 1)
            .unwrap();
        // March 14 close crosses the three-session mean. Size at $106
        // (floor(1,000,000/106) = 9,433 shares), buy at $100, mark at $110.
        // Uninvested cash is $56,700. Fees and slippage are zero.
        assert_eq!(row["Fill_count"], 1, "{row}");
        assert_eq!(row["final_equity"], 1_094_330.0);
        assert_abs_diff_eq!(row["total_return"].as_f64().unwrap(), 0.09433, epsilon = 1e-12);
    }
}

#[test]
fn composition_selection_verifies_fresh_relocated_native_results() {
    let root = tempfile::tempdir().unwrap();
    let original = root.path().join("before");
    let moved = root.path().join("moved workspace");
    fs::create_dir(&original).unwrap();
    cash_fixture(&original);
    binance_fixture(&original);
    fs::rename(original, &moved).unwrap();
    let app = moved.join("outputs/app");
    for run in ["cash-single", "cash-matrix", "perp-single", "perp-matrix"] {
        let package = read_json(&app.join(format!("result_packages/{run}.json"))).unwrap();
        for row in package["candidates"].as_array().unwrap() {
            let id = &row["candidate_id"];
            let reply = crate::composition_files::desktop::selection::select(
                json!({"repo_root":moved,"run_id":run,"candidate_id":id}), &|| false,
            ).unwrap();
            assert_eq!(reply["status"], 200, "{run} {id}: {reply}");
            let body = &reply["body"];
            assert_eq!(body["schema_version"], "strategy_composition_source_selection.v1");
            assert_eq!(body["identity"]["candidate_id"], *id);
            assert_eq!(body["identity"]["run_id"], run);
            assert!(body["coverage_start_ms"].as_i64().unwrap() < body["coverage_end_ms"].as_i64().unwrap());
            let files = reply["files"].as_object().unwrap();
            assert!(files.contains_key(&format!("result_packages/{run}.json")));
            assert!(files.contains_key(&format!("run_registry/{run}.json")));
            assert!(files.keys().all(|path| crate::saved_result_path::relative_path(path)));
        }
    }
}

#[test]
fn g15_portable_full_tree_relocation() {
    use crate::composition_files::desktop::tests as composition;
    use crate::desktop_runner::{perpetual_reports, selected_replay, wfa};
    let temp = tempfile::tempdir().unwrap();
    let old = temp.path().join("original");
    let moved = temp
        .path()
        .join("elsewhere with spaces")
        .join("workspace-copy");
    fs::create_dir_all(&old).unwrap();
    fs::create_dir_all(moved.parent().unwrap()).unwrap();
    cash_fixture(&old);
    weights::golden_fixture(&old);
    binance_fixture(&old);
    wfa::tests::relocation_fixture(&old);
    composition::relocation_fixture(&old);
    fs::rename(&old, &moved).unwrap();
    assert!(!old.exists());
    let app = moved.join("outputs/app").canonicalize().unwrap();
    for run in [
        "cash-single",
        "cash-matrix",
        "perp-single",
        "perp-matrix",
        "perp-summary",
        "weights-matrix",
        "wfa-test",
        "portfolio",
    ] {
        let package = read_json(&app.join(format!("result_packages/{run}.json"))).unwrap();
        assert_eq!(package["status"], "committed", "{run}");
        let mut checked = 0;
        for record in package["artifacts"].as_array().unwrap() {
            let path = selected_replay::record_path(&app, record, &|| false).unwrap();
            if path.extension().is_some_and(|s| s == "json") {
                let content = fs::read_to_string(&path).unwrap();
                // Only the explicitly archived original source may retain user-supplied absolute paths.
                if !matches!(
                    path.file_name().unwrap().to_str().unwrap(),
                    "run_config.json" | "strategy_run.json"
                ) {
                    assert!(
                        !content.contains("original\\\\") && !content.contains("/original/"),
                        "host path in {path:?}"
                    );
                }
            }
            checked += 1;
        }
        assert!(checked > 0);
    }
    composition::verify_relocated(&app);
    let package = read_json(&app.join("result_packages/perp-single.json")).unwrap();
    let report=perpetual_reports::run(json!({"app_root":app,"run_id":"perp-single",
        "candidate_id":package["candidates"][0]["candidate_id"],"view":"perpetual-benchmark-report"}),&||false).unwrap();
    assert_eq!(report["available"], true);
    for view in ["perpetual-price-chart", "market-price-reference"] {
        let result = perpetual_reports::run(json!({"app_root":app,"run_id":"perp-single",
            "candidate_id":package["candidates"][0]["candidate_id"],"view":view}), &||false).unwrap();
        if view == "perpetual-price-chart" {
            assert_eq!(result["chart_type"], "perpetual_price");
            assert_eq!(result["price_chart"]["candidate_id"], package["candidates"][0]["candidate_id"]);
            assert!(result["price_chart"]["original_bar_count"].as_u64().unwrap() > 0);
        } else {
            assert_eq!(result["schema_version"], "market_price_reference.v1");
            assert_eq!(result["tradable"], false);
        }
    }
    replay_perp(&app);
    let snapshot = app.join("run_snapshots/cash-single");
    let registry = read_json(&app.join("run_registry/cash-single.json")).unwrap();
    let path = app.join(registry["market_data_bundle_manifest"].as_str().unwrap());
    let mut manifest = read_json(&path).unwrap();
    let request = read_json(&snapshot.join("bound_engine_request.json")).unwrap();
    let bundle = path.parent().unwrap();
    let verify = |manifest: &Value| {
        publication::bind_stock_source(bundle, manifest, &mut [request.clone()], &|| false)
    };
    verify(&manifest).unwrap();
    let receipt = &mut manifest["tables"]["stock_basis_action_evidence"]
        ["stock_price_basis_policy"]["source_cache_units"][0];
    assert_eq!(receipt["path"], "provider_receipts/yahoo_execution_0.json");
    let file = snapshot
        .join("market_data_bundle")
        .join(receipt["path"].as_str().unwrap());
    receipt["path"]=json!(old.join("outputs/app/run_snapshots/cash-single/market_data_bundle/provider_receipts/yahoo_execution_0.json"));
    verify(&manifest).unwrap();
    fs::write(file, b"{}").unwrap();
    assert!(verify(&manifest).is_err());
}
