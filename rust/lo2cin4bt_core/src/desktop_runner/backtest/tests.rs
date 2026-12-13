use super::*;
use approx::assert_abs_diff_eq;

mod weights;

const PERPETUAL: &str =
    include_str!("../../../../../tests/fixtures/perpetual/strategy-run-config-binding.json");
const DROP_HOLD: &str = include_str!("../../../../../backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json");
const SMA_WIDE: &str = include_str!("../../../../../backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json");
const MONTHLY: &str = include_str!("../../../../../backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json");

macro_rules! bundled {
    ($name:literal) => {
        include_str!(concat!(
            "../../../../../backtester/contracts/strategy/examples/strategy-run-",
            $name,
            "-example.json"
        ))
    };
}

fn candidate_ids(content: &str) -> Vec<String> {
    let compiled = admit_strategy(serde_json::from_str(content).unwrap(), None, AdmissionIntent::NewRun).unwrap();
    candidate_parameters(&compiled, content.as_bytes())
        .unwrap()
        .iter()
        .map(|params| {
            let candidate = resolve_candidate(&compiled["engine_request"], params).unwrap();
            let plan = prepared_plan(&candidate, AdmissionIntent::NewRun).unwrap();
            assert!(sidecar_boundary(&plan, &candidate).is_none());
            candidate["request_id"].as_str().unwrap().to_owned()
        })
        .collect()
}

#[test]
fn all_bundled_strategies_admit_unique_native_candidates() {
    let examples = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../backtester/contracts/strategy/examples");
    let mut ids = std::collections::BTreeSet::new();
    let mut count = 0;
    for entry in std::fs::read_dir(examples).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if !name.starts_with("strategy-run-") || !name.ends_with(".json") {
            continue;
        }
        let candidates = candidate_ids(&std::fs::read_to_string(&path).unwrap());
        assert!(!candidates.is_empty(), "{name}");
        for id in candidates {
            assert!(ids.insert(id.clone()), "{name}: duplicate {id}");
        }
        count += 1;
    }
    assert_eq!(count, 11);
}

#[test]
fn bundled_configs_keep_their_declared_accounts_and_candidate_order() {
    assert_eq!(
        candidate_ids(DROP_HOLD),
        [
            "btcusdt_binance_1m_drop_hold:parameter_matrix:entry_drop_pct_1p0_hold_bars_1",
            "btcusdt_binance_1m_drop_hold:parameter_matrix:entry_drop_pct_1p0_hold_bars_20",
        ]
    );
    let prefix = "btcusdt_binance_1m_sma_wide_matrix_example:parameter_matrix:";
    assert_eq!(
        candidate_ids(SMA_WIDE),
        [format!("{prefix}long_ma_200_short_ma_10")]
    );
    let edited = SMA_WIDE.replace("\r\n", "\n").replace(",\n    \"execution_selection\": [\n      {\n        \"short_ma\": 10,\n        \"long_ma\": 200\n      }\n    ]", "");
    let expected: Vec<_> = (10..=100)
        .step_by(10)
        .flat_map(|short| {
            (200..=300)
                .step_by(10)
                .map(move |long| format!("{prefix}long_ma_{long}_short_ma_{short}"))
        })
        .collect();
    assert_eq!(candidate_ids(&edited), expected);
    let monthly: Value = serde_json::from_str(MONTHLY).unwrap();
    assert_eq!(monthly["data"]["provider"], "coinbase");
    assert_eq!(monthly["simulation"]["account"]["account_type"], "cash");
    assert_eq!(candidate_ids(MONTHLY), ["btcusd_monthly_nth_weekday_same_session_coinbase_example:parameter_matrix:month_week_1_weekday_monday"]);
    let qqq = bundled!("qqq-yfinance-daily-sma-cross-matrix");
    let expected: Vec<_> = (20..=50).step_by(10).flat_map(|short|
        (120..=240).step_by(30).map(move |long|
            format!("qqq_daily_sma_cross_yfinance_example:parameter_matrix:long_ma_{long}_short_ma_{short}"))
    ).collect();
    assert_eq!(candidate_ids(qqq), expected);
    for (content, base) in [
        (
            bundled!("kospi-sndk-yfinance-daily-same-session"),
            "kospi_sndk_yfinance_daily_same_session_example",
        ),
        (
            bundled!("qqq-tlt-gld-yfinance-monthly-hedge-overlay"),
            "qqq_tlt_gld_monthly_hedge_overlay_yfinance_example",
        ),
        (
            bundled!("spy-qqq-yfinance-monthly-pair-spread"),
            "spy_qqq_monthly_pair_spread_yfinance_example",
        ),
        (
            bundled!("us-etf-yfinance-daily-selection-timing-momentum-sma"),
            "us_etf_selection_timing_momentum_sma_yfinance_example",
        ),
        (
            bundled!("us-sector-etf-yfinance-monthly-12-1-long-short-rotation"),
            "us_sector_etf_monthly_12_1_long_short_rotation_example",
        ),
        (
            bundled!("voo-gld-yfinance-daily-momentum90-sma250-rotation"),
            "voo_gld_momentum90_sma250_rotation_yfinance_example",
        ),
        (
            bundled!("vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance"),
            "vti_avuv_vxus_sgol_dbmf_fixed_weights_yearly_rebalance_yfinance_example",
        ),
    ] {
        assert_eq!(
            candidate_ids(content),
            [format!("{base}:single_backtest:fixed")]
        );
    }
}

#[test]
fn g02_perpetual_single_matrix_replay() {
    let root = tempfile::tempdir().unwrap();
    binance_fixture(root.path());
    replay_perp(&root.path().join("outputs/app"));
}

fn binance_fixture(root: &std::path::Path) {
    use std::io::{BufRead, BufReader, Cursor, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    let start = 1_735_689_600_000i64;
    let minute = 60_000;
    let hour = 60 * minute;
    let kline = |time: i64, step: i64, close: i64| {
        format!(
            "{time},50000,51000,48000,{close},10000,{},0,1,0,0,0\n",
            time + step - 1
        )
    };
    let mut archives = BTreeMap::new();
    let mut archive = |kind: &str, name: &str, csv: String| {
        use sha2::{Digest, Sha256};
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        zip.start_file(
            format!("{name}.csv"),
            zip::write::SimpleFileOptions::default(),
        )
        .unwrap();
        zip.write_all(csv.as_bytes()).unwrap();
        let bytes = zip.finish().unwrap().into_inner();
        let key = format!("/data/futures/um/{kind}/{name}.zip");
        archives.insert(
            format!("{key}.CHECKSUM"),
            format!("{:x}  {name}.zip\n", Sha256::digest(&bytes)).into_bytes(),
        );
        archives.insert(key, bytes);
    };
    archive(
        "daily/klines/BTCUSDT/1m",
        "BTCUSDT-1m-2025-01-01",
        (0..1440)
            .map(|i| {
                kline(
                    start + i * minute,
                    minute,
                    if i == 10 { 49000 } else { 50000 },
                )
            })
            .collect(),
    );
    archive(
        "daily/markPriceKlines/BTCUSDT/1h",
        "BTCUSDT-1h-2024-12-31",
        kline(start - hour, hour, 50000),
    );
    archive(
        "daily/markPriceKlines/BTCUSDT/1h",
        "BTCUSDT-1h-2025-01-01",
        (0..24)
            .map(|i| kline(start + i * hour, hour, 50000))
            .collect(),
    );
    archive(
        "monthly/fundingRate/BTCUSDT",
        "BTCUSDT-fundingRate-2025-01",
        format!("{},8,0.0001\n", start + hour),
    );
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    assert!(![2424, 2425].contains(&address.port()));
    listener.set_nonblocking(true).unwrap();
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                let Ok((mut stream, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let mut reader = BufReader::new(&stream);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let key = line.split_whitespace().nth(1).unwrap().to_owned();
                loop {
                    line.clear();
                    if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                }
                let (status, body) = archives
                    .get(&key)
                    .map_or(("404 Not Found", &[][..]), |body| {
                        ("200 OK", body.as_slice())
                    });
                write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .unwrap();
                stream.write_all(body).unwrap();
            }
        });
        let outcome = std::panic::catch_unwind(|| {
            crate::binance_market_data_ingress::BINANCE_TEST_ORIGIN
                .with(|origin| *origin.borrow_mut() = Some(format!("http://{address}")));
            let path = root.join("test.json");
            let app = root.join("outputs/app");
            for (run_id, single, cancel) in [
                ("perp-single", true, false),
                ("perp-matrix", false, false),
                ("perp-summary", false, false),
                ("perp-cancel", false, true),
            ] {
                let mut config: Value = serde_json::from_str(DROP_HOLD).unwrap();
                let summary_only = run_id == "perp-summary";
                if summary_only {
                    let mut signed: Value = serde_json::from_str(PERPETUAL).unwrap();
                    signed["data"] = config["data"].clone();
                    signed["data"]
                        .as_object_mut()
                        .unwrap()
                        .remove("tradable_benchmark");
                    signed["platform"]["workflow_id"] = json!("parameter_matrix");
                    signed["computed_fields"][0]["period"] = json!({"param_ref":"period"});
                    signed["parameter_domains"] = json!({"period":[5,50]});
                    signed["fill_model"]["adjacent_bar_boundary"] =
                        json!("close_to_next_open_proxy");
                    signed["simulation"]["perpetual_execution_config"]["open_eligibility"] = config
                        ["simulation"]["perpetual_execution_config"]["open_eligibility"]
                        .clone();
                    config = signed;
                }
                config["data"]["start_date"] = json!("2025-01-01T00:00:00Z");
                config["data"]["end_date"] = json!("2025-01-02T00:00:00Z");
                config["data"].as_object_mut().unwrap().remove("benchmark");
                if single {
                    config["platform"]["workflow_id"] = json!("single_backtest");
                    config["parameter_domains"] = json!({});
                    fn replace_refs(value: &mut Value) {
                        if let Some(name) = value["param_ref"].as_str() {
                            *value = if name == "hold_bars" {
                                json!(1)
                            } else {
                                json!(1.0)
                            };
                        } else if let Some(fields) = value.as_object_mut() {
                            fields.values_mut().for_each(replace_refs);
                        } else if let Some(items) = value.as_array_mut() {
                            items.iter_mut().for_each(replace_refs);
                        }
                    }
                    replace_refs(&mut config);
                }
                std::fs::write(&path, config.to_string()).unwrap();
                let canceled = AtomicBool::new(false);
                let outcome = run(
                    json!({"content":config.to_string(),"repo_root":root,"run_id":run_id,
                    "admission":crate::desktop_runner::test_admission(root,&config,None),
                    "config_path":path,"config_filename":"test.json","server_session_id":"test","owner_pid":std::process::id(),"owner_process_started_at":null}),
                    &|| canceled.load(Ordering::Relaxed),
                    &|event| {
                        if cancel
                            && event["rows_processed"].is_number()
                            && event["stage"] == "backtester"
                        {
                            canceled.store(true, Ordering::Relaxed);
                        }
                    },
                );
                if cancel {
                    assert!(canceled.load(Ordering::Relaxed), "{outcome:?}");
                    assert!(outcome.is_err(), "{outcome:?}");
                    for dir in [
                        "run_snapshots",
                        "chart_payloads",
                        "run_registry",
                        "result_packages",
                        "ai_review",
                    ] {
                        assert!(!app.join(dir).join(run_id).exists());
                        assert!(!app.join(dir).join(format!("{run_id}.json")).exists());
                    }
                    continue;
                }
                assert_eq!(
                    outcome.as_ref().unwrap()["status"],
                    "completed",
                    "{outcome:?}"
                );
                let read = super::super::selected_replay::read_json;
                let registry = read(&app.join(format!("run_registry/{run_id}.json"))).unwrap();
                let package = read(&app.join(format!("result_packages/{run_id}.json"))).unwrap();
                let locator = registry["market_data_bundle_manifest"].as_str().unwrap();
                assert!(crate::saved_result_path::relative_path(locator));
                let manifest = read(&app.join(locator)).unwrap();
                assert_eq!(
                    manifest["execution_stream"]["account_inputs"]["mark_interval"],
                    "1h"
                );
                assert_eq!(manifest["tables"]["execution_rows"]["row_count"], 1440);
                assert_eq!(package["status"], "committed");
                // Both holding periods round-trip at the same price. After fees
                // and slippage the single and matrix routes must agree.
                let summary = read(&app.join(format!(
                    "run_snapshots/{run_id}/portfolio_matrix_summary.json"
                )))
                .unwrap();
                let rows = summary["rows"].as_array().unwrap();
                assert_eq!(rows.len(), if single { 1 } else { 2 });
                if summary_only {
                    for row in rows {
                        assert_eq!(row["result_materialization"], "summary_only");
                        if row["semantic_combo"]["period"] == 5 {
                            // Bar 10 breaks down, bar 11 reverses. Sell .020 at
                            // 49,975 then buy .039 at 50,025. Fees are 2.950475,
                            // realized P&L -1, funding -.095 and final mark -.475.
                            assert_eq!(row["fill_count"], 2);
                            assert_abs_diff_eq!(row["final_equity"].as_f64().unwrap(), 995.479525, epsilon=1e-9);
                        } else {
                            // The wide SMA is still warming up during the dip.
                            assert_eq!(row["semantic_combo"]["period"],50);
                            assert_eq!(row["fill_count"], 0);
                            assert_eq!(row["final_equity"].as_f64(), Some(1000.0));
                        }
                    }
                    continue;
                }
                for row in rows {
                    assert_eq!(row["execution_backend"], "rust_perpetual_account");
                    assert_eq!(row["fill_count"], 2);
                    assert_abs_diff_eq!(
                        row["final_equity"].as_f64().unwrap(),
                        996_938.8,
                        epsilon = 1e-8
                    );
                    for metric in ["total_return", "max_drawdown"] {
                        assert_abs_diff_eq!(
                            row[metric].as_f64().unwrap(),
                            -0.0030612,
                            epsilon = 1e-12
                        );
                    }
                }
                for kind in [
                    "perpetual_account_journal.v1",
                    "perpetual_fills.v1",
                    "metricstracker_parquet",
                    "canonical_result_bundle_json",
                    "candidate_detail_index_parquet",
                    "dataloader_health_json",
                    "data_lineage_manifest_json",
                ] {
                    assert!(
                        package["artifacts"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|record| record["artifact_type"] == kind),
                        "{kind}"
                    );
                }
                for owner in package["candidates"].as_array().unwrap() {
                    let report = super::super::perpetual_reports::run(
                        json!({"app_root":app,"run_id":run_id,"candidate_id":owner["candidate_id"],
                            "view":"perpetual-benchmark-report"}),
                        &|| false,
                    )
                    .unwrap();
                    assert_eq!(report["available"], true);
                    assert_eq!(
                        report["pair_contract"]["execution_policy"],
                        "first_eligible_open.v1"
                    );
                }
            }
        });
        crate::binance_market_data_ingress::BINANCE_TEST_ORIGIN
            .with(|origin| *origin.borrow_mut() = None);
        stop.store(true, Ordering::Relaxed);
        if let Err(error) = outcome {
            std::panic::resume_unwind(error);
        }
    });
}

fn replay_perp(app: &std::path::Path) {
    use crate::desktop_runner::selected_replay::{read_json, run};
    use sha2::{Digest, Sha256};
    use std::fs;
    let run_id = "perp-summary";
    let id = "0123456789abcdef0123456789abcdef";
    let candidate = "generic_perpetual_config:parameter_matrix:period_5";
    let stable = format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&json!({"source_candidate_id":candidate,"source_run_id":run_id}))
                .unwrap()
        )
    );
    let package_path = app.join(format!("result_packages/{run_id}.json"));
    let package = read_json(&package_path).unwrap();
    let entry = read_json(&app.join(format!("run_registry/{run_id}.json"))).unwrap();
    let artifact = |pkg: &Value| {
        pkg["artifacts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| {
                a["candidate_id"] == candidate
                    && a["artifact_type"] == "perpetual_backtest_result.v1"
            })
            .unwrap()
            .clone()
    };
    let source = artifact(&package);
    let original = read_json(&app.join(source["relative_path"].as_str().unwrap())).unwrap();
    assert_eq!(original["result_materialization"], "summary_only");
    let attempt = json!({"status":"active","batch_id":"golden","stable_key":stable,
        "attempt_id":id,"source_run_id":run_id,"source_candidate_id":candidate,
        "source_artifact_relative":source["relative_path"],"source_artifact_hash":source["content_hash"],
        "immutable_provenance":entry["immutable_provenance"],"immutable_inputs":entry["immutable_inputs"]});
    let stage = format!("selected_replay_stages/{}/{id}", &stable[..16]);
    for path in [
        app.join(&stage).join("request.json"),
        app.join(format!("selected_replay_attempts/{stable}.json")),
    ] {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, attempt.to_string()).unwrap();
    }
    let replay = run(
        json!({"app_root":app,"stage_relative":stage,"batch_id":"golden"}),
        &|| false,
        &|_| {},
    )
    .unwrap();
    assert_eq!(replay["status"], "completed");
    let file = artifact(&read_json(&package_path).unwrap());
    let full = read_json(&app.join(file["relative_path"].as_str().unwrap())).unwrap();
    assert_eq!(full["summary"], original["summary"]);
    assert_eq!(full["receipt"], original["receipt"]);
    assert!(full["artifacts"]["execution_equity_curve"].is_object());
    assert_eq!(full["summary"]["actual_fills"], 2);
    let terminal = &full["summary"]["terminal"];
    for (name, expected) in [
        ("quantity", "19"), ("realized_pnl","-100000000"),
        ("fees","295047500"), ("funding_net","-9500000"),
        ("unrealized_pnl","-47500000"), ("equity","99547952500"),
    ] {
        assert_eq!(terminal[name], expected, "{name}");
    }
}

#[test]
fn broker_admission_preserves_workflow_and_account_checks() {
    let mut config: Value = serde_json::from_str(PERPETUAL).unwrap();
    for provider in ["futu", "ibkr"] {
        config["data"]["provider"] = json!(provider);
        assert!(run(json!({"content":config.to_string()}), &|| false, &|_| {}).is_err());
    }
    config["data"]["provider"] = json!("csv");
    config["platform"]["workflow_id"] = json!("rolling_validation");
    let outcome = run(json!({"content":config.to_string()}), &|| false, &|_| {});
    assert!(outcome.unwrap_err().starts_with("workflow_contract:"));
    let legacy = run(json!({"content":"{}"}), &|| false, &|_| {}).unwrap_err();
    assert!(legacy.starts_with("legacy_config:"));
    for flag in ["enabled", "enable_statistics_analysis"] {
        let config = json!({"schema_version":"strategy_run","statanalyser":{flag:true}});
        assert!(matches!(
            strategy_compiler::compile(config.to_string().as_bytes(), crate::strategy_compiler::AdmissionIntent::NewRun),
            Err(CompileError::UnsupportedWorkflow)
        ));
    }
}

#[test]
fn sidecar_admission_checks_compiler_evidence_roles() {
    let plan = |role| json!({"required_evidence":["execution_rows","session_windows",role]});
    for role in [
        "reference_rows.rate",
        "stock_basis_action_evidence",
        "cash_execution_evidence",
        "execution_stream.account_inputs",
    ] {
        assert_eq!(
            sidecar_boundary(&plan(role), &Value::Null).unwrap()["code"],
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
    let compiled = strategy_compiler::compile(PERPETUAL.as_bytes(), crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
    let request = &compiled["engine_request"];
    assert_eq!(
        resolve_candidate(request, &BTreeMap::new()).unwrap(),
        *request
    );

    let mut config: Value = serde_json::from_str(PERPETUAL).unwrap();
    config["platform"]["workflow_id"] = json!("parameter_matrix");
    config["computed_fields"][0]["period"] = json!({"param_ref":"period"});
    config["parameter_domains"] = json!({"period":{"type":"range","start":20,"end":50,"step":30}});
    let compiled = strategy_compiler::compile(config.to_string().as_bytes(), crate::strategy_compiler::AdmissionIntent::NewRun).unwrap();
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
        prepared_plan(&result, AdmissionIntent::NewRun).unwrap();
    }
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
    fs::copy(&calendar_table,root.path().join("sessions.parquet")).unwrap();
    config["data"]["session_window_authority"] = json!({
        "calendar_id":"XNYS","rules_version":"fixture-2024-v1",
        "logical_rows_hash":"5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4",
        "table_path":"sessions.parquet"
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
    let outcome = run_with_ingress(
        AdmissionIntent::CompatibilityVerification,
        json!({"content":config.to_string(),"repo_root":root.path(),"run_id":"native-cancel","admission":crate::desktop_runner::test_admission(root.path(),&config,None),
        "config_path":config_path,"config_filename":"single.json","server_session_id":"test",
        "owner_pid":std::process::id(),"owner_process_started_at":null}),
        &|| canceled.get(),
        &|event| {
            if event["step"] == "market_data_ingress" {
                canceled.set(true);
            }
        },
        &super::super::market_data_ingress::run,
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

#[test]
fn yahoo_http_backtest_publishes_a_verified_run_without_python() {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    let root = tempfile::tempdir().unwrap();
    let config_path = root.path().join("yahoo.json");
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
    config["computed_fields"][1]["period"] = json!(3);
    config["data"].as_object_mut().unwrap().remove("benchmark");
    config["data"]["start_date"] = json!("2024-03-08");
    config["data"]["end_date"] = json!("2024-03-14");
    std::fs::write(&config_path, config.to_string()).unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    assert!(![2424, 2425].contains(&listener.local_addr().unwrap().port()));
    let url = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let server = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut connection = loop {
            match listener.accept() {
                Ok((connection, _)) => break connection,
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("Yahoo mock was not contacted: {error}"),
            }
        };
        connection.set_nonblocking(false).unwrap();
        connection
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut reader = BufReader::new(&connection);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(
            line.starts_with("GET /AAA?") && line.contains("interval=1d"),
            "{line}"
        );
        loop {
            line.clear();
            if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                break;
            }
        }
        let timestamps = [
            "2024-03-08T14:30:00Z",
            "2024-03-11T13:30:00Z",
            "2024-03-12T13:30:00Z",
            "2024-03-13T13:30:00Z",
        ]
        .map(|time| {
            chrono::DateTime::parse_from_rfc3339(time)
                .unwrap()
                .timestamp()
        });
        let body = json!({"chart":{"error":null,"result":[{
            "meta":{"symbol":"AAA","currency":"USD","exchangeTimezoneName":"America/New_York"},
            "timestamp":timestamps,
            "indicators":{"quote":[{"open":[100,101,99,105],"high":[110,110,110,110],
                "low":[90,90,90,90],"close":[101,99,105,108],"volume":[1000,1000,1000,1000]}],
                "adjclose":[{"adjclose":[101,99,105,108]}]}
        }]}})
        .to_string();
        write!(connection, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    });
    let result = run_with_ingress(
        AdmissionIntent::CompatibilityVerification,
        json!({"content":config.to_string(),"repo_root":root.path(),"run_id":"native-yahoo","admission":crate::desktop_runner::test_admission(root.path(),&config,None),
            "config_path":config_path,"config_filename":"yahoo.json","server_session_id":"test",
            "owner_pid":std::process::id(),"owner_process_started_at":null}),
        &|| false,
        &|_| {},
        &|plan, canceled, progress| {
            let mut transport =
                crate::yahoo_market_data_ingress::YahooReqwestTransport::with_base_url(&url)
                    .map_err(publication::error)?;
            super::super::market_data_ingress::run_with_yahoo_transport(
                plan,
                canceled,
                progress,
                &mut transport,
            )
        },
    );
    assert_eq!(
        result.as_ref().unwrap()["status"],
        "completed",
        "{result:?}"
    );
    server.join().unwrap();
    let app = root.path().join("outputs/app");
    let registry =
        super::super::selected_replay::read_json(&app.join("run_registry/native-yahoo.json"))
            .unwrap();
    let package =
        super::super::selected_replay::read_json(&app.join("result_packages/native-yahoo.json"))
            .unwrap();
    assert_eq!(registry["status"], "completed");
    assert_eq!(package["status"], "committed");
    assert_eq!(package["candidates"].as_array().unwrap().len(), 1);
    let locator = registry["market_data_bundle_manifest"].as_str().unwrap();
    assert!(crate::saved_result_path::relative_path(locator));
    let manifest = super::super::selected_replay::read_json(&app.join(locator)).unwrap();
    assert_eq!(manifest["execution_stream"]["provider_id"], "yfinance");
    assert_eq!(manifest["tables"]["execution_rows"]["row_count"], 4);
}

mod portability;

#[test]
fn historical_accounts_cannot_authorize_new_desktop_runs() {
    let mut config: Value = serde_json::from_str(bundled!("qqq-yfinance-daily-sma-cross-matrix")).unwrap();
    config["data"].as_object_mut().unwrap().remove("benchmark");
    config["data"].as_object_mut().unwrap().remove("tradable_benchmark");
    for account in [json!({"starting_balance":10000}), json!({"balance_mode":"normalized_equity"})] {
        config["simulation"] = json!({"account":account});
        let content = config.to_string();
        let rejected = compile_submission(config.clone(), None, AdmissionIntent::NewRun).unwrap_err();
        assert!(rejected.to_string().contains("normalized_equity_new_run_retired"));
        let reason = run(json!({"content":content}), &|| false, &|_| panic!("reached ingress")).unwrap_err();
        assert!(reason.contains("normalized_equity_new_run_retired"));
        assert!(admit_strategy(config.clone(), None, AdmissionIntent::HistoricalRead).is_err());
    }
}
