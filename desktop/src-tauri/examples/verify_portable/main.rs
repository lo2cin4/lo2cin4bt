//! Run via the Windows or macOS portable verification script against a freshly extracted ZIP.
mod fixture;
#[cfg(windows)]
mod process_tree;
mod research;

use std::collections::HashSet;
use std::env;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use reqwest::Client;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::time::sleep;

fn read(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap_or_else(|e| panic!("{path:?}: {e}"))).unwrap()
}

fn verified_output_bytes(dir: &Path) -> u64 {
    let mut bytes = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            bytes += verified_output_bytes(&path);
        } else {
            assert!(
                !entry.file_name().to_string_lossy().ends_with(".in_progress.sqlite3"),
                "Unpublished journal left in {path:?}"
            );
            bytes += entry.metadata().unwrap().len();
        }
    }
    bytes
}

struct Desktop(Child);

impl Drop for Desktop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Api {
    client: Client,
    base: String,
    app: PathBuf,
}

impl Api {
    async fn request(&self, path: &str, body: Option<Value>) -> Value {
        let url = if path.starts_with("factor-research/") {
            format!("{}/api/{path}", self.base)
        } else {
            format!("{}/api/app/{path}", self.base)
        };
        let request = match body {
            None => self.client.get(url),
            Some(value) => self
                .client
                .post(url)
                .header("Idempotency-Key", uuid::Uuid::new_v4().simple().to_string())
                .json(&value),
        };
        let response = request.send().await.unwrap();
        let status = response.status();
        let bytes = response.bytes().await.unwrap();
        assert_eq!(status, 200, "{path}: {}", String::from_utf8_lossy(&bytes));
        serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{path}: {e}"))
    }

    async fn get(&self, path: &str) -> Value {
        self.request(path, None).await
    }

    async fn run(&self, path: &str, payload: Value) -> String {
        let batch = self.request(path, Some(payload)).await;
        let id = batch["batch_id"].as_str().unwrap();
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let batch = self.get(&format!("batches/{id}")).await;
            if !batch["completed_at"].is_null() {
                let job = &batch["jobs"][0];
                assert_eq!(batch["status"], "completed", "{job}");
                assert_eq!(job["status"], "completed", "{job}");
                let run = job["run_id"].as_str().unwrap();
                if path == "factor-research/run" {
                    assert_eq!(batch["module"], "factor_research");
                    assert_eq!(job["result_refs"]["study_id"], run);
                    return run.to_owned();
                }
                let package = read(&self.app.join(format!("result_packages/{run}.json")));
                assert_eq!(package["status"], "committed");
                assert_eq!(package["run_id"], run);
                println!("{} committed {run}", package["workflow"]);
                return run.to_owned();
            }
            assert!(Instant::now() < deadline, "Timeout: {batch}");
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn factor_research(&self, root: &Path) {
        let overview = self.get("factor-research/overview").await;
        assert_eq!(overview["presets"].as_array().unwrap().len(), 2);
        assert_eq!(overview["studies"], json!([]));
        println!("HTTP 200 /api/factor-research/overview with two offline presets");
        for preset in ["btc", "etfs"] {
            let id = self.run("factor-research/run", json!({"preset":preset})).await;
            let path = format!("factor-research/studies/{id}");
            let study = self.get(&path).await;
            let dir = root.join("workspace/outputs/factor-research").join(&id);
            assert_eq!(study, read(&dir.join("study.json")));
            let m = read(&dir.join("signal/signal_manifest.json"));
            assert_eq!(study["manifest"], m);
            assert_eq!(m["schema_version"], "alpha_signal.v1");
            let parquet = fs::read(dir.join("signal").join(m["parquet_relative_path"].as_str().unwrap())).unwrap();
            assert_eq!(m["parquet_sha256"], format!("{:x}", Sha256::digest(parquet)));
            assert_eq!(study["receipt"], read(&dir.join("vault/holdout_receipt.json")));
            assert_eq!(study["factor_eval"].as_array().unwrap().len(), 2);
            assert_eq!(study["importance"]["mdi"].as_array().unwrap().len(), 2);
            assert_eq!(study["backtest"]["result_validation"]["errors"], json!([]));
            assert_eq!(study["backtest"]["daily_events"].as_array().unwrap().len(), 96);
            assert!(study["oos"]["holdout"]["mse"].is_number());
            println!("HTTP 200 {path} verified {preset} study, signal, holdout and equity");
            if preset == "btc" {
                let mut custom = read(&dir.join("research.json"));
                custom["model"] = json!({"kind":"ridge","l2":1.0});
                custom["meta"] = Value::Null;
                custom["bet_steps"] = Value::Null;
                custom["execution"]["allocation"] = json!({"top_positive":1});
                custom["signal_id"] = json!("synthetic-ridge");
                custom["vault_dir"] = json!("workspace/verification/ridge-vault");
                let custom_id = self.run("factor-research/run", custom).await;
                let result = self.get(&format!("factor-research/studies/{custom_id}")).await;
                assert_eq!(result["manifest"]["model_kind"], "ridge");
                assert_eq!(result["importance"]["mdi"], json!([]));
                println!("Custom ResearchRequest verified {custom_id}");
            }
        }
        let inventory = self.get("factor-research/overview").await;
        assert_eq!(inventory["studies"].as_array().unwrap().len(), 3);
        assert_eq!(inventory["signals"].as_array().unwrap().len(), 3);
        assert_eq!(inventory["factors"].as_array().unwrap().len(), 10);
    }

    async fn backtest(&self, config: &str, count: usize) -> Value {
        let run = self
            .run(
                "batches",
                json!({"module":"autorunner","config_paths":[config]}),
            )
            .await;
        let rows = self
            .get(&format!("compositions/sources/{run}/candidates"))
            .await;
        assert_eq!(rows["rows"].as_array().unwrap().len(), count);
        let id = rows["rows"][0]["candidate_id"].as_str().unwrap();
        let metrics = self
            .get(&format!("metrics/{run}/overview?projection=header"))
            .await;
        assert_eq!(metrics["candidates"].as_array().unwrap().len(), count);
        let encoded = id.replace(':', "%3A");
        let detail = self
            .get(&format!("backtests/{run}/{encoded}?projection=summary"))
            .await;
        assert_eq!(detail["backtest_id"], id);
        let matrix = self
            .get(&format!("metrics/{run}/parameter-matrix?include_benchmark=false&projection=full"))
            .await;
        if count == 1 {
            assert_eq!(matrix["availability"], "no_parameter_domain");
        }
        if matches!(config, fixture::CASH | fixture::MARGIN) {
            self.get(&format!("metrics/{run}/overview")).await;
            self.get(&format!("metrics/{run}/series?candidate_ids={encoded}&include_benchmark=true")).await;
            for report in ["cash-analysis?view=summary", "cash-price-chart", "market-price-reference", "account-benchmark-report"] {
                self.get(&format!("backtests/{run}/{encoded}/{report}")).await;
            }
            for section in fixture::SECTIONS {
                let page = if section == "cash_valuation" { "" } else { "page=1&" };
                let path = format!("backtests/{run}/{encoded}/sections/{section}?{page}page_size=50");
                let body = self.get(&path).await;
                fixture::check_section(&body, &run, id, section);
                if let Some(cursor) = body["pagination"]["next_cursor"].as_str() {
                    let next = self.get(&format!("{path}&cursor={cursor}")).await;
                    fixture::check_section(&next, &run, id, section);
                    assert_ne!(next["rows"], body["rows"]);
                }
                println!("HTTP 200 {section} verified for {id}");
            }
            if config == fixture::CASH {
                return detail;
            }
        }
        if config == fixture::MARGIN {
            assert_eq!(detail["cash_performance_link"]["status"], "verified");
            let report = self
                .get(&format!("backtests/{run}/{encoded}/account-benchmark-report"))
                .await;
            assert_eq!(report["available"], true);
            let analysis = self
                .get(&format!("backtests/{run}/{encoded}/cash-analysis"))
                .await;
            assert_eq!(analysis["candidate_id"], id);
            assert_eq!(
                analysis["native_result_hash"],
                detail["cash_performance_link"]["native_result_hash"]
            );
            return self
                .composition_source(&run, id, false, &["SPY", "QQQ"])
                .await;
        }
        let summary = read(
            &self
                .app
                .join(format!("run_snapshots/{run}/portfolio_matrix_summary.json")),
        );
        let trades: Vec<_> = summary["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["trade_count"].as_u64().unwrap())
            .collect();
        assert_eq!(
            trades,
            if config == fixture::SINGLE {
                vec![7]
            } else {
                vec![8, 7]
            }
        );

        self.composition_source(&run, id, config == fixture::MATRIX, &["QQQ"])
            .await
    }

    async fn composition_source(
        &self,
        run: &str,
        id: &str,
        benchmark_first: bool,
        symbols: &[&str],
    ) -> Value {
        // Exercise each picker on a cold cache, then the other on the same candidate.
        let encoded = percent_encoding::utf8_percent_encode(id, percent_encoding::NON_ALPHANUMERIC);
        let source_url = format!("compositions/sources/{run}/selection?candidate_id={encoded}");
        let benchmark_url =
            format!("compositions/benchmarks/sources/{run}/selection?candidate_id={encoded}");
        let key = Sha256::digest(serde_json::to_vec(&[run, id]).unwrap());
        let cache = self
            .app
            .join(format!("read_side/composition_source/{key:x}.json"));
        assert!(!cache.exists());
        let (selection, benchmark) = if benchmark_first {
            let comparator = self.get(&benchmark_url).await;
            assert!(cache.is_file());
            (self.get(&source_url).await, comparator)
        } else {
            let source = self.get(&source_url).await;
            assert!(cache.is_file());
            (source, self.get(&benchmark_url).await)
        };
        assert_eq!(
            selection["schema_version"],
            "strategy_composition_source_selection.v1"
        );
        assert_eq!(selection["valuation_currency"], "USD");
        assert_eq!(selection["calendar_id"], "XNYS");
        assert_eq!(selection["daily"], true);
        assert_eq!(selection["period_seconds"], 86400);
        assert_eq!(selection["symbols"], json!(symbols));
        let start = selection["coverage_start_ms"].as_i64().unwrap();
        let end = selection["coverage_end_ms"].as_i64().unwrap();
        assert!(start < end);
        assert_eq!(
            benchmark["schema_version"],
            "composition_benchmark_selection.v1"
        );
        assert_eq!(
            benchmark["benchmark"],
            json!({"kind":"saved_strategy_nav","identity":selection["identity"]})
        );
        assert_eq!(
            benchmark["valuation_currency"],
            selection["valuation_currency"]
        );
        assert_eq!(benchmark["calendar_id"], selection["calendar_id"]);
        assert_eq!(
            benchmark["availability_policy"],
            "saved_verified_observation_time_and_valid_until"
        );

        // Check the picker against committed evidence, then submit its identity unchanged.
        let registry = self.get(&format!("ai-readable/{run}")).await;
        let bundle = read(
            &self
                .app
                .join(format!("run_snapshots/{run}/canonical_result_bundle.json")),
        );
        let candidate = bundle["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["strategy_id"] == id)
            .unwrap();
        let mut config = candidate["config"].clone();
        config.sort_all_objects();
        let parameter_hash = format!("{:x}", Sha256::digest(serde_json::to_vec(&config).unwrap()));
        let result_hash = candidate["run_validation"]["result_validation"]["result_hash"]
            .as_str()
            .unwrap();
        assert_eq!(
            selection["identity"],
            json!({"run_id":run,"candidate_id":id,"parameter_hash":parameter_hash,
                "data_version":registry["run_registry"]["market_data_bundle_id"],
                "result_hash":result_hash.trim_start_matches("sha256:")})
        );
        println!("Source and saved benchmark selections passed for {id}");
        json!({"identity":selection["identity"],"weight_bps":5000})
    }

    async fn workflows(&self) {
        self.backtest(fixture::CASH, 1).await;
        self.backtest(fixture::MARGIN, 1).await;
        let single = self.backtest(fixture::SINGLE, 1).await;
        let matrix = self.backtest(fixture::MATRIX, 2).await;
        let run = self
            .run(
                "batches",
                json!({"module":"wfa","config_paths":[fixture::WFA]}),
            )
            .await;
        let dashboard = self.get(&format!("wfa/{run}/dashboard")).await;
        assert_eq!(dashboard["rows"].as_array().unwrap().len(), 2);
        let oos = &dashboard["stitched_oos"]["total_return"];
        assert!(
            (oos["metrics"]["total_return"].as_f64().unwrap() - 0.03261238298547342).abs() < 1e-12
        );
        assert_eq!(oos["equity_curve"].as_array().unwrap().len(), 40);
        let run = self
            .run(
                "compositions",
                json!({
                    "schema_version":"strategy_composition_job.v1","name":"Equal weight SMA",
                    "sources":[single,matrix],"config":{"schema_version":"strategy_composition.v1",
                        "mode":"initial_only","rebalance_schedule":null,"rebalance_fee_bps":0,
                        "risk_free_rate_annual":0.04,"rolling_window":5,"rolling_pairs":[[0,1]],
                        "valuation_mode":"unconverted_return_index"}
                }),
            )
            .await;
        let result = self.get(&format!("compositions/{run}")).await;
        for suffix in ["charts", "saved-projection", "ai-readable", "tables/composition_equity?page=1&page_size=10"] {
            self.get(&format!("compositions/{run}/{suffix}")).await;
        }
        assert_eq!(result["weights_bps"], json!([5000, 5000]));
        let diagnostics = &result["correlation_matrix"];
        assert_eq!(diagnostics["schema_version"], "composition_correlation_matrix.v1");
        assert_eq!(diagnostics["effective_strategy_count"], 2.0);
        assert_eq!(diagnostics["valid_pair_count"], 1);
        assert!(diagnostics["overlap_return_count"].as_u64().unwrap() > 1);
        assert!(diagnostics["diversification_ratio"].as_f64().unwrap() > 0.0);
        for metric in ["pearson", "spearman", "drawdown"] {
            let grid = diagnostics[metric].as_array().unwrap();
            assert_eq!(grid.len(), 2);
            for (i, row) in grid.iter().enumerate() {
                assert_eq!(row.as_array().unwrap().len(), 2);
                assert_eq!(row[i], 1.0);
                assert!((-1.0..=1.0).contains(&row[1-i].as_f64().unwrap()));
            }
            assert_eq!(grid[0][1], grid[1][0]);
        }
        assert_eq!(diagnostics["average_pairwise_correlation"], diagnostics["pearson"][0][1]);
        let export = self.get(&format!("compositions/{run}/export")).await;
        assert_eq!(export["surface"], "export");
        assert_eq!(export["run_id"], run);
        assert_eq!(export["metric_values"]["metrics.total_return"], result["metrics"]["total_return"]);
        assert!(export.get("correlation_matrix").is_none());
        println!("Backtest, matrix, WFA, composition and 2x2 Pearson, Spearman and drawdown matrices passed ({} daily returns)", diagnostics["overlap_return_count"]);
        let identity = &single["identity"];
        let capture = self
            .request(
                "screenshots",
                Some(json!({
                    "run_id":identity["run_id"], "backtest_id":identity["candidate_id"]
                })),
            )
            .await;
        let files = capture["files"].as_array().unwrap();
        let mut names = HashSet::new();
        let mut size = 0;
        let dir = self
            .app
            .join("screenshots")
            .join(identity["run_id"].as_str().unwrap());
        for file in files {
            let path = Path::new(file.as_str().unwrap());
            assert!(path
                .canonicalize()
                .unwrap()
                .starts_with(dir.canonicalize().unwrap()));
            assert!(names.insert(path.file_name().unwrap()));
            let bytes = fs::read(path).unwrap();
            assert!(
                bytes.starts_with(b"\x89PNG\r\n\x1a\n")
                    && bytes.len() > 1024
                    && bytes.ends_with(b"IEND\xae\x42\x60\x82")
            );
            size += bytes.len();
        }
        assert_eq!(files.len(), 10);
        println!(
            "Browser CDP: {} PNGs, {size} bytes in {}",
            files.len(),
            capture["output_dir"]
        );
    }
}

fn executable(root: &Path, name: &str) -> PathBuf {
    root.join(format!("{name}{}", env::consts::EXE_SUFFIX))
}

fn system_path() -> PathBuf {
    #[cfg(windows)]
    return Path::new(&env::var_os("SystemRoot").unwrap()).join("System32");
    #[cfg(unix)]
    PathBuf::from("/usr/bin:/bin")
}

async fn verify(root: &Path, browser: Option<&Path>, cwd: &Path, origin: &str, end: Value) {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let inputs = fixture::configs(root, end);
    let mut desktop = Command::new(executable(root, "lo2cin4bt"));
    desktop.current_dir(cwd).arg("--headless");
    for (name, _) in env::vars_os() {
        if name.to_string_lossy().starts_with("LO2CIN4BT_") {
            desktop.env_remove(name);
        }
    }
    desktop
        .env_remove("CARGO_TARGET_DIR")
        .env("PATH", system_path())
        .env("LO2CIN4BT_COPILOT_CONFIG_DIR", cwd.join("copilot"))
        .env("LO2CIN4BT_PORT", port.to_string())
        .env("LO2CIN4BT_VERIFICATION_INPUTS", verification_inputs(root, &inputs))
        .env("LO2CIN4BT_YAHOO_BASE_URL", origin);
    if let Some(path) = browser {
        desktop.env("LO2CIN4BT_BROWSER_EXE", path);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        desktop.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
    }
    let mut desktop = Desktop(desktop.spawn().unwrap());
    let api = Api {
        client: Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(180))
            .build()
            .unwrap(),
        base: format!("http://127.0.0.1:{port}"),
        app: root.join("outputs/app"),
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .is_err()
    {
        assert!(
            desktop.0.try_wait().unwrap().is_none() && Instant::now() < deadline,
            "Desktop failed to start"
        );
        sleep(Duration::from_millis(50)).await;
    }
    let health = api.get("health").await;
    assert_eq!(health["status"], "ok");
    assert_eq!(health["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(health["runtime"], "rust");
    api.factor_research(root).await;
    let html = api.client.get(&api.base).send().await.unwrap();
    assert_eq!(html.status(), 200);
    assert!(html.headers()["content-type"]
        .to_str()
        .unwrap()
        .starts_with("text/html"));
    assert_eq!(
        html.bytes().await.unwrap(),
        fs::read(root.join("plotter/web/dist/index.html")).unwrap()
    );
    let capabilities = api.get("run-center/strategy-capabilities").await;
    assert_eq!(capabilities["version"], health["version"]);
    assert_eq!(capabilities["requires_preflight"], true);
    let blocks = capabilities["building_blocks"].as_array().unwrap();
    let registry = read(&root.join("app/contracts/generated/op-registry-v1.json"));
    let ops = registry["ops"].as_array().unwrap();
    assert!(ops.len() >= 81);
    assert_eq!(capabilities["registered_operation_count"], ops.len());
    let ids: HashSet<_> = blocks.iter().map(|b| b["id"].as_str().unwrap()).collect();
    assert_eq!(ids.len(), blocks.len());
    for op in ops {
        assert!(ids.contains(op["canonical_id"].as_str().unwrap()));
    }
    for id in ["cross_asset.ratio", "cross_asset.spread", "FirstBreakout", "FixedExpiry", "ACT/360", "portfolio_weights_v1", "XBSP",
        "stateful", "weekly_to_daily", "two_sided_percentage", "composition_correlation_matrix.v1"] {
        assert!(ids.contains(id), "Missing {id}");
    }
    println!("Catalog passed with {} registered operations and {} entries", ops.len(), blocks.len());
    let catalogue = api.get("run-center/configs").await;
    let mut paths = HashSet::new();
    let examples = root
        .join("backtester/contracts/strategy/examples")
        .canonicalize()
        .unwrap();
    for (module, schema) in [("autorunner", "strategy_run"), ("wfa", "wfa_run")] {
        let rows = catalogue[module].as_array().unwrap();
        assert_eq!(rows.len(), 11);
        for row in rows {
            assert_eq!(row["catalog_kind"], "builtin");
            assert_eq!(row["raw_config"]["schema_version"], schema);
            let file = Path::new(row["value"].as_str().unwrap())
                .canonicalize()
                .unwrap();
            assert_eq!(file.parent(), Some(examples.as_path()));
            assert_eq!(read(&file), row["raw_config"]);
            assert!(paths.insert(file));
        }
    }
    println!(
        "Health {} ok rust, frontend HTML, 11 strategies and 11 WFA wrappers",
        health["version"]
    );
    let settings = api.get("copilot/config").await;
    assert_eq!(settings["has_api_key"], false);
    assert!(!settings["presets"].as_array().unwrap().is_empty());
    let models = api
        .request(
            "copilot/models",
            Some(json!({"provider_id":"ollama","base_url":format!("{origin}/v1")})),
        )
        .await;
    assert_eq!(models["ok"], true, "{models}");
    assert_eq!(models["models"][0]["id"], "fixture-chat:latest");
    let settings = api.client.put(format!("{}/api/app/copilot/config", api.base))
        .json(&json!({"provider_id":"ollama","base_url":format!("{origin}/v1"),"model":"fixture-chat:latest"}))
        .send().await.unwrap();
    assert!(settings.status().is_success(), "{settings:?}");
    let chat = api.request("copilot/chat", Some(json!({
        "messages":[{"role":"user","content":"Inspect the strategy catalog and FirstBreakout."}],
        "active_route":"/run-center","language":"en"
    }))).await;
    assert_eq!(chat["reply"], "Catalog verified");
    let events = chat["tool_events"].as_array().unwrap();
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| event["ok"] == true));
    println!("Copilot clean settings, loopback model discovery, catalog index and detail passed");
    for (name, content) in inputs {
        fs::write(root.join(name), content).unwrap();
    }
    api.workflows().await;
    assert_eq!(api.get("health").await, health);
}

fn verification_inputs(root: &Path, inputs: &[(&str, String)]) -> String {
    let pins: Vec<_> = inputs.iter()
        .filter(|(name, _)| matches!(*name, fixture::SINGLE | fixture::MATRIX))
        .map(|(_, content)| format!("{:x}", Sha256::digest(content.as_bytes()))).collect();
    json!([root, pins]).to_string()
}

fn main() {
    let root = PathBuf::from(env::args_os().nth(1).expect("extracted product path"));
    assert!(root.is_absolute() && !root.join("outputs").exists());
    let cwd = root.parent().unwrap().join("launch");
    fs::create_dir(&cwd).unwrap();
    #[cfg(windows)]
    let edge = ["ProgramFiles(x86)", "ProgramFiles", "LOCALAPPDATA"]
        .into_iter()
        .filter_map(env::var_os)
        .map(|dir| PathBuf::from(dir).join("Microsoft/Edge/Application/msedge.exe"))
        .find(|path| path.is_file())
        .expect("Microsoft Edge required");
    #[cfg(windows)]
    let browser = Some(edge.as_path());
    #[cfg(unix)]
    let override_path = env::var_os("LO2CIN4BT_BROWSER_EXE").map(PathBuf::from);
    #[cfg(unix)]
    let browser = override_path.as_deref();
    rustls::crypto::ring::default_provider()
        .install_default()
        .unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let run = || {
        let (origin, end) = fixture::providers(&executable(&root, "engine_service_cli"), &cwd);
        runtime.block_on(verify(&root, browser, &cwd, &origin, end));
        research::verify(&root, &cwd, &origin);
        let bytes = verified_output_bytes(&root.join("outputs"));
        println!("Verified outputs: {bytes} bytes, zero .in_progress.sqlite3 files");
    };
    #[cfg(windows)]
    process_tree::audit(&root, &edge, run);
    #[cfg(not(windows))]
    run();
}
