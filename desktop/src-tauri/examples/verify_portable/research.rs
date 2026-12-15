//! Exercise the installed CLI, including reuse across independent processes.
use std::env;
use std::fs;
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{fixture, read, verification_inputs};

fn reuse_source(app: &Path, report: &Value) -> Value {
    let id = report["run_id"].as_str().unwrap();
    let reference = read(&app.join(format!("run_snapshots/{id}/market_data_bundle_ref.json")));
    json!({"source_run_id":id, "bundle_id":reference["bundle_id"], "content_hash":reference["content_hash"]})
}

fn check_reuse(app: &Path, source: &Value, report: &Value) {
    let run = report["run_id"].as_str().unwrap();
    let original = source["source_run_id"].as_str().unwrap();
    assert_ne!(run, original);
    let snapshot = app.join("run_snapshots").join(run).canonicalize().unwrap();
    let lineage = read(&snapshot.join("data_lineage_manifest.json"));
    assert_eq!(
        &lineage["transformations"][0]["details"]["sealed_bundle_reuse"],
        source
    );
    let reference = read(&snapshot.join("market_data_bundle_ref.json"));
    let bundle_id = source["bundle_id"].as_str().unwrap();
    let bundle = format!("market_data_bundle/{bundle_id}");
    assert_eq!(reference["bundle_id"], bundle_id);
    assert_eq!(reference["content_hash"], source["content_hash"]);
    assert_eq!(
        reference["manifest_path"],
        format!("run_snapshots/{run}/{bundle}/manifest.json")
    );
    let package = read(&app.join(format!("result_packages/{run}.json")));
    let mut result_parquet = 0;
    let mut sealed_parquet = 0;
    let mut manifest_verified = false;
    let prefix = format!("run_snapshots/{run}/");
    let bundle_prefix = format!("{bundle}/");
    for record in package["artifacts"].as_array().unwrap() {
        let path = record["relative_path"].as_str().unwrap();
        let Some(local) = path.strip_prefix(&prefix) else {
            continue;
        };
        let sealed =
            local.starts_with(&bundle_prefix) || record["artifact_type"] == "stock_source_receipt";
        let result = local.starts_with("managed_artifacts/") && local.ends_with(".parquet");
        if !sealed && !result {
            continue;
        }
        let file = snapshot.join(local).canonicalize().unwrap();
        assert!(file.starts_with(&snapshot));
        let bytes = fs::read(file).unwrap();
        let hash = Sha256::digest(&bytes);
        assert_eq!(record["content_hash"], format!("sha256:{hash:x}"));
        if sealed {
            let original_file = app.join("run_snapshots").join(original).join(local);
            assert_eq!(hash, Sha256::digest(fs::read(original_file).unwrap()));
            manifest_verified |= reference["manifest_path"] == path;
        }
        if local.ends_with(".parquet") {
            assert!(bytes.starts_with(b"PAR1") && bytes.ends_with(b"PAR1"));
            if sealed {
                sealed_parquet += 1;
            } else {
                result_parquet += 1;
            }
        }
    }
    assert!(manifest_verified && sealed_parquet > 0 && result_parquet > 0);
    if let Some(rows) = report["rows"].as_array() {
        let validation = read(&snapshot.join("result_validation_report.json"));
        assert_eq!(validation["status"], "valid");
        assert_eq!(validation["validated_results"], rows.len());
    }
    println!("Offline {} committed {run} from {original}, {sealed_parquet} sealed and {result_parquet} result Parquet files verified", report["workflow"]);
}

pub(super) fn verify(root: &Path, cwd: &Path, origin: &str) {
    let matrix = fs::read_to_string(root.join(fixture::MATRIX)).unwrap();
    let verification = verification_inputs(root, &[(fixture::MATRIX, matrix)]);
    let invoke = |base: &str, pins: &str, args: &[&str]| {
        let mut cmd = Command::new(root.join("lo2cin4bt.exe"));
        for (key, _) in env::vars_os() {
            if key.to_string_lossy().starts_with("LO2CIN4BT_") {
                cmd.env_remove(key);
            }
        }
        cmd.current_dir(cwd)
            .env_remove("CARGO_TARGET_DIR")
            .env(
                "PATH",
                Path::new(&env::var_os("SystemRoot").unwrap()).join("System32"),
            )
            .env("LO2CIN4BT_YAHOO_BASE_URL", base)
            .env("LO2CIN4BT_VERIFICATION_INPUTS", pins)
            .env("LO2CIN4BT_COPILOT_CONFIG_DIR", cwd.join("copilot"))
            .args(args)
            .output()
            .unwrap()
    };
    let help = invoke(origin, &verification, &["--help"]);
    assert!(help.status.success() && String::from_utf8_lossy(&help.stdout).contains("--research"));
    let wrong = invoke(
        origin,
        &verification,
        &["--research", fixture::MATRIX, "--through", "2025-01-02"],
    );
    assert!(
        !wrong.status.success() && String::from_utf8_lossy(&wrong.stderr).contains("2025-01-03")
    );
    let end = read(&root.join(fixture::MATRIX))["data"]["end_date"]
        .as_str()
        .unwrap()
        .parse::<chrono::NaiveDate>()
        .unwrap()
        .pred_opt()
        .unwrap()
        .to_string();
    let run = |base: &str, pins: &str, path: &str, through: bool| {
        let mut args = vec!["--research", path];
        if through {
            args.extend(["--through", &end]);
        }
        let result = invoke(base, pins, &args);
        assert!(
            result.status.success(),
            "{path}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        let report: Value = serde_json::from_slice(&result.stdout).unwrap();
        let package = read(&root.join(report["package"].as_str().unwrap()));
        assert_eq!(report["status"], "committed");
        assert_eq!(package["status"], "committed");
        assert_eq!(package["run_id"], report["run_id"]);
        report
    };
    let matrix = run(origin, &verification, fixture::MATRIX, true);
    assert_eq!(matrix["rows"].as_array().unwrap().len(), 2);
    assert!(matrix["rows"][0]["total_return"].is_number());
    assert!(matrix["rows"][0].get("Total_return").is_none());
    let wfa = run(origin, &verification, fixture::WFA, true);
    assert_eq!(wfa["windows"].as_array().unwrap().len(), 2);
    assert_eq!(wfa["candidates"].as_array().unwrap().len(), 4);
    assert!(
        (wfa["stitched_oos"]["total_return"].as_f64().unwrap() - 0.03261238298547342).abs() < 1e-12
    );
    let margin = run(origin, &verification, fixture::MARGIN, true);
    println!("Research CLI help, inclusive date guard, matrix, WFA and margin passed");

    let app = root.join("outputs/app");
    let qqq = reuse_source(&app, &matrix);
    let pair = reuse_source(&app, &margin);
    let prepare = |path: &str, target: &str, source: &Value| {
        let mut config = read(&root.join(path));
        config["data"]["sealed_bundle_reuse"] = source.clone();
        let content = config.to_string();
        fs::write(root.join(target), &content).unwrap();
        content
    };
    const GRID: &str = "workspace/runs/reuse_matrix.json";
    const SINGLE: &str = "workspace/runs/reuse_single.json";
    const WFA: &str = "workspace/wfa/reuse_grid.json";
    const MARGIN: &str = "workspace/runs/reuse_margin.json";
    // Only the synthetic historical accounts get compatibility pins. The
    // native stock account must pass normal admission and reuse its sidecars.
    let pins = verification_inputs(
        root,
        &[
            (fixture::MATRIX, prepare(fixture::MATRIX, GRID, &qqq)),
            (fixture::SINGLE, prepare(fixture::SINGLE, SINGLE, &qqq)),
        ],
    );
    prepare(fixture::MARGIN, MARGIN, &pair);
    let mut wrapper = read(&root.join(fixture::WFA));
    wrapper["strategy_run_path"] = json!(GRID);
    fs::write(root.join(WFA), wrapper.to_string()).unwrap();

    // Reserve a port without listening. No running service can satisfy a fetch.
    let closed = tokio::net::TcpSocket::new_v4().unwrap();
    closed.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let unreachable = format!("http://{}", closed.local_addr().unwrap());
    let repeated = run(&unreachable, &pins, GRID, true);
    check_reuse(&app, &qqq, &repeated);
    assert_eq!(repeated["rows"], matrix["rows"]);

    // Reject and count connections while the child runs, even when the
    // provider might ignore a failed request and continue.
    let trap = TcpListener::bind("127.0.0.1:0").unwrap();
    trap.set_nonblocking(true).unwrap();
    let monitored = format!("http://{}", trap.local_addr().unwrap());
    for (path, source) in [(GRID, &qqq), (SINGLE, &qqq), (WFA, &qqq), (MARGIN, &pair)] {
        let report = std::thread::scope(|scope| {
            let child = scope.spawn(|| run(&monitored, &pins, path, path == GRID));
            let mut connections = 0;
            loop {
                match trap.accept() {
                    Ok(_) => connections += 1,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        if child.is_finished() {
                            break;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(e) => panic!("Yahoo connection monitor failed: {e}"),
                }
            }
            assert_eq!(connections, 0, "{path} attempted Yahoo access");
            child.join().unwrap()
        });
        check_reuse(&app, source, &report);
        match path {
            GRID => assert_eq!(report["rows"], matrix["rows"]),
            SINGLE => assert_eq!(report["rows"].as_array().unwrap().len(), 1),
            WFA => assert_eq!(report["stitched_oos"], wfa["stitched_oos"]),
            MARGIN => assert_eq!(report["rows"], margin["rows"]),
            _ => unreachable!(),
        }
    }
    println!("Sealed bundle reuse passed with unreachable Yahoo and with 0 Yahoo connections across monitored single, matrix, WFA and margin runs");
}
