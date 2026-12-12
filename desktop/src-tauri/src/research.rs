//! One-shot research uses the desktop gateway in process, without a browser or a listening port.
use crate::gateway::Gateway;
use chrono::NaiveDate;
use http_body_util::{BodyExt, Full};
use hyper::{body::Bytes, Request};
use serde_json::{json, Value};
use std::{ffi::OsString, fs, path::Path, time::Duration};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const HELP: &str = "lo2cin4bt
  --research workspace/runs/NAME.json [--through YYYY-MM-DD]
  --research workspace/wfa/NAME.json [--through YYYY-MM-DD]
  --through checks the inclusive Yahoo daily end date against the exclusive data.end_date.
  Runs one job in the foreground and prints JSON on success. No WebView or server required.
  --headless starts the local HTTP service. No arguments opens the desktop.";

fn config(root: &Path, path: &str, kind: &str) -> Result<Value> {
    let file = Path::new(path);
    let dir = format!("workspace/{kind}");
    if file.parent() != Some(Path::new(&dir)) || file.extension().is_none_or(|s| s != "json") {
        return Err(format!("Expected {dir}/NAME.json").into());
    }
    let target = root.join(file).canonicalize()?;
    if target.parent() != Some(root.canonicalize()?.join(dir).as_path()) {
        return Err("Configuration outside the workspace".into());
    }
    let raw = fs::read_to_string(target)?;
    Ok(serde_json::from_str(raw.trim_start_matches('\u{feff}'))?)
}

fn check_end(strategy: &Value, through: &str) -> Result<()> {
    let data = &strategy["data"];
    if data["provider"] != "yfinance" {
        return Err("--through is for Yahoo daily data only".into());
    }
    let exclusive = through
        .parse::<NaiveDate>()?
        .succ_opt()
        .ok_or("Invalid end date")?
        .to_string();
    if data["end_date"] != exclusive {
        return Err(format!(
            "To include {through}, set data.end_date to {exclusive} (exclusive). No job submitted."
        )
        .into());
    }
    Ok(())
}

async fn call(g: &Gateway, path: &str, body: Option<Value>) -> Result<Value> {
    let mut req = Request::builder()
        .uri(format!("/api/app/{path}"))
        .header("host", "127.0.0.1:2424");
    let bytes = if let Some(payload) = body {
        req = req
            .method("POST")
            .header("content-type", "application/json")
            .header("Idempotency-Key", uuid::Uuid::new_v4().simple().to_string());
        serde_json::to_vec(&payload)?
    } else {
        vec![]
    };
    let response = g
        .handle(
            req.body(
                Full::new(Bytes::from(bytes))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )?,
        )
        .await;
    let status = response.status();
    let raw = response
        .into_body()
        .collect()
        .await
        .map_err(|e| e.to_string())?
        .to_bytes();
    if !status.is_success() {
        return Err(format!("{status}: {}", String::from_utf8_lossy(&raw)).into());
    }
    Ok(serde_json::from_slice(&raw)?)
}

// Project explicitly: legacy matrix files contain both Total_return and total_return.
fn project(row: &Value, keys: &[&str]) -> Value {
    Value::Object(
        keys.iter()
            .map(|&k| (k.to_owned(), row[k].clone()))
            .collect(),
    )
}

fn matrix(data: &Value) -> Result<Value> {
    let rows = data["rows"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or("Missing matrix rows")?;
    let rows: Vec<_> = rows
        .iter()
        .map(|row| {
            let mut out = project(
                row,
                &[
                    "backtest_id",
                    "semantic_combo",
                    "date_range_start",
                    "date_range_end",
                    "total_return",
                    "max_drawdown",
                    "sharpe",
                    "cagr",
                ],
            );
            for (name, key) in [
                ("benchmark_return", "BAH_Total_return"),
                ("benchmark_drawdown", "BAH_Max_drawdown"),
                ("trade_count", "Trade_count"),
                ("fill_count", "Fill_count"),
            ] {
                out[name] = row[key].clone();
            }
            out
        })
        .collect();
    Ok(json!({"rows":rows}))
}

fn windows(data: &Value, objective: &str) -> Result<Value> {
    let rows = data["rows"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or("Missing WFA windows")?;
    let mut stitched = data["stitched_oos"][objective]["metrics"].clone();
    if !stitched.is_object() {
        return Err("Missing stitched WFA metrics".into());
    }
    // Unknown window trade counts must not be interpreted as zero trades.
    if rows.iter().any(|row| row["oos_trade_count"].is_null()) {
        stitched["trade_count"] = Value::Null;
    }
    let selected: Vec<_> = rows
        .iter()
        .map(|row| {
            project(
                row,
                &[
                    "window_id",
                    "train_start",
                    "train_end",
                    "test_start",
                    "test_end",
                    "candidate_id",
                    "semantic_combo",
                    "candidate_count",
                    "is_sharpe",
                    "oos_total_return",
                    "oos_sharpe",
                    "oos_max_drawdown",
                    "accepted",
                    "acceptance_reasons",
                    "linked_backtest_run_id",
                ],
            )
        })
        .collect();
    let diagnostics: Vec<_> = data["diagnostic_rows"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|r| {
            project(
                r,
                &[
                    "window_id",
                    "candidate_id",
                    "semantic_combo",
                    "candidate_viability_pass",
                    "is_sharpe",
                    "is_total_return",
                    "is_calmar",
                ],
            )
        })
        .collect();
    Ok(
        json!({"objective":objective,"windows":selected,"candidates":diagnostics,"stitched_oos":stitched,
        "warnings":data["truth_warnings"]}),
    )
}

fn is_wfa(path: &str) -> bool {
    Path::new(path).parent() == Some(Path::new("workspace/wfa"))
}

pub async fn run(args: &[OsString]) -> Result<()> {
    let (path, through) = match args {
        [p] => (p, None),
        [p, opt, end] if opt == "--through" => (p, Some(end.to_str().ok_or("Invalid date")?)),
        _ => return Err(HELP.into()),
    };
    let path = path
        .to_str()
        .ok_or("Invalid config path")?
        .replace('\\', "/");
    let g = crate::workspace_gateway()?;
    let wfa = is_wfa(&path);
    let cfg = config(g.root(), &path, if wfa { "wfa" } else { "runs" })?;
    let strategy = if wfa {
        config(
            g.root(),
            cfg["strategy_run_path"]
                .as_str()
                .ok_or("Missing strategy_run_path")?,
            "runs",
        )?
    } else {
        cfg.clone()
    };
    if let Some(end) = through {
        check_end(&strategy, end)?;
    }
    let module = if wfa { "wfa" } else { "autorunner" };
    let batch = call(
        &g,
        "batches",
        Some(json!({"module":module,"config_paths":[path]})),
    )
    .await?;
    let id = batch["batch_id"].as_str().ok_or("Missing batch ID")?;
    let mut stage = String::new();
    let state = loop {
        let b = call(&g, &format!("batches/{id}"), None).await?;
        if !b["completed_at"].is_null() {
            break b;
        }
        let next = b["jobs"][0]["stage"].as_str().unwrap_or("running");
        if stage != next {
            eprintln!("{id} {next}");
            stage = next.to_owned();
        }
        tokio::time::sleep(Duration::from_millis(1000)).await;
    };
    let job = &state["jobs"][0];
    if state["status"] != "completed" || job["status"] != "completed" {
        return Err(format!(
            "Batch {id}: {} {} {}",
            job["status"], job["error"], job["failure"]
        )
        .into());
    }
    let run = job["run_id"].as_str().ok_or("Missing run ID")?;
    let package = format!("outputs/app/result_packages/{run}.json");
    let result: Value = serde_json::from_slice(&fs::read(g.root().join(&package))?)?;
    if result["run_id"] != run || result["status"] != "committed" {
        return Err(format!("Unverified package {package}").into());
    }
    let mut report = if wfa {
        let data = call(&g, &format!("wfa/{run}/dashboard"), None).await?;
        windows(
            &data,
            cfg["optimizer"]["primary_objective"]
                .as_str()
                .or_else(|| cfg["optimizer"]["objectives"][0].as_str())
                .unwrap_or("sharpe"),
        )?
    } else {
        let file = g.root().join(format!(
            "outputs/app/run_snapshots/{run}/portfolio_matrix_summary.json"
        ));
        matrix(&serde_json::from_slice(&fs::read(file)?)?)?
    };
    report["batch_id"] = json!(id);
    report["run_id"] = json!(run);
    report["workflow"] = result["workflow"].clone();
    report["status"] = result["status"].clone();
    report["package"] = json!(package);
    println!("{report}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn yahoo_exclusive_boundary() {
        let s = json!({"data":{"provider":"yfinance","end_date":"2026-01-01"}});
        assert!(check_end(&s, "2025-12-31").is_ok());
        assert!(check_end(&s, "2025-12-30").is_err());
    }
    #[test]
    fn projection_keeps_zero_and_null_distinct() {
        let data = json!({"rows":[{"Total_return":0,"total_return":0,"Trade_count":null}]});
        let out = matrix(&data).unwrap();
        assert_eq!(out["rows"][0]["total_return"], 0);
        assert!(out["rows"][0].get("Total_return").is_none());
        let w = windows(&json!({"rows":[{"oos_trade_count":null}],"stitched_oos":{"sharpe":{"metrics":{"trade_count":0}}}}),"sharpe").unwrap();
        assert!(w["stitched_oos"]["trade_count"].is_null());
    }
}
