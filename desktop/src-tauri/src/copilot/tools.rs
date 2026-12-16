use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{header, Method, Request};
use serde_json::{json, Map, Value};
use tokio::time::{timeout, Instant};

use crate::gateway::{Gateway, GatewayBody, GatewayResponse};
use crate::strategy_compiler::{self, Failure as CompilerFailure};

type ToolResult = Result<Value, String>;
const TERMINAL: &[&str] = &["completed", "failed", "canceled", "cancelled", "partial"];

fn body(payload: &Value) -> GatewayBody {
    Full::new(Bytes::from(payload.to_string()))
        .map_err(|never| match never {})
        .boxed_unsync()
}

async fn decode(response: GatewayResponse, method: &Method, path: &str) -> ToolResult {
    let status = response.status();
    let bytes = Limited::new(response.into_body(), 64 * 1024 * 1024)
        .collect()
        .await
        .map_err(|_| "Unable to read the local app response.")?
        .to_bytes();
    if !status.is_success() {
        let message: String = String::from_utf8_lossy(&bytes).chars().take(1000).collect();
        return Err(format!(
            "HTTP {} calling {method} {path}: {message}",
            status.as_u16()
        ));
    }
    serde_json::from_slice(&bytes).map_err(|_| "Local app returned invalid JSON.".into())
}

async fn local_api(
    gateway: &Gateway,
    host: &str,
    method: Method,
    path: &str,
    payload: Option<Value>,
) -> ToolResult {
    let mut request = Request::builder()
        .method(&method)
        .uri(path)
        .header(header::HOST, host)
        .header(header::ACCEPT, "application/json");
    let body = match payload {
        Some(payload) => {
            let payload = payload.to_string();
            request = request
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_LENGTH, payload.len());
            Full::new(Bytes::from(payload))
                .map_err(|never| match never {})
                .boxed_unsync()
        }
        None => Full::new(Bytes::new())
            .map_err(|never| match never {})
            .boxed_unsync(),
    };
    let request = request
        .body(body)
        .map_err(|_| "Invalid local app request.")?;
    timeout(Duration::from_secs(30), async {
        decode(gateway.api(request).await, &method, path).await
    })
    .await
    .map_err(|_| format!("Timed out calling {method} {path}."))?
}

async fn focus(gateway: &Gateway, payload: Value) -> ToolResult {
    decode(
        gateway.publish_focus(body(&payload)).await,
        &Method::POST,
        "/api/app/ui/focus",
    )
    .await
}

fn fields(value: &Value, names: &[&str]) -> Value {
    Value::Object(
        names
            .iter()
            .map(|name| ((*name).into(), value[*name].clone()))
            .collect(),
    )
}

// Keep the index and each individual detail below the chat tool limit.
// Only the native service determines which operations are admitted.
pub(super) fn capabilities(catalog: &Value, args: &Value) -> ToolResult {
    let blocks = catalog["building_blocks"].as_array().ok_or("Missing building blocks")?;
    let common = ["version", "schema_version", "admission_intent", "requires_preflight"];
    let mut result = fields(catalog, &common);
    match args.get("id") {
        Some(id) if id == "output_combinations" => {
            result["output_combinations"] = catalog["output_combinations"].clone();
        }
        Some(id) => {
            let block = blocks.iter().find(|b| b["id"] == *id).ok_or("Unknown building block ID")?;
            result["block"] = block.clone();
        }
        None => {
            for key in ["connectors", "strategy_blocks", "operations_by_usage_site", "registered_operation_count"] {
                result[key] = catalog[key].clone();
            }
            result["building_blocks"] = json!(blocks.iter().map(|b| json!([b["id"], b["surface"]])).collect::<Vec<_>>());
            result["lookup"] = json!("Each pair is [id, surface]. Request id for details or output_combinations for account support. Only use operations at listed sites. Use strategy_blocks only for its own ops. Validate the finished strategy_run.");
        }
    }
    if result.to_string().chars().count() > super::MAX_TOOL_RESULT_CHARS {
        return Err("Capability response exceeds the tool limit".into());
    }
    Ok(result)
}

pub(super) async fn execute(
    gateway: &Gateway,
    host: &str,
    name: String,
    args: Map<String, Value>,
) -> ToolResult {
    let args = Value::Object(args);
    match name.as_str() {
        "lo2cin4bt_health" => {
            Ok(json!({"base_url": format!("http://{host}"), "health": gateway.health()}))
        }
        "lo2cin4bt_strategy_capabilities" => capabilities(&gateway.strategy_capabilities().await?, &args),
        "lo2cin4bt_list_configs" => {
            let raw = gateway.run_center_configs().await?;
            let module = args["module"].as_str().unwrap_or("all");
            let include_user = args["include_user"].as_bool().unwrap_or(true);
            let mut configs = Map::new();
            for key in if module == "all" {
                vec!["autorunner", "wfa"]
            } else {
                vec![module]
            } {
                let entries = raw[key]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|item| {
                        let builtin = item["catalog_kind"] == "builtin"
                            || item["is_default"] == true
                            || item["is_builtin"] == true;
                        let label = item["display_label"]
                            .as_str()
                            .filter(|label| !label.is_empty())
                            .map_or_else(|| item["label"].clone(), |label| json!(label));
                        (include_user || builtin).then(|| {
                            json!({
                                "label": label, "value": item["value"], "is_builtin": builtin,
                            })
                        })
                    })
                    .collect();
                configs.insert(key.into(), Value::Array(entries));
            }
            Ok(Value::Object(configs))
        }
        "lo2cin4bt_focus_app_view" => {
            let mut payload =
                json!({"path": args["path"], "reason": args["reason"].as_str().unwrap_or("")});
            if !args["search"].is_null() {
                payload["search"] = args["search"].clone();
            }
            focus(gateway, payload).await
        }
        "lo2cin4bt_validate_config" => {
            let root = gateway.root().to_owned();
            let product = gateway.product_root().to_owned();
            tokio::task::spawn_blocking(move || validate_config(&root, &product, &args))
                .await.map_err(|e| e.to_string())?
        }
        "lo2cin4bt_list_factor_studies" => {
            let inventory = local_api(gateway, host, Method::GET, "/api/factor-research/overview", None).await?;
            let offset = args["offset"].as_u64().unwrap_or(0) as usize;
            let page = |key: &str, names: &[&str]| {
                let rows = inventory[key].as_array().map_or(&[][..], Vec::as_slice);
                json!({"total":rows.len(), "items":rows.iter().skip(offset).take(10)
                    .map(|v|fields(v,names)).collect::<Vec<_>>()})
            };
            Ok(json!({
                "offset":offset, "page_size":10,
                "studies":page("studies",&["study_id","signal_id","preset","model_kind","created_at"]),
                "factor_table.v1":page("factors",&["factor_id","clock","row_count","content_hash"]),
                "alpha_signal.v1":page("signals",&["signal_id","model_kind","row_count","study_id"])
            }))
        }
        "lo2cin4bt_get_factor_study" => {
            let id = args["study_id"].as_str().filter(|s|crate::read_side::factors::valid_id(s))
                .ok_or("Expected an exact study_id from lo2cin4bt_list_factor_studies.")?;
            let study = local_api(gateway, host, Method::GET,
                &format!("/api/factor-research/studies/{id}"), None).await?;
            let mut summary = fields(&study, &["factor_ids","factor_eval","importance","oos","anti_overfitting","receipt"]);
            summary["study_id"] = json!(id);
            summary["manifest"] = fields(&study["manifest"], &["schema_version","signal_id","model_kind",
                "model_hash","fold_policy","trial_count","holdout_sealed","row_count","factor_hashes"]);
            summary["backtest"] = fields(&study["backtest"], &["start_equity","final_equity","total_return",
                "days","active_rebalances","average_turnover","average_gross_exposure","intraday_max_drawdown"]);
            Ok(summary)
        }
        "lo2cin4bt_list_runs" => list_runs(gateway, host, &args).await,
        "lo2cin4bt_get_run_summary" => run_summary(gateway, host, &args).await,
        "lo2cin4bt_run_backtest" => run_backtest(gateway, host, &args).await,
        _ => Err(format!("Unknown MCP tool: {name}")),
    }
}

fn validate_config(root: &std::path::Path, product: &std::path::Path, args: &Value) -> ToolResult {
    let path = args["config_path"].as_str().filter(|s| !s.is_empty());
    let inline = args.get("config_json").filter(|v| !v.is_null());
    let (source, content) = match (path, inline) {
        (Some(_), Some(_)) => return Err("Provide either config_path or config_json, not both.".into()),
        (None, None) => return Err("Either config_path or config_json is required.".into()),
        (None, Some(config)) => (None, config.to_string()),
        (Some(path), None) => {
            let path = if std::path::Path::new(path).starts_with("backtester/contracts/strategy/examples") {
                product.join(path)
            } else {
                root.join(path)
            };
            let source = crate::catalog::display_path(&path)
                .map_err(|_| format!("Strategy config file not found: {}", path.display()))?;
            let content = std::fs::read_to_string(&source).map_err(|e| e.to_string())?;
            (Some(source), content)
        }
    };
    match strategy_compiler::compile(root, &content) {
        Ok(compiled) => {
            let mut result = fields(&compiled, &["valid","strategy_id","workflow_id","profile_id",
                "result_materialization","request_hash","symbols","provider","capability_summary"]);
            result["source"] = json!(source);
            Ok(result)
        }
        Err(CompilerFailure::Unsupported(code, message)) => Ok(json!({
            "valid":false, "stage":"strategy_run_config", "error_code":code,
            "message":message, "source":source
        })),
        Err(CompilerFailure::Unavailable(message)) => Err(message),
        Err(CompilerFailure::Invalid(error)) => {
            let code = &error["code"];
            let message = &error["message"];
            let mut result = json!({"valid":false,"stage":"strategy_run_config","message":message,"source":source});
            if code != "invalid_strategy_config" {
                let diagnostics = &error["diagnostics"];
                let mut details = diagnostics[0].as_object().cloned().unwrap_or_default();
                let field = details.get("field_path").and_then(Value::as_str);
                let prefix = field.map(|s| format!("{s}: ")).unwrap_or_default();
                details.insert("diagnostics".into(), diagnostics.clone());
                result["message"] = json!(format!("{}: {prefix}{}", code.as_str().unwrap_or("invalid_request"),
                    message.as_str().unwrap_or("")));
                result["error_code"] = code.clone();
                result["stage"] = json!("execution_capability_preflight");
                result["details"] = json!(details);
            }
            Ok(result)
        }
    }
}

async fn list_runs(gateway: &Gateway, host: &str, args: &Value) -> ToolResult {
    let kind = args["kind"].as_str().unwrap_or("backtest");
    let limit = args["limit"].as_i64().unwrap_or(20).clamp(1, 100) as usize;
    let common = ["run_id", "display_label", "created_at", "status"];
    let (path, keys) = match kind {
        "backtest" => (
            "/api/app/metrics/runs",
            &[
                "run_id",
                "display_label",
                "candidate_count",
                "created_at",
                "status",
            ][..],
        ),
        "wfa" => ("/api/app/wfa/runs", &common[..]),
        "composition" => {
            let path = format!(
                "/api/app/compositions/catalog?kind=compositions&page=1&page_size={}",
                limit.clamp(10, 50)
            );
            let response = local_api(gateway, host, Method::GET, &path, None).await?;
            let items = response["items"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            let total = response["total"].as_u64().unwrap_or(items.len() as u64);
            return Ok(
                json!({"kind": kind, "total": total, "runs": &items[..items.len().min(limit)]}),
            );
        }
        _ => return Err(format!("Unsupported run kind: {kind:?}")),
    };
    let rows = local_api(gateway, host, Method::GET, path, None).await?;
    let rows = rows
        .as_array()
        .ok_or("Local app returned an invalid run list.")?;
    let runs: Vec<_> = rows
        .iter()
        .take(limit)
        .map(|row| fields(row, keys))
        .collect();
    Ok(json!({"kind": kind, "total": rows.len(), "runs": runs}))
}

async fn run_summary(gateway: &Gateway, host: &str, args: &Value) -> ToolResult {
    let run_id = args["run_id"].as_str().unwrap_or_default().trim();
    if run_id.is_empty() {
        return Err("run_id is required".into());
    }
    let top_n = args["top_n"].as_i64().unwrap_or(5).clamp(1, 25) as usize;
    if !crate::read_side::valid_run_id(run_id) {
        return Err("Invalid run_id".into());
    }
    let overview = local_api(
        gateway,
        host,
        Method::GET,
        &format!("/api/app/metrics/{run_id}/overview"),
        None,
    )
    .await?;
    let candidates = overview["rows"].as_array().ok_or("Invalid metrics overview rows.")?;
    let top: Vec<_> = candidates
        .iter()
        .take(top_n)
        .filter(|item| item.is_object())
        .map(|item| json!({
            "backtest_id":item["backtest_id"], "parameters":item["semantic_combo"],
            "metrics":fields(item, &["total_return", "cagr", "sharpe", "max_drawdown", "trade_count"])
        }))
        .collect();
    Ok(json!({
        "run_id": run_id, "strategy_summary": overview["strategy_summary"],
        "candidate_count": candidates.len(), "top_candidates": top,
    }))
}

async fn run_backtest(gateway: &Gateway, host: &str, args: &Value) -> ToolResult {
    let module = args["module"].as_str().unwrap_or("autorunner");
    if !matches!(module, "autorunner" | "wfa") {
        return Err(format!("Unsupported Run Center module: {module:?}"));
    }
    let config_paths = args["config_paths"]
        .as_array()
        .filter(|paths| (1..=20).contains(&paths.len()) && paths.iter().all(Value::is_string))
        .ok_or("config_paths must be a non-empty list of up to 20 paths")?;
    let mut batch = local_api(
        gateway,
        host,
        Method::POST,
        "/api/app/batches",
        Some(json!({"module": module, "config_paths": config_paths})),
    )
    .await?;
    let Some(batch_id) = batch["batch_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
    else {
        return Ok(json!({"submitted": true, "batch": batch}));
    };
    if !args["wait"].as_bool().unwrap_or(false) {
        return Ok(json!({"submitted": true, "batch": batch}));
    }
    let seconds = args["timeout_seconds"]
        .as_f64()
        .unwrap_or(120.0)
        .clamp(1.0, 600.0);
    let deadline = Instant::now() + Duration::from_secs_f64(seconds);
    let path = format!("/api/app/batches/{batch_id}");
    while let Ok(polled) =
        tokio::time::timeout_at(deadline, local_api(gateway, host, Method::GET, &path, None)).await
    {
        batch = polled?;
        let status = batch["status"]
            .as_str()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if TERMINAL.contains(&status.as_str()) || Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep_until((Instant::now() + Duration::from_millis(750)).min(deadline)).await;
        if Instant::now() >= deadline {
            break;
        }
    }
    let mut focused = Value::Null;
    if args["focus_when_done"].as_bool().unwrap_or(true)
        && batch["status"]
            .as_str()
            .is_some_and(|status| status.eq_ignore_ascii_case("completed"))
    {
        let first_run = batch["jobs"]
            .as_array()
            .into_iter()
            .flatten()
            .find_map(|job| job["run_id"].as_str().filter(|id| !id.is_empty()));
        if let Some(run_id) = first_run {
            focused = focus(gateway, json!({
                "path": if module == "wfa" { "/wfa" } else { "/metrics" },
                "search": {"runId": run_id}, "reason": format!("MCP batch {batch_id} completed"),
            })).await?;
        }
    }
    Ok(json!({"submitted": true, "batch": batch, "focused": focused}))
}
