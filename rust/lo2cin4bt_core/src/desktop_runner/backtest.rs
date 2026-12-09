//! Admission and execution for the desktop backtest pipeline.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::candidate_identity::canonical_parameter_suffix;
use crate::engine_request::EngineRequestV2;
use crate::strategy_compiler::{self, CompileError};

mod ingress;
mod publication;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Submission {
    content: String,
    repo_root: PathBuf,
    run_id: String,
    config_path: PathBuf,
    config_filename: String,
    server_session_id: String,
    owner_pid: u32,
    owner_process_started_at: Option<f64>,
}

fn fallback(code: &str, reason: impl AsRef<str>) -> Value {
    json!({"status":"fallback_required", "code":code, "reason":reason.as_ref()})
}

fn application_boundary(raw: &Value) -> Option<Value> {
    if raw["schema_version"] != "strategy_run" {
        return Some(fallback(
            "legacy_config",
            "The config uses the worker's legacy strategy contract",
        ));
    }
    let data = &raw["data"];
    let provider = data["provider"]
        .as_str()
        .or_else(|| data["source"].as_str());
    if matches!(provider, Some("futu" | "ibkr")) {
        return Some(fallback(
            "broker_sdk",
            "The configured broker data source requires its Python SDK",
        ));
    }
    if !matches!(provider, Some("csv" | "parquet" | "file")) {
        return Some(fallback(
            "provider_contract",
            "The configured data source has no verified desktop ingress",
        ));
    }
    if !matches!(
        raw["platform"]["workflow_id"].as_str(),
        Some("single_backtest")
    ) {
        return Some(fallback(
            "workflow_contract",
            "The workflow requires the Python worker",
        ));
    }
    if raw["statanalyser"]["enabled"] == true
        || raw["statanalyser"]["enable_statistics_analysis"] == true
        || raw["combo_limits"].get("allocation_search").is_some()
        || raw["data"]["benchmark"].is_object()
        || raw["data"]["tradable_benchmark"].is_object()
        || raw["benchmark"].is_object()
        || raw["metricstracker"]["enable_metrics_analysis"] == false
    {
        return Some(fallback(
            "workflow_extension",
            "The requested analysis or search requires worker orchestration",
        ));
    }
    None
}

fn prepared_plan(request: &Value) -> Result<Value, crate::preflight::Diagnostic> {
    crate::preflight::command(
        false,
        json!({"request":request, "rules_version":crate::preflight::RULES_VERSION}),
        &|| false,
    )
}

fn sidecar_boundary(request: &Value, plan: &Value) -> Option<Value> {
    plan["required_evidence"]
        .as_array()?
        .iter()
        .find_map(|item| {
            let role = item.as_str()?;
            match role {
                "execution_rows" | "session_windows" => None,
                "execution_stream.account_inputs"
                    if request["data_requirements"]["provider"] == "binance" =>
                {
                    None
                }
                _ => Some(fallback(
                    "unsupported_sidecar",
                    format!("Desktop ingress cannot produce {role} for this request"),
                )),
            }
        })
}

fn resolve_candidate(base: &Value, parameters: &BTreeMap<String, Value>) -> Result<Value, String> {
    let strategy = base["strategy"]["base_strategy_id"]
        .as_str()
        .ok_or("Missing base strategy identity")?;
    let workflow = base["workflow"]["workflow_id"]
        .as_str()
        .ok_or("Missing workflow identity")?;
    let suffix = canonical_parameter_suffix(parameters)?;
    let candidate = format!("{strategy}:{workflow}:{suffix}");
    let mut request = base.clone();
    request["request_id"] = json!(candidate);
    request["strategy"]["strategy_id"] = json!(candidate);
    request["workflow"]["resolved_parameters"] = json!(parameters);
    let simulation = &mut request["simulation"];
    if simulation.get("cash_quantity_capability").is_some() {
        request["workflow"]["run_scope"] = json!("single");
    } else if let Some(model) = simulation.get_mut("perpetual_execution_spec") {
        for key in ["execution_id", "candidate_id", "strategy_id"] {
            model["account"]["identity"][key] = json!(candidate);
        }
    }
    request.as_object_mut().unwrap().remove("request_hash");
    request["request_hash"] = json!(strategy_compiler::hash(&request, false));
    let typed: EngineRequestV2 =
        serde_json::from_value(request.clone()).map_err(|error| error.to_string())?;
    typed
        .validate_v3_preparation()
        .map_err(|error| error.to_string())?;
    Ok(request)
}

pub(crate) fn run(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    if canceled() {
        return Err("Backtest canceled".into());
    }
    let content = payload["content"]
        .as_str()
        .ok_or("Missing strategy content")?
        .trim_start_matches('\u{feff}');
    let mut raw: Value = serde_json::from_str(content).map_err(|error| error.to_string())?;
    if let Some(outcome) = application_boundary(&raw) {
        return Ok(outcome);
    }
    if let Err(reason) = ingress::resolve_file_provider(&mut raw) {
        return Ok(fallback("file_ingress_contract", reason));
    }
    let compiled = match strategy_compiler::compile(raw.to_string().as_bytes(), false) {
        Ok(compiled) => compiled,
        Err(CompileError::UnsupportedExtension(op)) => {
            return Ok(fallback(
                "python_extension",
                format!("Strategy requires Python operation {op}"),
            ));
        }
        Err(error) => return Ok(fallback("compiler_contract", error.to_string())),
    };
    let request = &compiled["engine_request"];
    let prepared = match prepared_plan(request) {
        Ok(plan) => plan,
        Err(diagnostic) => return Ok(fallback(diagnostic.code, &diagnostic.message)),
    };
    if let Some(outcome) = sidecar_boundary(request, &prepared) {
        return Ok(outcome);
    }
    let config = &compiled["normalized_config"];
    let parameters = config["resolved_params"]
        .as_object()
        .map(|row| row.clone().into_iter().collect())
        .unwrap_or_default();
    let candidate = match resolve_candidate(request, &parameters) {
        Ok(candidate) => candidate,
        Err(reason) => return Ok(fallback("candidate_contract", reason)),
    };
    if let Err(diagnostic) = prepared_plan(&candidate) {
        return Ok(fallback(diagnostic.code, &diagnostic.message));
    }
    let submission: Submission =
        serde_json::from_value(payload).map_err(|error| error.to_string())?;
    let ingress = match ingress::plan(&submission, &candidate) {
        Ok(plan) => plan,
        Err(reason) => return Ok(fallback("file_ingress_contract", reason)),
    };
    publication::execute(&submission, config, candidate, ingress, canceled, progress)
}

#[cfg(test)]
mod tests;
