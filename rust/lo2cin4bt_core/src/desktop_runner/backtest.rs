//! Admission for the desktop backtest pipeline.

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::candidate_identity::canonical_parameter_suffix;
use crate::engine_request::EngineRequestV2;
use crate::strategy_compiler::{self, CompileError};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Submission {
    content: String,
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
    if !matches!(
        provider,
        Some("csv" | "parquet" | "file" | "yfinance" | "binance" | "coinbase")
    ) {
        return Some(fallback(
            "provider_contract",
            "The configured data source has no verified desktop ingress",
        ));
    }
    if !matches!(
        raw["platform"]["workflow_id"].as_str(),
        Some("single_backtest" | "parameter_matrix")
    ) {
        return Some(fallback(
            "workflow_contract",
            "The workflow requires the Python worker",
        ));
    }
    if raw["statanalyser"]["enabled"] == true
        || raw["combo_limits"].get("allocation_search").is_some()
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
        json!({"request":request, "rules_version":crate::preflight::RULES_VERSION,
               "options":{"new_account_only":true}}),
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

fn candidate_parameters(compiled: &Value) -> Result<Vec<BTreeMap<String, Value>>, String> {
    let config = &compiled["normalized_config"];
    if let Some(params) = config["resolved_params"]
        .as_object()
        .filter(|params| !params.is_empty())
    {
        return Ok(vec![params.clone().into_iter().collect()]);
    }
    if compiled["workflow_id"] != "parameter_matrix" {
        return Ok(vec![BTreeMap::new()]);
    }
    if let Some(rows) = config["combo_limits"]["execution_selection"].as_array() {
        return rows
            .iter()
            .map(|row| serde_json::from_value(row.clone()).map_err(|error| error.to_string()))
            .collect();
    }
    let domains = config["parameter_domains"]
        .as_object()
        .ok_or("Missing parameter domains")?;
    // A JSON Value sorts object keys. Implicit product order for multiple
    // axes belongs to the source document and is observable in matrix rows.
    let mut axes = domains.iter();
    let Some((name, domain)) = axes.next() else {
        return Ok(vec![BTreeMap::new()]);
    };
    if axes.next().is_some() {
        return Err("Implicit matrix axis ordering requires the worker".into());
    }
    let (_, values) =
        strategy_compiler::parameter_axis(domain).map_err(|error| error.to_string())?;
    if values.is_empty() {
        return Err("Unsupported parameter domain".into());
    }
    Ok(values
        .into_iter()
        .map(|value| BTreeMap::from([(name.clone(), value)]))
        .collect())
}

pub(crate) fn run(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    _progress: &dyn Fn(Value),
) -> Result<Value, String> {
    if canceled() {
        return Err("Backtest canceled".into());
    }
    let submission: Submission =
        serde_json::from_value(payload).map_err(|error| error.to_string())?;
    let content = submission.content.trim_start_matches('\u{feff}');
    let raw: Value = serde_json::from_str(content).map_err(|error| error.to_string())?;
    if let Some(outcome) = application_boundary(&raw) {
        return Ok(outcome);
    }
    let compiled = match strategy_compiler::compile(content.as_bytes(), false) {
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
    let parameters = match candidate_parameters(&compiled) {
        Ok(parameters) => parameters,
        Err(reason) => return Ok(fallback("parameter_contract", reason)),
    };
    let mut ids = BTreeSet::new();
    for row in &parameters {
        if canceled() {
            return Err("Backtest canceled".into());
        }
        let candidate = match resolve_candidate(request, row) {
            Ok(candidate) => candidate,
            Err(reason) => return Ok(fallback("candidate_contract", reason)),
        };
        let id = candidate["request_id"].as_str().unwrap();
        if !ids.insert(id.to_owned()) {
            return Ok(fallback(
                "candidate_contract",
                "Matrix contains a duplicate candidate identity",
            ));
        }
        if let Err(diagnostic) = prepared_plan(&candidate) {
            return Ok(fallback(diagnostic.code, &diagnostic.message));
        }
    }
    Ok(fallback(
        "app_publication_unverified",
        "The worker owns publication until the desktop backtest package contract is verified",
    ))
}

#[cfg(test)]
mod tests;
