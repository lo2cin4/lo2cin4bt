//! Desktop WFA admission. A worker fallback must precede every App write.

use serde_json::{json, Value};

mod execution;
mod publication;

use super::backtest::{self, fallback, Submission};
use crate::wfa_planner;

fn mode(value: &Value) -> String {
    value
        .as_str()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

fn wrapper_boundary(config: &Value) -> Result<&str, Value> {
    if config["schema_version"] != "wfa_run" {
        return Err(fallback(
            "legacy_wfa_config",
            "The wrapper must use wfa_run",
        ));
    }
    let optimizer = &config["optimizer"];
    if mode(&optimizer["type"]) == "optuna" || !optimizer["optuna"].is_null() {
        return Err(fallback(
            "optuna_search",
            "Optuna requires the Python worker",
        ));
    }
    if [config, optimizer].into_iter().any(|section| {
        ["robust_selector", "clustering", "kmeans"]
            .into_iter()
            .any(|key| !section[key].is_null() && section[key] != false)
            || ["selection", "selector", "selection_method"]
                .into_iter()
                .any(|key| {
                    matches!(
                        mode(&section[key]).as_str(),
                        "kmeans" | "dense_kmeans" | "cluster_median" | "robust"
                    )
                })
    }) {
        return Err(fallback(
            "robust_selection",
            "Robust clustering requires the Python worker",
        ));
    }
    if !config["allocation_search"].is_null() {
        return Err(fallback(
            "allocation_search",
            "Allocation profile search requires the Python worker",
        ));
    }
    wfa_planner::validate(config).map_err(|reason| fallback("wfa_config_contract", reason))
}

pub(crate) fn run(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    if canceled() {
        return Err("WFA canceled".into());
    }
    let content = payload["content"].as_str().ok_or("Missing WFA content")?;
    let config: Value = serde_json::from_str(content.trim_start_matches('\u{feff}'))
        .map_err(|error| error.to_string())?;
    let reference = match wrapper_boundary(&config) {
        Ok(reference) => reference,
        Err(outcome) => return Ok(outcome),
    };
    let mut submission: Submission =
        serde_json::from_value(payload).map_err(|error| error.to_string())?;
    submission.repo_root = submission
        .repo_root
        .canonicalize()
        .map_err(|error| error.to_string())?;
    let wrapper = submission
        .repo_root
        .join(&submission.config_path)
        .canonicalize()
        .map_err(|error| error.to_string())?;
    if !wrapper.starts_with(&submission.repo_root)
        || wrapper.file_name().and_then(|name| name.to_str()) != Some(&submission.config_filename)
    {
        return Err("Invalid desktop WFA wrapper path".into());
    }
    if wfa_planner::read_config_bytes(&wrapper)? != submission.content.as_bytes() {
        return Err("wfa_frozen_config_mismatch: wrapper changed after dispatch".into());
    }
    let strategy = wfa_planner::strategy_source(&submission.repo_root, &wrapper, reference)?;
    let bytes = wfa_planner::read_config_bytes(&strategy)?;
    let raw: Value = serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes))
        .map_err(|error| error.to_string())?;
    if canceled() {
        return Err("WFA canceled".into());
    }
    let compiled = match backtest::admit_strategy(raw.clone()) {
        Ok(compiled) => compiled,
        Err(outcome) if outcome["status"] == "fallback_required" => return Ok(outcome),
        Err(outcome) => return Ok(fallback("wfa_strategy_contract", outcome["reason"].as_str().unwrap_or_default())),
    };
    if backtest::binance_perpetual(&compiled["engine_request"])
        || compiled["engine_request"]["simulation"]["cash_quantity_capability"].is_object()
    {
        return Ok(fallback("account_publication_contract", "Account-backed WFA requires worker publication"));
    }
    // The primary files are resolved relative to the referenced strategy.
    submission.config_path = strategy;
    let ingress = match backtest::ingress::plan(&submission, &compiled["engine_request"]) {
        Ok(plan) => plan,
        Err(reason) => return Ok(fallback("ingress_contract", reason)),
    };
    let workflow = mode(&config["platform"]["workflow_id"]);
    let mut native_config = compiled["normalized_config"].clone();
    native_config["platform"]["workflow_id"] = json!(workflow);
    // The unbounded request is only a template. Each execution binds both its
    // WFA scope and its explicit history/scoring window before validation.
    let mut request = compiled["engine_request"].clone();
    request["workflow"]["workflow_id"] = json!(workflow);
    request["workflow"]["run_scope"] = json!("single");
    let options = match execution::Options::new(&config, &native_config, &raw, &bytes) {
        Ok(options) => options,
        Err(reason) => return Ok(fallback("wfa_execution_contract", reason)),
    };
    request["outputs"]["metricstracker"]["time_unit"] = json!(options.time_unit);
    request["outputs"]["metricstracker"]["risk_free_rate"] = json!(options.risk_free_rate);
    let mut candidates = Vec::with_capacity(options.parameters.len());
    let mut identities = std::collections::BTreeSet::new();
    for params in &options.parameters {
        checkpoint(canceled)?;
        let candidate = match backtest::resolve_candidate(&request, params) {
            Ok(candidate) => candidate,
            Err(reason) => return Ok(fallback("wfa_candidate_contract", reason)),
        };
        if !identities.insert(candidate["request_id"].as_str().unwrap().to_owned()) {
            return Ok(fallback(
                "wfa_candidate_contract",
                "Duplicate candidate identity",
            ));
        }
        candidates.push(candidate);
    }
    publication::execute(
        publication::Input {
            submission: &submission,
            config: &config,
            wrapper_source: &wrapper,
            strategy: &native_config,
            strategy_bytes: &bytes,
            ingress,
            candidates,
            options,
        },
        canceled,
        progress,
    )
}

fn checkpoint(canceled: &dyn Fn() -> bool) -> Result<(), String> {
    if canceled() {
        Err("WFA canceled".into())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
