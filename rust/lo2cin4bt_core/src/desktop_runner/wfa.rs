//! Desktop WFA admission. A worker fallback must precede every App write.

use serde_json::Value;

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

pub(crate) fn run(payload: Value, canceled: &dyn Fn() -> bool) -> Result<Value, String> {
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
    let raw = serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes))
        .map_err(|error| error.to_string())?;
    if canceled() {
        return Err("WFA canceled".into());
    }
    let compiled = match backtest::admit_strategy(raw) {
        Ok(compiled) => compiled,
        Err(outcome) => return Ok(outcome),
    };
    // The primary files are resolved relative to the referenced strategy.
    submission.config_path = strategy;
    if let Err(reason) = backtest::ingress::plan(&submission, &compiled["engine_request"]) {
        return Ok(fallback("ingress_contract", reason));
    }
    if canceled() {
        return Err("WFA canceled".into());
    }
    Ok(fallback(
        "wfa_publication_contract",
        "Native publication of verified WFA window results is unavailable",
    ))
}

#[cfg(test)]
mod tests;
