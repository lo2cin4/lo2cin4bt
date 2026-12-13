//! Reject unsupported WFA settings before acquiring data or publishing artifacts.

use serde_json::{json, Value};

mod execution;
mod publication;

use super::backtest::{self, rejected, Submission};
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
        return Err(rejected(
            "legacy_wfa_config",
            "The wrapper must use wfa_run",
        ));
    }
    let optimizer = &config["optimizer"];
    if mode(&optimizer["type"]) == "optuna" || !optimizer["optuna"].is_null() {
        return Err(rejected(
            "optuna_search",
            "Optuna is unavailable. Use rolling or anchored grid WFA.",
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
        return Err(rejected(
            "robust_selection",
            "Robust clustering is unavailable. Use rolling or anchored grid WFA.",
        ));
    }
    wfa_planner::validate(config).map_err(|reason| rejected("wfa_config_contract", reason))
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
    if !submission.contains_config(&submission.repo_root, &wrapper)?
        || wrapper.file_name().and_then(|name| name.to_str()) != Some(&submission.config_filename)
    {
        return Err("Invalid desktop WFA wrapper path".into());
    }
    if wfa_planner::read_config_bytes(&wrapper)? != submission.content.as_bytes() {
        return Err("wfa_frozen_config_mismatch: wrapper changed after dispatch".into());
    }
    let product = submission.product_root()?;
    let strategy = crate::strategy_sources::strategy_source(&submission.repo_root, &product, &wrapper, reference)?;
    let bytes = wfa_planner::read_config_bytes(&strategy)?;
    if submission.admission.strategy_sha256.as_deref() != Some(&crate::strategy_sources::digest(&bytes)) {
        return Err("wfa_frozen_config_mismatch: strategy changed after admission".into());
    }
    let mut raw: Value = serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes))
        .map_err(|error| error.to_string())?;
    if canceled() {
        return Err("WFA canceled".into());
    }
    // Relative data paths belong to the referenced strategy.
    submission.config_path = strategy;
    backtest::ingress::normalize_inputs(&submission.repo_root,&submission.config_path,&mut raw)?;
    let admitted = match admit(&config, &submission, &raw, &bytes, canceled)? {
        Ok(admitted) => admitted,
        Err(outcome) => return Ok(outcome),
    };
    publication::execute(
        publication::Input {
            submission: &submission,
            config: &config,
            wrapper_source: &wrapper,
            strategy: &admitted.strategy,
            source_strategy: &raw,
            strategy_bytes: &bytes,
            ingress: admitted.ingress,
            candidates: admitted.candidates,
            options: admitted.options,
        },
        canceled,
        progress,
    )
}

struct Admitted {
    strategy: Value,
    ingress: backtest::ingress::Plan,
    candidates: Vec<Value>,
    options: execution::Options,
}

fn admit(
    config: &Value,
    submission: &Submission,
    raw: &Value,
    bytes: &[u8],
    canceled: &dyn Fn() -> bool,
) -> Result<Result<Admitted, Value>, String> {
    let compiled = match backtest::admit_strategy(raw.clone(), Some(&submission.repo_root)) {
        Ok(compiled) => compiled,
        Err(outcome) => return Ok(Err(outcome)),
    };
    submission.verify_compilation(&compiled)?;
    let ingress = match backtest::ingress::plan(submission, &compiled["engine_request"]) {
        Ok(plan) => plan,
        Err(reason) => return Ok(Err(rejected("ingress_contract", reason))),
    };
    let workflow = mode(&config["platform"]["workflow_id"]);
    let mut native_config = compiled["normalized_config"].clone();
    native_config["platform"]["workflow_id"] = json!(workflow);
    // The unbounded request is only a template. Each execution binds both its
    // WFA scope and its explicit history/scoring window before validation.
    let mut request = compiled["engine_request"].clone();
    request["workflow"]["workflow_id"] = json!(workflow);
    request["workflow"]["run_scope"] = json!("single");
    let mut options = match execution::Options::new(config, &native_config, raw, bytes) {
        Ok(options) => options,
        Err(reason) => return Ok(Err(rejected("wfa_execution_contract", reason))),
    };
    if options.retain_windows && !backtest::binance_perpetual(&request)
        && !request["simulation"]["cash_quantity_capability"].is_object()
    {
        return Ok(Err(rejected("wfa_execution_contract", "Linked windows require a native cash or perpetual account.")));
    }
    request["outputs"]["metricstracker"]["time_unit"] = json!(options.time_unit);
    request["outputs"]["metricstracker"]["risk_free_rate"] = json!(options.risk_free_rate);
    let profiles = match allocation_profiles(&mut native_config, &config["allocation_search"]) {
        Ok(profiles) => profiles,
        Err(reason) => return Ok(Err(rejected("allocation_search", reason))),
    };
    if !profiles.is_empty() {
        options.parameters = profiles.iter().map(|profile|
            std::collections::BTreeMap::from([("allocation_profile".into(), profile["id"].clone())])
        ).collect();
    }
    let mut candidates = Vec::with_capacity(options.parameters.len());
    let mut identities = std::collections::BTreeSet::new();
    for (index, params) in options.parameters.iter().enumerate() {
        checkpoint(canceled)?;
        let mut materialized = request.clone();
        if let Some(profile) = profiles.get(index) {
            let mut variant = raw.clone();
            variant["parameter_domains"] = native_config["parameter_domains"].clone();
            *target_weights(&mut variant, &config["allocation_search"]).ok_or("Missing WFA allocation target")? =
                profile["weights"].clone();
            materialized = match backtest::admit_strategy(variant, Some(&submission.repo_root)) {
                Ok(compiled) => {
                    submission.verify_compilation(&compiled)?;
                    compiled["engine_request"].clone()
                },
                Err(outcome) => return Ok(Err(outcome)),
            };
            materialized["workflow"]["workflow_id"] = request["workflow"]["workflow_id"].clone();
            materialized["outputs"]["metricstracker"] = request["outputs"]["metricstracker"].clone();
        }
        let candidate = match backtest::resolve_candidate(&materialized, params) {
            Ok(candidate) => candidate,
            Err(reason) => return Ok(Err(rejected("wfa_candidate_contract", reason))),
        };
        if !identities.insert(candidate["request_id"].as_str().unwrap().to_owned()) {
            return Ok(Err(rejected(
                "wfa_candidate_contract",
                "Duplicate candidate identity",
            )));
        }
        candidates.push(candidate);
    }
    Ok(Ok(Admitted {
        strategy: native_config,
        ingress,
        candidates,
        options,
    }))
}

fn target_weights<'a>(strategy: &'a mut Value, search: &Value) -> Option<&'a mut Value> {
    if search["target"] == "allocation" {
        return strategy["allocation"].get_mut("weights");
    }
    let index = usize::try_from(search["action_index"].as_u64()?).ok()?;
    let action = strategy["fill_model"]["actions"].get_mut(index)?;
    if action["action"] != "set_target_weights" {
        return None;
    }
    action.get_mut("weights")
}

fn allocation_profiles(strategy: &mut Value, search: &Value) -> Result<Vec<Value>, String> {
    let Some(profiles) = search["candidates"].as_array() else { return Ok(vec![]) };
    if strategy["parameter_domains"].as_object().is_none_or(|domains| !domains.is_empty()) {
        return Err("Allocation search cannot combine existing parameter domains".into());
    }
    let mut symbols: Vec<_> = strategy["universe"]["symbols"].as_array()
        .ok_or("Missing allocation universe")?.iter().filter_map(Value::as_str).map(str::to_owned).collect();
    symbols.sort();
    let matches_universe = |weights: &Value| {
        weights.as_object().is_some_and(|weights| weights.keys().eq(symbols.iter()))
    };
    if !target_weights(strategy, search).is_some_and(|weights| matches_universe(weights)) {
        return Err("Allocation search target weights must cover the universe".into());
    }
    let risk = &strategy["risk"];
    let max_gross = risk["max_gross_exposure"].as_f64().unwrap_or(1.0)
        .min(strategy["simulation"]["account"]["leverage_limit"].as_f64().unwrap_or(1.0));
    let max_positions = risk["max_positions"].as_u64().unwrap_or(symbols.len() as u64) as usize;
    let allow_short = risk["allow_short"] == true && risk["long_short"] != "long_only";
    let net = if risk["long_short"] == "market_neutral" { Some(0.0) } else { risk["target_net_exposure"].as_f64() };
    let mut vectors = Vec::new();
    for profile in profiles {
        let id = profile["id"].as_str().ok_or("Missing profile ID")?;
        if !id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
            || !id.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            || !matches_universe(&profile["weights"]) {
            return Err("Allocation search has an invalid profile ID or universe".into());
        }
        let weights: Vec<_> = profile["weights"].as_object().unwrap().values()
            .map(|value| value.as_f64().filter(|value| value.is_finite()).ok_or("Invalid profile weight"))
            .collect::<Result<_, _>>()?;
        if vectors.contains(&weights) || (weights.iter().map(|weight| weight.abs()).sum::<f64>() - max_gross) > 1e-12
            || (!allow_short && weights.iter().any(|weight| *weight < 0.0))
            || weights.iter().filter(|weight| **weight != 0.0).count() > max_positions
            || net.is_some_and(|target| (weights.iter().sum::<f64>() - target).abs() > 1e-12)
        {
            return Err("Allocation profile is duplicated or exceeds its exposure policy".into());
        }
        vectors.push(weights);
    }
    strategy["parameter_domains"] = json!({"allocation_profile":{"type":"set",
        "values":profiles.iter().map(|profile| &profile["id"]).collect::<Vec<_>>()}});
    Ok(profiles.clone())
}

fn checkpoint(canceled: &dyn Fn() -> bool) -> Result<(), String> {
    if canceled() {
        Err("WFA canceled".into())
    } else {
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests;
