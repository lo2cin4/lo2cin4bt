use std::collections::{HashMap, HashSet};
use std::path::Path;

use chrono::{Local, SecondsFormat};
use serde_json::{json, Value};

use super::filesystem::{file_generation, safe_directory};
use super::result_reads::{candidate_id, Source};

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum View {
    Default { include_benchmark: bool, full: bool },
    Preview,
}

impl View {
    pub(super) fn parse(params: &HashMap<String, String>) -> Option<Self> {
        let include_benchmark = match params
            .get("include_benchmark")
            .map(|v| v.to_ascii_lowercase())
            .as_deref()
        {
            None | Some("1" | "true" | "on" | "yes" | "t" | "y") => true,
            Some("0" | "false" | "off" | "no" | "f" | "n") => false,
            _ => return None,
        };
        let full = match params.get("projection").map(String::as_str) {
            None | Some("full") => true,
            Some("basic") => false,
            _ => return None,
        };
        Some(Self::Default {
            include_benchmark,
            full,
        })
    }
}

pub(super) fn valid_preview(body: &[u8]) -> bool {
    super::decode(body)
        .and_then(|value| {
            let object = value.as_object()?;
            Some(["ranking", "acceptance"].iter().all(|key| {
                object
                    .get(*key)
                    .is_none_or(|v| v.is_null() || v.is_object())
            }))
        })
        .unwrap_or(false)
}

pub(super) fn portfolio(source: &mut Source<'_>, candidate: &str) -> Option<Value> {
    if !source.has_candidate(candidate) {
        return None;
    }
    let metrics = source.metrics()?;
    let selected = if let Some(runs) = metrics["portfolio"].get("runs") {
        runs.as_array()?.iter().find(|item| item["summary"]["backtest_id"] == candidate)?.clone()
    } else {
        if metrics["artifact_type"] != "multi_asset_portfolio_matrix_bundle" {
            return None;
        }
        let row = metrics["rows"].as_array()?.iter().find(|row| row["backtest_id"] == candidate)?;
        super::backtests::portfolio(source, candidate, row)?
    };
    Some(json!({
        "schema_version": "metrics_portfolio_run.v1",
        "contract_id": "lo2cin4bt.metrics_portfolio_run.v1",
        "run_id": source.run,
        "portfolio_run": selected,
    }))
}

pub(super) fn committed_matrix(source: &mut Source<'_>, repo: &Path, view: View) -> Option<Value> {
    if !matches!(view, View::Default { .. }) {
        return None;
    }
    let workspace = repo.join("workspace");
    let wfa = workspace.join("wfa");
    safe_directory(&workspace)?;
    match wfa.symlink_metadata() {
        Ok(_) => safe_directory(&wfa)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return None,
    }
    if file_generation(&wfa.join("parameter-review-templates.json")) != Some(None) {
        return None;
    }
    let payload = source.artifact(&source.chart("parameter_matrix_payload.json"))?;
    verified_matrix_payload(source, payload)
}

pub(super) fn saved_cash_matrix(source: &mut Source<'_>) -> Option<Value> {
    let path = source.unique_artifact_path("parameter_matrix_complete_projection.v1")?;
    let mut projection = source.artifact(&path)?;
    if projection["schema_version"] != "parameter_matrix_complete_projection.v1"
        || projection["run_id"] != source.run
        || projection["payload"]["result_type"] != "cash_spot"
    {
        return None;
    }
    let canonical = source.canonical()?;
    if canonical["artifact_type"] != "cash_spot_bundle"
        || canonical["validation"]["status"] != "valid"
        || canonical["candidate_count"].as_u64()? != source.package().candidate_count as u64
        || projection["payload"]["rows"].as_array()?.len() != source.package().candidate_count
    {
        return None;
    }
    verified_matrix_payload(source, projection["payload"].take())
}

fn verified_matrix_payload(source: &Source<'_>, payload: Value) -> Option<Value> {
    if payload["schema_version"] != "3.8"
        || payload["contract_id"] != "lo2cin4bt-app-parameter-heatmap-payload-v2"
        || payload["run_id"] != source.run
    {
        return None;
    }
    let mut ids = HashSet::new();
    for row in payload["rows"].as_array()? {
        let id = row["backtest_id"].as_str()?;
        if !source.has_candidate(id) || !ids.insert(id) {
            return None;
        }
    }
    Some(payload)
}

// A fixed run has no candidates to rank.
pub(super) fn fixed_matrix(source: &mut Source<'_>, repo: &Path, view: View) -> Option<Value> {
    let workspace = repo.join("workspace");
    let wfa = workspace.join("wfa");
    let template = wfa.join("parameter-review-templates.json");
    safe_directory(&workspace)?;
    match wfa.symlink_metadata() {
        Ok(_) => safe_directory(&wfa)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return None,
    }
    if file_generation(&template) != Some(None) {
        return None;
    }
    if source.has_matrix_summary() {
        let registry = repo.join("outputs/app/run_registry").join(format!("{}.json", source.run));
        if source.package().workflow != "single_backtest"
            || source.sole_candidate().is_none()
            || source.optional_json(&registry)??["execution_backend"] != "rust_cash_ledger"
        {
            return None;
        }
    }
    if matches!(view, View::Default { full: true, .. })
        && source
            .optional_json(&source.snapshot("cash_matrix_validation.json"))?
            .is_some()
    {
        return None;
    }
    let metrics = source.metrics()?;
    let rows = metrics["rows"].as_array()?;
    if rows.is_empty() {
        return None;
    }
    let reason = if let Some(plan) =
        source.optional_json(&source.snapshot("execution_plan.json"))?
    {
        if !plan["param_axes"].as_array()?.is_empty() {
            return None;
        }
        let index = source.optional_json(&source.snapshot("backtest_result_index.json"))??;
        let index_rows = index["backtests"].as_array()?;
        let mut axes = HashSet::new();
        for row in rows {
            let id = row["backtest_id"].as_str()?;
            if candidate_id(id).as_deref() != Some(id) || !source.has_candidate(id) {
                return None;
            }
            let indexed = index_rows
                .iter()
                .rev()
                .find(|row| row["backtest_id"] == id)?;
            if indexed["strategy_id"] != id {
                return None;
            }
            if let Some(parameters) = indexed["semantic_combo"].as_object() {
                axes.extend(
                    parameters
                        .iter()
                        .filter(|(_, value)| !value.is_null())
                        .map(|(key, _)| key),
                );
            }
        }
        if axes.len() >= 2 {
            return None;
        }
        "This run does not expose enough varied semantic parameters for Parameter Research. Open the Backtests tab to review the fixed strategy result."
    } else {
        "No parameter domain is available for this run. Parameter Research only applies to runs with at least two varied parameters."
    };
    let strategy = &metrics["strategy_summary"];
    strategy["asset_label"]
        .as_str()
        .filter(|label| !label.is_empty())?;
    let result_type = metrics
        .get("result_type")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or("single_asset");
    let artifact_type = metrics
        .get("artifact_type")
        .and_then(Value::as_str)
        .unwrap_or("");
    let overview = source.chart("metrics_overview_payload.json");
    let path = display_path(&overview)?;
    let mut matrix = json!({
        "schema_version": "3.8", "contract_id": "lo2cin4bt-app-parameter-heatmap-payload-v2",
        "run_id": source.run, "availability": "no_parameter_domain", "reason": reason,
        "result_type": result_type, "artifact_type": artifact_type, "rows": [],
        "source_row_count": rows.len(), "shortlist_rows": [], "cluster_summary": [], "parameter_importance": [],
        "study_summary": {"sampler": "not_applicable", "mode": "not_applicable", "objective": "",
            "n_trials": 0, "n_startup_trials": 0, "completed_trials": 0, "pruned_trials": 0, "best_robust_score": null,
            "accepted_candidate_count": 0, "cluster_count": 0, "warnings": ["no_parameter_domain"]},
        "objectives": [], "param_axes": [], "default_x_axis": "", "default_y_axis": "",
        "aggregation_modes": [], "reduction_modes": [], "axis_values": {}, "search_source_options": [],
        "default_search_source": "all_existing_results", "ml_search_status": "not_applicable",
        "selected_representative_mode": "",
        "future_live_search_config": {"label": "No parameter domain", "mode": "not_applicable", "note": reason},
        "artifact_source_refs": [path], "generated_at": Local::now().to_rfc3339_opts(SecondsFormat::Secs, false),
        "strategy_summary": strategy,
    });
    if result_type == "cash_spot"
        && matches!(
            view,
            View::Default {
                include_benchmark: false,
                ..
            }
        )
    {
        matrix["benchmark_verification"] = json!("deferred");
    }
    (file_generation(&template) == Some(None)).then_some(matrix)
}

fn display_path(path: &Path) -> Option<String> {
    let text = path.to_str()?;
    #[cfg(windows)]
    {
        if let Some(unc) = text.strip_prefix(r"\\?\UNC\") {
            return Some(format!(r"\\{unc}"));
        }
        Some(text.strip_prefix(r"\\?\").unwrap_or(text).to_owned())
    }
    #[cfg(not(windows))]
    Some(text.to_owned())
}
