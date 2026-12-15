use std::collections::{HashMap, HashSet};
use std::path::Path;

use chrono::{Local, SecondsFormat};
use serde_json::{json, Value};

use super::filesystem::{file_generation, safe_directory};
use super::result_reads::{candidate_id, Source};

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum View {
    Default { include_benchmark: bool, full: bool },
    Preview(bytes::Bytes),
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
    super::decode(body).is_some_and(|v| valid_template(&v))
}

pub(crate) fn valid_template(template: &Value) -> bool {
    template.is_object() && review(&mut json!({"rows":[]}), template).is_some()
}

pub(super) fn portfolio(source: &mut Source<'_>, candidate: &str) -> Option<Value> {
    if !source.has_candidate(candidate) {
        return None;
    }
    let metrics = source.metrics()?;
    let selected = if let Some(runs) = metrics["portfolio"].get("runs") {
        runs.as_array()?
            .iter()
            .find(|item| item["summary"]["backtest_id"] == candidate)?
            .clone()
    } else {
        if metrics["artifact_type"] != "multi_asset_portfolio_matrix_bundle" {
            return None;
        }
        let row = metrics["rows"]
            .as_array()?
            .iter()
            .find(|row| row["backtest_id"] == candidate)?;
        super::backtests::portfolio(source, candidate, row)?
    };
    Some(json!({
        "schema_version": "metrics_portfolio_run.v1",
        "contract_id": "lo2cin4bt.metrics_portfolio_run.v1",
        "run_id": source.run,
        "portfolio_run": selected,
    }))
}

pub(super) fn committed_matrix(source: &mut Source<'_>, repo: &Path, view: &View) -> Option<Value> {
    let chart = source.chart("parameter_matrix_payload.json");
    // Never fall through to a less authoritative projection after a verification failure.
    let mut payload = if source.artifact_record(&chart).is_some() {
        let payload = source.artifact(&chart)?;
        verified_matrix_payload(source, payload)?
    } else if source
        .package()
        .records
        .iter()
        .any(|r| r["artifact_type"] == "parameter_matrix_complete_projection.v1")
    {
        saved_cash_matrix(source)?
    } else {
        return fixed_matrix(source, view);
    };
    let template = match view {
        View::Preview(body) => Some(super::decode(body)?),
        View::Default { .. } => default_template(repo)?,
    };
    if let Some(template) = template {
        review(&mut payload, &template)?;
    }
    Some(payload)
}

fn default_template(repo: &Path) -> Option<Option<Value>> {
    let path = repo.join(crate::authoring::TEMPLATE_STORE);
    for dir in [repo.join("workspace"), repo.join("workspace/wfa")] {
        match dir.symlink_metadata() {
            Ok(_) => safe_directory(&dir)?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Some(None),
            Err(_) => return None,
        }
    }
    let Some(stamp) = file_generation(&path)? else {
        return Some(None);
    };
    let mut store = super::decode(&super::filesystem::read(repo, &path, stamp)?)?;
    if file_generation(&path)? != Some(stamp) {
        return None;
    }
    let name = store
        .as_object()?
        .get("default_template_name")
        .filter(|v| !v.is_null())
        .map_or(Some(""), Value::as_str)?
        .trim()
        .to_lowercase();
    if name.is_empty() {
        return Some(None);
    }
    let mut matching = store["templates"].as_array_mut()?.iter_mut().filter(|t| {
        t["name"]
            .as_str()
            .is_some_and(|n| n.trim().to_lowercase() == name)
    });
    let template = matching.next()?.take();
    matching.next().is_none().then_some(Some(template))
}

// In-sample review is a view over committed facts. A missing metric cannot satisfy a gate.
fn review(payload: &mut Value, template: &Value) -> Option<()> {
    let ranking = &template["ranking"];
    let gates = &template["acceptance"];
    let thresholds = [
        ("min_profit_factor", "profit_factor"),
        ("min_win_rate", "win_rate"),
        ("min_trade_count", "trade_count"),
        ("max_drawdown_floor", "max_drawdown"),
        ("min_oos_is_ratio", "oos_is_ratio"),
    ];
    if (!ranking.is_null() && !ranking.is_object()) || (!gates.is_null() && !gates.is_object()) {
        return None;
    }
    let mut limits = Vec::new();
    for (key, metric) in thresholds {
        if !gates[key].is_null() {
            limits.push((metric, gates[key].as_f64()?));
        }
    }
    let weights = &ranking["weights"];
    if (!weights.is_null() && !weights.is_object())
        || (!ranking["profile"].is_null() && !ranking["profile"].is_string())
        || (!ranking["sort_priority"].is_null() && !ranking["sort_priority"].is_array())
    {
        return None;
    }
    let weight = |key: &str, default: f64| {
        if weights[key].is_null() {
            Some(default)
        } else {
            weights[key].as_f64()
        }
    };
    let sharpe = weight("sharpe_weight", 1.0)?;
    let plateau = weight("plateau_weight", 0.35)?;
    let penalty = weight("drawdown_penalty_weight", 0.3)?;
    // Profiles choose the leading key, followed by the configured tiebreakers.
    let mut order = match ranking["profile"].as_str().unwrap_or("balanced") {
        "balanced" => vec![],
        "performance_first" => vec!["sharpe"],
        "drawdown_aware" => vec!["max_drawdown"],
        "stability_first" => vec!["stability_score"],
        _ => return None,
    };
    if let Some(keys) = ranking["sort_priority"]
        .as_array()
        .filter(|k| !k.is_empty())
    {
        for key in keys {
            let key = key.as_str()?;
            if !matches!(
                key,
                "robust_score"
                    | "local_plateau_score"
                    | "sharpe"
                    | "stability_score"
                    | "max_drawdown"
                    | "total_return"
                    | "profit_factor"
                    | "win_rate"
                    | "trade_count"
                    | "oos_is_ratio"
            ) {
                return None;
            }
            order.push(key);
        }
    } else {
        order.extend(["robust_score", "local_plateau_score", "sharpe"]);
    }
    if !payload["study_summary"].is_null() && !payload["study_summary"].is_object() {
        return None;
    }
    let rows = payload["rows"].as_array_mut()?;
    let mut accepted = 0;
    for row in rows.iter_mut() {
        let score = row["sharpe"].as_f64().map(|s| {
            s * sharpe + row["local_plateau_score"].as_f64().unwrap_or(0.) * plateau
                - row["max_drawdown"].as_f64().unwrap_or(0.).abs().min(1.) * penalty
        });
        row["robust_score"] = json!(score
            .filter(|s| s.is_finite())
            .map(|v| format!("{v:.4}").parse::<f64>().unwrap_or(v)));
        let passed = limits
            .iter()
            .all(|(key, floor)| row[*key].as_f64().is_some_and(|v| v >= *floor));
        row["pre_review_status"] = json!(if limits.is_empty() {
            "not_configured"
        } else if passed {
            accepted += 1;
            "pre_review_pass"
        } else {
            "pre_review_fail"
        });
        row["acceptance"] = json!(if passed { "Review" } else { "Rejected" });
        row["acceptance_reason"] = json!(if passed {
            "in_sample_only_needs_independent_validation"
        } else {
            "below_threshold"
        });
    }
    rows.sort_by(|a, b| {
        for key in &order {
            let value = |row: &Value| row[*key].as_f64().unwrap_or(f64::NEG_INFINITY);
            let cmp = value(b).total_cmp(&value(a));
            if !cmp.is_eq() {
                return cmp;
            }
        }
        a["backtest_id"].as_str().cmp(&b["backtest_id"].as_str())
    });
    for (i, row) in rows.iter_mut().enumerate() {
        row["rank"] = json!(i + 1);
        if row.get("research_rank").is_some() {
            row["research_rank"] = json!(i + 1);
        }
    }
    let best = rows
        .iter()
        .filter_map(|r| r["robust_score"].as_f64())
        .reduce(f64::max);
    let shortlist = json!(&rows[..rows.len().min(20)]);
    payload["shortlist_rows"] = shortlist;
    payload["study_summary"]["accepted_candidate_count"] = json!(accepted);
    payload["study_summary"]["best_robust_score"] = json!(best);
    payload["ranking_config"] = ranking.clone();
    payload["pre_review_acceptance_config"] = gates.clone();
    Some(())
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
    (ids.len() == source.package().candidate_count).then_some(payload)
}

// A fixed run has no candidates to rank.
fn fixed_matrix(source: &mut Source<'_>, view: &View) -> Option<Value> {
    if source.has_matrix_summary() {
        // Native single runs also commit a summary, even without a parameter domain.
        let id = source.sole_candidate()?;
        if source.package().workflow != "single_backtest" || !id.contains(":single_backtest:") {
            return None;
        }
        let canonical = source.canonical()?;
        if canonical["validation"]["status"] != "valid"
            || canonical["run_id"] != source.run
            || canonical["candidates"].as_array()?.len() != 1
            || canonical["candidates"][0]["strategy_id"] != id {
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
    Some(matrix)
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
