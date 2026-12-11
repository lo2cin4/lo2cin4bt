use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Map, Value};

use super::super::super::selected_replay::{artifact, display, write_json};
use super::charts::{ranked, Charts};
use super::checkpoint;

const RANK_PRIORITY: [&str; 3] = ["robust_score", "local_plateau_score", "sharpe"];

pub(super) fn summary_order(left: &Value, right: &Value) -> Ordering {
    for key in ["sharpe", "final_equity", "total_return", "cagr"] {
        let cmp = descending(left, right, key);
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    left["backtest_id"]
        .as_str()
        .cmp(&right["backtest_id"].as_str())
}

fn descending(left: &Value, right: &Value, key: &str) -> Ordering {
    let number = |row: &Value| row[key].as_f64().unwrap_or(f64::NEG_INFINITY);
    number(right)
        .partial_cmp(&number(left))
        .unwrap_or(Ordering::Equal)
}

fn rounded(value: f64) -> f64 {
    format!("{value:.4}").parse().unwrap_or(value)
}

fn mean(values: &[f64]) -> f64 {
    compensated(values.iter().copied()) / values.len() as f64
}

fn deviation(values: &[f64]) -> f64 {
    let center = mean(values);
    (compensated(values.iter().map(|value| (value - center).powi(2))) / values.len() as f64).sqrt()
}

fn compensated(values: impl Iterator<Item = f64>) -> f64 {
    let (sum, correction) = values.fold((0.0_f64, 0.0), |(sum, correction), value| {
        let total = sum + value;
        let error = if sum.abs() >= value.abs() {
            (sum - total) + value
        } else {
            (value - total) + sum
        };
        (total, correction + error)
    });
    sum + correction
}

pub(super) fn interval_metrics(rows: &Value) -> Map<String, Value> {
    let rows = rows.as_array().map_or(&[][..], Vec::as_slice);
    let returns: Vec<_> = rows
        .windows(2)
        .filter_map(|pair| {
            let [begin, end] = pair else { unreachable!() };
            if begin["time"].is_null() || end["time"].is_null() {
                return None;
            }
            let base = begin["equity_value"].as_f64()?;
            let next = end["equity_value"].as_f64()?;
            (base != 0.0).then(|| next / base - 1.0)
        })
        .collect();
    let wins = returns.iter().copied().filter(|value| *value > 0.0);
    let losses = returns.iter().copied().filter(|value| *value < 0.0);
    let profit = compensated(wins.clone());
    let loss = compensated(losses);
    [
        ("trade_count".to_owned(), json!(returns.len())),
        (
            "trade_outcome_basis".to_owned(),
            json!("portfolio_value_intervals"),
        ),
        (
            "win_rate".to_owned(),
            json!((!returns.is_empty()).then(|| wins.count() as f64 / returns.len() as f64)),
        ),
        (
            "profit_factor".to_owned(),
            json!((loss < 0.0).then(|| profit / -loss)),
        ),
    ]
    .into_iter()
    .collect()
}

fn plateau_score(center: f64, neighbors: &[f64]) -> f64 {
    if neighbors.is_empty() {
        return 0.0;
    }
    let threshold = if center >= 0.0 { center * 0.9 } else { center };
    let support = neighbors
        .iter()
        .filter(|score| **score >= threshold)
        .count() as f64
        / neighbors.len() as f64;
    let stability = (1.0 - deviation(neighbors) / center.abs().max(1.0)).max(0.0);
    rounded(support * 0.6 + stability * 0.4)
}

struct Cell {
    x: Value,
    y: Value,
    rows: Vec<usize>,
    sharpe: Vec<f64>,
}

fn coordinate_number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.trim().parse().ok())
        .or_else(|| value.as_bool().map(|value| f64::from(u8::from(value))))
}

fn research(rows: &mut [Value], x: &str, y: &str, use_research_rank: bool) -> (Value, Option<f64>) {
    let mut lookup = BTreeMap::new();
    let mut cells = Vec::<Cell>::new();
    let rank_key = if use_research_rank { "rank" } else { "research_rank" };
    for (index, row) in rows.iter_mut().enumerate() {
        let (Some(sharpe), Some(_)) = (row["sharpe"].as_f64(), row["max_drawdown"].as_f64()) else {
            for key in [
                rank_key,
                "local_plateau_score",
                "robust_score",
                "stability_score",
                "acceptance",
            ] {
                row[key] = Value::Null;
            }
            row["scoring_status"] = json!("unavailable");
            row["acceptance_reason"] = json!("required_scoring_metrics_unavailable");
            continue;
        };
        let x = &row["params"][x];
        let y = &row["params"][y];
        let key = (x.to_string(), y.to_string());
        let cell_index = *lookup.entry(key).or_insert_with(|| {
            cells.push(Cell {
                x: x.clone(),
                y: y.clone(),
                rows: Vec::new(),
                sharpe: Vec::new(),
            });
            cells.len() - 1
        });
        cells[cell_index].rows.push(index);
        cells[cell_index].sharpe.push(sharpe);
    }
    let mut top = Vec::new();
    let score: Vec<_> = cells.iter().map(|cell| mean(&cell.sharpe)).collect();
    for (index, cell) in cells.iter().enumerate() {
        let neighbors: Vec<_> = cells
            .iter()
            .enumerate()
            .filter_map(|(other_index, other)| {
                let dx = (coordinate_number(&cell.x)? - coordinate_number(&other.x)?).abs();
                let dy = (coordinate_number(&cell.y)? - coordinate_number(&other.y)?).abs();
                (dx <= 20.0 && dy <= 20.0 && (dx > 1e-9 || dy > 1e-9)).then_some(score[other_index])
            })
            .collect();
        let plateau = plateau_score(score[index], &neighbors);
        top.push(
            json!({"x":cell.x,"y":cell.y,"score":score[index],"sample_count":cell.rows.len(),
            "plateau_score":plateau}),
        );
        for &index in &cell.rows {
            let row = &mut rows[index];
            let drawdown = row["max_drawdown"].as_f64().unwrap().abs().min(1.0);
            let mut components = vec![(plateau, 0.45), (1.0 - drawdown, 0.2)];
            if let Some(exposure) = row["exposure_time"].as_f64() {
                let ratio = if exposure <= 1.0 {
                    exposure
                } else {
                    exposure / 100.0
                };
                components.push((ratio.clamp(0.0, 1.0), 0.2));
            }
            if let Some(trades) = row["trade_count"].as_f64() {
                components.push(((trades / 30.0).clamp(0.0, 1.0), 0.15));
            }
            let stability = compensated(components.iter().map(|(value, weight)| value * weight))
                / compensated(components.iter().map(|(_, weight)| *weight));
            row["local_plateau_score"] = json!(plateau);
            row["robust_score"] = json!(rounded(
                row["sharpe"].as_f64().unwrap() + plateau * 0.35 - drawdown * 0.3
            ));
            row["stability_score"] = json!(rounded(stability));
            row["metric_basis"] = json!("in_sample");
            row["acceptance"] = json!("Review");
            row["acceptance_reason"] = json!("in_sample_only_needs_independent_validation");
            row["pre_review_status"] = json!("not_configured");
            row["acceptance_basis"] = json!("in_sample_pre_review_not_independent_validation");
        }
    }
    top.sort_by(|left, right| descending(left, right, "score"));
    top.truncate(12);
    let rank_order = |left: &Value, right: &Value| {
        RANK_PRIORITY
            .into_iter()
            .map(|key| descending(left, right, key))
            .find(|cmp| *cmp != Ordering::Equal)
            .unwrap_or(Ordering::Equal)
    };
    let mut order: Vec<_> = (0..rows.len())
        .filter(|&index| rows[index]["robust_score"].is_number())
        .collect();
    order.sort_by(|&left, &right| rank_order(&rows[left], &rows[right]));
    for (index, &row) in order.iter().enumerate() {
        rows[row][rank_key] = json!(index + 1);
    }
    let best = order
        .first()
        .and_then(|&index| rows[index]["robust_score"].as_f64());
    if use_research_rank {
        rows.sort_by(rank_order);
    }
    (
        json!({"default_x_axis":x,"default_y_axis":y,"top_cells":top}),
        best,
    )
}

pub(super) fn publish(
    charts: &mut Charts<'_>,
    summary: &Value,
    rows: &[Value],
) -> Result<(), String> {
    checkpoint(charts.canceled)?;
    let mut ordered = ranked(rows, "sharpe");
    let unranked = rows.iter().filter(|row| !row["sharpe"].is_number());
    ordered.extend(unranked);
    let mut axes = BTreeMap::<String, Vec<Value>>::new();
    let mut ranked_rows = Vec::with_capacity(rows.len());
    for (position, source) in ordered.into_iter().enumerate() {
        let mut row = (*source).clone();
        row["rank"] = json!(position + 1);
        row["strategy_display_label"] = row["label"].clone();
        row["params"] = row["semantic_combo"].clone();
        let params = row["semantic_combo"]
            .as_object()
            .ok_or("Missing candidate parameters")?;
        for (name, value) in params {
            let values = axes.entry(name.clone()).or_default();
            if !values.contains(value) {
                values.push(value.clone());
            }
        }
        ranked_rows.push(row);
    }
    for values in axes.values_mut() {
        values.sort_by(|left, right| match (left.as_f64(), right.as_f64()) {
            (Some(a), Some(b)) => a.total_cmp(&b),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => left.to_string().cmp(&right.to_string()),
        });
    }
    let varied: Vec<_> = axes
        .iter()
        .filter(|(_, values)| values.len() > 1)
        .map(|(key, _)| key)
        .collect();
    let heatmap = varied.len() >= 2;
    let first = axes.keys().next().map_or("", String::as_str);
    let second = axes.keys().nth(1).map_or(first, String::as_str);
    let cash = rows.first().is_some_and(|row| row["result_type"] == "cash_spot");
    let (plateau, best) = if cash && rows.len() == 1 {
        (Value::Null, None)
    } else {
        research(&mut ranked_rows, first, second, heatmap && !cash)
    };
    let objectives: Vec<_> = [
        "sharpe",
        "sortino",
        "calmar",
        "total_return",
        "cagr",
        "max_drawdown",
        "robust_score",
        "local_plateau_score",
    ]
    .into_iter()
    .filter(|metric| ranked_rows.iter().any(|row| row[metric].is_number()))
    .collect();
    let counts: BTreeMap<_, _> = ["domain_count", "selected_count", "executed_count"]
        .into_iter()
        .filter_map(|key| summary.get(key).map(|value| (key, value)))
        .collect();
    let count = rows.len();
    let keys: BTreeSet<_> = axes.keys().collect();
    let perpetual = rows.first().is_some_and(|row| row["result_type"] == "usdt_perpetual");
    let path = charts.chart.join("parameter_matrix_payload.json");
    let payload = json!({
        "schema_version":"3.8","contract_id":"lo2cin4bt-app-parameter-heatmap-payload-v2",
        "run_id":charts.run,"availability":if heatmap {"available"} else {"table_only_single_axis"},
        "reason":if heatmap {"Saved candidate metrics projected over observed parameter values."}
            else {"Fewer than two observed parameter axes vary; retained candidates are shown as a table."},
        "result_type":if perpetual {"usdt_perpetual"} else if cash {"cash_spot"} else {"portfolio"},
        "artifact_type":if perpetual {"perpetual_backtest_bundle"} else if cash {"cash_spot_bundle"} else {"multi_asset_portfolio_matrix_bundle"},
        "rows":ranked_rows,"source_row_count":count,"shortlist_rows":ranked_rows[..count.min(20)],
        "cluster_summary":[],"parameter_importance":[],
        "study_summary":{"sampler":"post_run_review","mode":if heatmap {"selected_native_summary"} else {"single_axis_parameter_review"},
            "objective":"sharpe","n_trials":count,"n_startup_trials":0,"completed_trials":count,"pruned_trials":0,
            "best_robust_score":best,"accepted_candidate_count":0,"cluster_count":0,
            "warnings":if heatmap {json!(["study_summary_derived_from_existing_results"])}
                else {json!(["single_axis_table_only","study_summary_derived_from_existing_results"])}},
        "objectives":objectives,"param_axes":keys,"axis_values":axes,
        "default_x_axis":varied.first().copied().or_else(|| keys.first().copied()).map_or("", String::as_str),
        "default_y_axis":varied.get(1).map_or("", |axis| axis.as_str()),
        "aggregation_modes":if heatmap {json!(["mean","median","best","worst"])} else {json!(["ranked_table"])},
        "reduction_modes":if heatmap {json!(["fixed"])} else {json!([])},
        "search_source_options":if heatmap {json!([{"id":"all_existing_results","label":"All completed results"}])} else {json!([])},
        "default_search_source":"all_existing_results","ml_search_status":"not_applicable",
        "selected_representative_mode":if heatmap {"fixed"} else {"ranked_table"},
        "future_live_search_config":{"label":"Saved parameter review","source_filename":"portfolio metrics artifacts",
            "mode":"post_run_review","note":"Descriptive in-sample research over saved candidates only; no optimizer or independent validation executed."},
        "artifact_source_refs":[display(&charts.snapshot.join("portfolio_matrix_summary.json"))],
        "research_projection_version":"saved_candidate_research.v1","plateau_summary":plateau,
        "ranking_config":{"weights":{"sharpe_weight":1.0,"plateau_weight":0.35,"drawdown_penalty_weight":0.3},
            "sort_priority":RANK_PRIORITY,"profile":"balanced"},
        "pre_review_acceptance_config":{"min_oos_is_ratio":null},
        "execution_counts":counts,"shared_artifact_metadata":summary["shared_artifact_metadata"],"generated_at":charts.now
    });
    write_json(&path, &payload)?;
    charts.records.push(artifact(
        charts.app,
        &path,
        "parameter_matrix_payload_json",
        None,
        charts.canceled,
    )?);
    Ok(())
}
