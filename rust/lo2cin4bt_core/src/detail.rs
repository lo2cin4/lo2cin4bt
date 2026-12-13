#[cfg(test)]
use crate::arrow_table::{df, write_parquet as write_arrow_parquet};
use crate::bar_aggregation::parse_canonical_date;
use crate::candidate_identity::parse_candidate_id;
use crate::computed_fields::returns::{excess_return, period_return_series, simple_return};
use crate::statistics::{correlation, lower_tail_mean, quantile, standardized_moment};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

pub const BACKTEST_DETAIL_SCHEMA_VERSION: &str = "backtest_detail_bundle.v3";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BacktestDetailProjectionInput {
    pub run_id: String,
    pub backtest_id: String,
    pub label: String,
    pub asset: String,
    pub time: Vec<String>,
    pub session_labels: Vec<String>,
    pub open: Vec<f64>,
    pub high: Vec<f64>,
    pub low: Vec<f64>,
    pub close: Vec<f64>,
    pub equity: Vec<f64>,
    #[serde(default)]
    pub benchmark_equity: Vec<f64>,
    #[serde(default)]
    pub trade_action: Vec<i64>,
    #[serde(default)]
    pub result_type: String,
    #[serde(default)]
    pub portfolio_returns: Vec<f64>,
    #[serde(default)]
    pub turnover: Vec<f64>,
    #[serde(default)]
    pub trade_cost: Vec<f64>,
    #[serde(default)]
    pub gross_exposure: Vec<f64>,
    #[serde(default)]
    pub selected_count: Vec<f64>,
    /// Asset attribution has its own session axis; never broadcast it to bars.
    #[serde(default)]
    pub asset_session_labels: Vec<String>,
    #[serde(default)]
    pub contribution_series: BTreeMap<String, Vec<f64>>,
    #[serde(default)]
    pub weight_series: BTreeMap<String, Vec<f64>>,
    #[serde(default)]
    pub holding_rows: Vec<BTreeMap<String, Value>>,
    #[serde(default)]
    pub rebalance_rows: Vec<BTreeMap<String, Value>>,
    #[serde(default)]
    pub allocation_change_rows: Vec<BTreeMap<String, Value>>,
    #[serde(default)]
    pub strategy_summary: BTreeMap<String, Value>,
    #[serde(default)]
    pub parameter_summary: BTreeMap<String, Value>,
    #[serde(default)]
    pub semantic_fields: Vec<Value>,
    #[serde(default)]
    pub data_quality: BTreeMap<String, Value>,
    #[serde(default)]
    pub risk_gate_rows: Vec<BTreeMap<String, Value>>,
    #[serde(default)]
    pub risk_gate_summary: BTreeMap<String, Value>,
    #[serde(default)]
    pub ohlc_by_asset: BTreeMap<String, Vec<OhlcPoint>>,
    #[serde(default)]
    pub benchmark_label: String,
    #[serde(default)]
    pub metrics_matrix: BTreeMap<String, Value>,
    pub source_hashes: Vec<String>,
    pub artifact_source_refs: Vec<String>,
    pub generated_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct DetailPoint {
    pub time: String,
    pub value: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DrawdownPoint {
    pub time: String,
    pub drawdown: f64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OhlcPoint {
    pub time: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TradeMarker {
    pub time: String,
    pub price: f64,
    pub action: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ClosedTradeRow {
    pub rank: usize,
    pub asset: String,
    pub side: String,
    pub entry_time: String,
    pub exit_time: String,
    pub entry_price: f64,
    pub exit_price: f64,
    pub trade_return: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TradeOutcomeSummary {
    pub available: bool,
    pub closed_trade_count: usize,
    pub profitable_trade_count: usize,
    pub losing_trade_count: usize,
    pub breakeven_trade_count: usize,
    pub average_win: Option<f64>,
    pub average_loss: Option<f64>,
    pub profit_factor: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BacktestDetailBundle {
    pub schema_version: String,
    pub projection_revision: String,
    pub contract_id: String,
    pub run_id: String,
    pub backtest_id: String,
    pub label: String,
    pub result_type: String,
    pub date_range_start: String,
    pub date_range_end: String,
    pub ohlc: Vec<OhlcPoint>,
    pub buy_markers: Vec<TradeMarker>,
    pub sell_markers: Vec<TradeMarker>,
    pub equity_series: Vec<DetailPoint>,
    pub benchmark_series: Vec<DetailPoint>,
    pub metrics_matrix: BTreeMap<String, Value>,
    pub monthly_return_rows: Vec<Value>,
    pub yearly_return_rows: Vec<Value>,
    pub drawdown_series: Vec<DrawdownPoint>,
    pub turnover_distribution: Vec<Value>,
    pub turnover_summary: BTreeMap<String, Value>,
    pub holding_rows: Vec<BTreeMap<String, Value>>,
    pub rebalance_rows: Vec<BTreeMap<String, Value>>,
    pub allocation_change_rows: Vec<BTreeMap<String, Value>>,
    pub asset_contribution_rows: Vec<Value>,
    pub asset_contribution_summary: BTreeMap<String, Value>,
    pub portfolio_visual_availability: BTreeMap<String, Value>,
    pub strategy_summary: BTreeMap<String, Value>,
    pub data_quality: BTreeMap<String, Value>,
    pub risk_gate_rows: Vec<BTreeMap<String, Value>>,
    pub risk_gate_summary: BTreeMap<String, Value>,
    pub ohlc_by_asset: BTreeMap<String, Vec<OhlcPoint>>,
    pub benchmark_label: String,
    pub trade_rows: Vec<ClosedTradeRow>,
    pub closed_trade_rows: Vec<ClosedTradeRow>,
    pub trade_outcome_summary: TradeOutcomeSummary,
    pub risk_diagnostics: BTreeMap<String, Value>,
    pub parameter_summary: BTreeMap<String, Value>,
    pub semantic_fields: Vec<Value>,
    pub source_hashes: Vec<String>,
    pub artifact_source_refs: Vec<String>,
    pub generated_at: String,
}

#[derive(Debug, Error, PartialEq)]
pub enum BacktestDetailProjectionError {
    #[error("detail projection requires run, backtest, label, asset and rows")]
    MissingInput,
    #[error("detail projection arrays must have equal lengths")]
    InvalidLength,
    #[error("portfolio detail requires matching weight and contribution assets")]
    InvalidPortfolioSeries,
    #[error("detail projection values must be finite and OHLC-consistent")]
    InvalidValue,
    #[error("detail projection requires valid source hashes and artifact refs")]
    InvalidSource,
    #[error("detail projection requires complete allocation-change ledger rows")]
    InvalidAllocationChangeLedger,
    #[error("detail projection requires canonical YYYY-MM-DD session labels")]
    InvalidSessionLabel,
    #[error("detail projection requires a canonical Backtest_id: {0}")]
    InvalidBacktestId(String),
}

pub fn project_backtest_detail_bundle(
    input: BacktestDetailProjectionInput,
) -> Result<BacktestDetailBundle, BacktestDetailProjectionError> {
    project_detail_with_curve_limit(input, None)
}

fn project_detail_with_curve_limit(
    input: BacktestDetailProjectionInput,
    curve_limit: Option<usize>,
) -> Result<BacktestDetailBundle, BacktestDetailProjectionError> {
    let row_count = input.time.len();
    if input.run_id.trim().is_empty()
        || input.label.trim().is_empty()
        || input.asset.trim().is_empty()
        || row_count == 0
    {
        return Err(BacktestDetailProjectionError::MissingInput);
    }
    parse_candidate_id(&input.backtest_id)
        .map_err(BacktestDetailProjectionError::InvalidBacktestId)?;
    let required_lengths = [
        input.open.len(),
        input.high.len(),
        input.low.len(),
        input.close.len(),
        input.equity.len(),
        input.session_labels.len(),
    ];
    if required_lengths.iter().any(|length| *length != row_count)
        || (!input.benchmark_equity.is_empty() && input.benchmark_equity.len() != row_count)
        || (!input.trade_action.is_empty() && input.trade_action.len() != row_count)
        || optional_series_have_invalid_length(&input, row_count)
    {
        return Err(BacktestDetailProjectionError::InvalidLength);
    }
    if !portfolio_series_assets_match(&input.contribution_series, &input.weight_series) {
        return Err(BacktestDetailProjectionError::InvalidPortfolioSeries);
    }
    if input
        .open
        .iter()
        .chain(input.high.iter())
        .chain(input.low.iter())
        .chain(input.close.iter())
        .chain(input.equity.iter())
        .chain(input.benchmark_equity.iter())
        .chain(input.portfolio_returns.iter())
        .chain(input.turnover.iter())
        .chain(input.trade_cost.iter())
        .chain(input.gross_exposure.iter())
        .chain(input.selected_count.iter())
        .chain(input.contribution_series.values().flatten())
        .chain(input.weight_series.values().flatten())
        .any(|value| !value.is_finite())
        || input.close.iter().any(|value| *value <= 0.0)
        || input.equity.iter().any(|value| *value <= 0.0)
        || (0..row_count).any(|index| {
            input.high[index] < input.open[index].max(input.close[index])
                || input.low[index] > input.open[index].min(input.close[index])
                || input.high[index] < input.low[index]
        })
    {
        return Err(BacktestDetailProjectionError::InvalidValue);
    }
    if input.source_hashes.is_empty()
        || input
            .source_hashes
            .iter()
            .any(|value| value.len() != 64 || !value.chars().all(|item| item.is_ascii_hexdigit()))
        || input.artifact_source_refs.is_empty()
    {
        return Err(BacktestDetailProjectionError::InvalidSource);
    }

    let session_indices = session_close_indices(&input.session_labels)?;
    let session_labels: Vec<String> = session_indices
        .iter()
        .map(|&i| input.session_labels[i].clone())
        .collect();
    let session_equity: Vec<f64> = session_indices.iter().map(|&i| input.equity[i]).collect();
    let session_benchmark: Vec<f64> = if input.benchmark_equity.is_empty() {
        vec![]
    } else {
        session_indices
            .iter()
            .map(|&i| input.benchmark_equity[i])
            .collect()
    };
    let session_returns = period_return_series(&session_equity)
        .map_err(|_| BacktestDetailProjectionError::InvalidValue)?
        .simple;
    if !input.asset_session_labels.is_empty() {
        let indices = session_close_indices(&input.asset_session_labels)?;
        if indices.len() != input.asset_session_labels.len()
            || input.asset_session_labels != session_labels
        {
            return Err(BacktestDetailProjectionError::InvalidSessionLabel);
        }
    }
    if input
        .selected_count
        .iter()
        .any(|value| *value < 0.0 || value.fract() != 0.0)
    {
        return Err(BacktestDetailProjectionError::InvalidValue);
    }

    let mut buy_markers = Vec::new();
    let mut sell_markers = Vec::new();
    let mut trade_rows = Vec::new();
    let mut open_trade: Option<(String, f64)> = None;
    for index in 0..row_count {
        match input.trade_action.get(index).copied().unwrap_or_default() {
            1 => {
                buy_markers.push(TradeMarker {
                    time: input.time[index].clone(),
                    price: input.close[index],
                    action: "buy".to_string(),
                });
                open_trade = Some((input.time[index].clone(), input.close[index]));
            }
            4 => {
                sell_markers.push(TradeMarker {
                    time: input.time[index].clone(),
                    price: input.close[index],
                    action: "sell".to_string(),
                });
                if let Some((entry_time, entry_price)) = open_trade.take() {
                    trade_rows.push(ClosedTradeRow {
                        rank: trade_rows.len() + 1,
                        asset: input.asset.clone(),
                        side: "long".to_string(),
                        entry_time,
                        exit_time: input.time[index].clone(),
                        entry_price,
                        exit_price: input.close[index],
                        trade_return: simple_return(input.close[index], entry_price),
                    });
                }
            }
            _ => {}
        }
    }
    if trade_rows.is_empty() && input.result_type == "portfolio" {
        trade_rows = portfolio_episode_rows(&input);
    }
    let profitable: Vec<f64> = trade_rows
        .iter()
        .map(|row| row.trade_return)
        .filter(|value| *value > 0.0)
        .collect();
    let losing: Vec<f64> = trade_rows
        .iter()
        .map(|row| row.trade_return)
        .filter(|value| *value < 0.0)
        .collect();
    let gross_profit: f64 = profitable.iter().sum();
    let gross_loss: f64 = losing.iter().map(|value| value.abs()).sum();
    let outcome = TradeOutcomeSummary {
        available: !trade_rows.is_empty(),
        closed_trade_count: trade_rows.len(),
        profitable_trade_count: profitable.len(),
        losing_trade_count: losing.len(),
        breakeven_trade_count: trade_rows
            .iter()
            .filter(|row| row.trade_return == 0.0)
            .count(),
        average_win: mean(&profitable),
        average_loss: mean(&losing),
        profit_factor: (gross_loss > 0.0).then_some(gross_profit / gross_loss),
    };
    let curve_indices = uniform_detail_indices(row_count, curve_limit.unwrap_or(row_count));
    let ohlc = curve_indices.iter().copied()
        .map(|index| OhlcPoint {
            time: input.time[index].clone(),
            open: input.open[index],
            high: input.high[index],
            low: input.low[index],
            close: input.close[index],
        })
        .collect();
    let equity_series = curve_indices.iter().map(|&index| DetailPoint {
        time: input.time[index].clone(), value: input.equity[index],
    })
        .collect();
    let benchmark_series = curve_indices.iter().filter_map(|&index| {
        input.benchmark_equity.get(index).map(|&value| DetailPoint {
            time: input.time[index].clone(), value,
        })
    })
        .collect();
    let monthly_return_rows =
        period_return_rows(&session_labels, &session_equity, ReturnPeriod::Month)?;
    let yearly_return_rows =
        period_return_rows(&session_labels, &session_equity, ReturnPeriod::Year)?;
    let drawdown_series = drawdown_series(&input.time, &input.equity);
    let allocation_change_ledger = allocation_change_ledger(&input.allocation_change_rows)?;
    let turnover_distribution =
        turnover_distribution(&input.time, &input.turnover, &allocation_change_ledger);
    let turnover_summary = turnover_summary(
        &input.turnover,
        &input.trade_cost,
        &input.rebalance_rows,
        &allocation_change_ledger,
    )?;
    let mut asset_contribution_rows =
        asset_contribution_rows(&input.contribution_series, &input.weight_series);
    let asset_contribution_summary =
        asset_contribution_summary(&mut asset_contribution_rows, &session_equity);
    let risk_diagnostics =
        risk_diagnostics(&input.portfolio_returns, &drawdown_series, &trade_rows);
    let portfolio_visual_availability = portfolio_visual_availability(&input);
    let metrics_matrix = enriched_metrics_matrix(
        input.metrics_matrix,
        MetricsEnrichmentContext {
            returns: &session_returns,
            benchmark_equity: &session_benchmark,
            monthly_rows: &monthly_return_rows,
            drawdown: &drawdown_series,
            trades: &trade_rows,
            weights: &input.weight_series,
            holding_rows: &input.holding_rows,
            selected_count: &input.selected_count,
            session_labels: &input.session_labels,
        },
    );
    // All diagnostics and enriched metrics above consumed the complete path.
    let drawdown_series = if curve_limit.is_some() {
        select_detail_indices(drawdown_series, &curve_indices)
    } else {
        drawdown_series
    };
    let result_type = if input.result_type.trim().is_empty() {
        "single_asset".to_string()
    } else {
        input.result_type.clone()
    };

    Ok(BacktestDetailBundle {
        schema_version: BACKTEST_DETAIL_SCHEMA_VERSION.to_string(),
        projection_revision: "indexed_detail.v3".to_string(),
        contract_id: "lo2cin4bt.backtest_detail_bundle.v3".to_string(),
        run_id: input.run_id,
        backtest_id: input.backtest_id,
        label: input.label,
        result_type,
        date_range_start: input.time.first().cloned().unwrap_or_default(),
        date_range_end: input.time.last().cloned().unwrap_or_default(),
        ohlc,
        buy_markers,
        sell_markers,
        equity_series,
        benchmark_series,
        metrics_matrix,
        monthly_return_rows,
        yearly_return_rows,
        drawdown_series,
        turnover_distribution,
        turnover_summary,
        holding_rows: normalize_rows(input.holding_rows),
        rebalance_rows: normalize_rows(input.rebalance_rows),
        allocation_change_rows: normalize_rows(input.allocation_change_rows),
        asset_contribution_rows,
        asset_contribution_summary,
        portfolio_visual_availability,
        strategy_summary: input.strategy_summary,
        data_quality: input.data_quality,
        risk_gate_rows: normalize_rows(input.risk_gate_rows),
        risk_gate_summary: input.risk_gate_summary,
        ohlc_by_asset: input.ohlc_by_asset,
        benchmark_label: input.benchmark_label,
        closed_trade_rows: trade_rows.clone(),
        trade_rows,
        trade_outcome_summary: outcome,
        risk_diagnostics,
        parameter_summary: input.parameter_summary,
        semantic_fields: input.semantic_fields,
        source_hashes: input.source_hashes,
        artifact_source_refs: input.artifact_source_refs,
        generated_at: input.generated_at,
    })
}

fn uniform_detail_indices(rows: usize, limit: usize) -> Vec<usize> {
    if rows <= limit { return (0..rows).collect(); }
    (0..limit).map(|i| ((i * (rows - 1)) as f64 / (limit - 1) as f64).round_ties_even() as usize).collect()
}

fn select_detail_indices<T>(values: Vec<T>, indices: &[usize]) -> Vec<T> {
    let mut selected = indices.iter().copied().peekable();
    values.into_iter().enumerate().filter_map(|(i, value)| {
        if selected.peek() == Some(&i) { selected.next(); Some(value) } else { None }
    }).collect()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ColumnarDetailInput {
    context: BacktestDetailProjectionInput,
    columnar_source: DetailColumnarSource,
    response_budget: DetailResponseBudget,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct DetailColumnarSource {
    run_id: String,
    candidate_id: String,
    managed_root: String,
    tables: BTreeMap<String, Vec<DetailTableRef>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct DetailTableRef {
    path: String,
    content_hash: String,
    byte_count: u64,
    total_row_count: usize,
    row_count: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct DetailResponseBudget {
    curve_limit: usize,
    initial_row_limit: usize,
    #[serde(default)]
    section_page: Option<DetailSectionPage>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct DetailSectionPage { section: String, page: usize, page_size: usize }

/// The same detail operation accepts verified file references instead of JSON
/// histories. The old JSON input and its complete response remain unchanged.
pub(crate) fn project_columnar_backtest_detail(input: ColumnarDetailInput) -> Result<Value, String> {
    project_columnar_detail(input, false)
}

pub(crate) fn project_columnar_backtest_detail_for_storage(input: ColumnarDetailInput) -> Result<Value, String> {
    project_columnar_detail(input, true)
}

fn project_columnar_detail(input: ColumnarDetailInput, retain_sections: bool) -> Result<Value, String> {
    let ColumnarDetailInput { mut context, columnar_source: source, response_budget: budget } = input;
    if source.run_id != context.run_id || source.candidate_id != context.backtest_id
        || context.result_type != "portfolio" || budget.curve_limit != 2000
        || budget.initial_row_limit != 50 || !context.time.is_empty()
        || !context.session_labels.is_empty() || !context.equity.is_empty()
    { return Err("columnar detail identity or response budget is invalid".into()); }
    if budget.section_page.as_ref().is_some_and(|p| p.page == 0 || p.page_size == 0 || p.page_size > 500) {
        return Err("columnar detail section page is invalid".into());
    }
    let root = verified_detail_root(&source.managed_root)?;
    // Numeric histories are sourced exclusively from the verified tables.
    context.portfolio_returns.clear(); context.turnover.clear(); context.trade_cost.clear();
    context.gross_exposure.clear(); context.selected_count.clear();
    let mut read_counts = BTreeMap::new();
    let execution_refs = source.tables.get("execution_equity_curve");
    let curve_name = if execution_refs.is_some_and(|refs| refs.iter().map(|r| r.row_count).sum::<usize>() > 0) {
        "execution_equity_curve"
    } else { "equity_curve" };
    if curve_name == "equity_curve" {
        if let Some(refs) = execution_refs {
            // An empty execution role is still verified and actually counted;
            // it is not silently omitted from the complete source receipt.
            let count = visit_detail_table(&root, &source.candidate_id, refs, true, |_, _| Ok(()))?;
            read_counts.insert("execution_equity_curve".into(), count);
        }
    }
    let curve_refs = source.tables.get(curve_name).ok_or("columnar detail has no equity source")?;
    let rows = visit_detail_table(&root, &source.candidate_id, curve_refs, true, |batch, row| {
        context.time.push(detail_text(batch, "Time", row)?);
        context.session_labels.push(if batch.schema().index_of("Session_label").is_ok() {
            detail_text(batch, "Session_label", row)?
        } else { context.time.last().unwrap().clone() });
        context.equity.push(detail_number(batch, "Equity_value", row)?);
        for (column, values) in [
            ("Portfolio_return", &mut context.portfolio_returns),
            ("Turnover", &mut context.turnover), ("Trade_cost", &mut context.trade_cost),
            ("Gross_exposure", &mut context.gross_exposure), ("Selected_count", &mut context.selected_count),
        ] { if batch.schema().index_of(column).is_ok() { values.push(detail_number(batch, column, row)?); } }
        Ok(())
    })?;
    read_counts.insert(curve_name.to_string(), rows);
    if rows == 0 { return Err("selected candidate has no persisted equity curve".into()); }
    context.open = context.equity.clone(); context.high = context.equity.clone();
    context.low = context.equity.clone(); context.close = context.equity.clone();
    context.benchmark_equity.clear(); context.trade_action.clear();
    context.contribution_series.clear(); context.weight_series.clear(); context.asset_session_labels.clear();
    let session_refs = source.tables.get("equity_curve").ok_or("columnar detail has no session source")?;
    let session_rows = visit_detail_table(&root, &source.candidate_id, session_refs, true, |batch, row| {
        context.asset_session_labels.push(detail_text(batch, "Session_label", row)?);
        for field in batch.schema().fields() {
            let (prefix, values) = if field.name().starts_with("Contribution_") {
                ("Contribution_", &mut context.contribution_series)
            } else if field.name().starts_with("Weight_") {
                ("Weight_", &mut context.weight_series)
            } else { continue; };
            // Only the sparse weight account defines a null holding as flat.
            // Contributions, prices and other account models stay fail-closed.
            let value = if prefix == "Weight_"
                && context.strategy_summary.get("account_model").and_then(Value::as_str)
                    == Some("portfolio_weights_v1")
                && batch.column_by_name(field.name()).is_some_and(|array| array.is_null(row))
            {
                0.0
            } else {
                detail_number(batch, field.name(), row)?
            };
            values.entry(field.name().trim_start_matches(prefix).to_string()).or_default()
                .push(value);
        }
        Ok(())
    })?;
    read_counts.insert("equity_curve".into(), session_rows);
    for (role, target) in [
        ("holdings", &mut context.holding_rows), ("rebalance_audit", &mut context.rebalance_rows),
        ("rebalance_trades", &mut context.allocation_change_rows), ("risk_gate_events", &mut context.risk_gate_rows),
    ] {
        target.clear();
        let refs = source.tables.get(role).ok_or_else(|| format!("columnar detail table is missing: {role}"))?;
        let rows = visit_detail_table(&root, &source.candidate_id, refs, false, |batch, row| {
            let mut record = BTreeMap::new();
            for (i, field) in batch.schema().fields().iter().enumerate() {
                record.insert(field.name().clone(), detail_arrow_value(batch.column(i).as_ref(), row)?);
            }
            target.push(record); Ok(())
        })?;
        read_counts.insert(role.to_string(), rows);
    }
    context.risk_gate_summary.insert("event_count".into(), serde_json::json!(context.risk_gate_rows.len()));
    context.risk_gate_summary.insert("enabled".into(), serde_json::json!(!context.risk_gate_rows.is_empty()));
    let attribution_assets = context.contribution_series.keys().cloned().collect::<Vec<_>>();
    let limit = (!retain_sections).then_some(budget.curve_limit);
    let mut bundle = project_detail_with_curve_limit(context, limit).map_err(|e| e.to_string())?;
    let mut section_counts = BTreeMap::from([
        ("ohlc".to_string(), rows), ("equity_series".to_string(), rows),
        ("drawdown_series".to_string(), rows), ("benchmark_series".to_string(), bundle.benchmark_series.len()),
    ]);
    let allocation_timeline = bounded_allocation_timeline(&bundle.holding_rows)?;
    macro_rules! bound_rows { ($($field:ident),+) => { $(
        section_counts.insert(stringify!($field).to_string(), bundle.$field.len());
        if !retain_sections {
            bundle.$field = bounded_detail_rows(bundle.$field, stringify!($field), &budget)?;
        }
    )+ }; }
    bound_rows!(holding_rows, rebalance_rows, allocation_change_rows, risk_gate_rows, trade_rows, closed_trade_rows);
    let mut result = serde_json::to_value(bundle).map_err(|e| e.to_string())?;
    result["allocation_timeline"] = allocation_timeline;
    result["data_quality"]["source_table_counts"] = serde_json::to_value(&read_counts).unwrap();
    result["projection_read_counts"] = serde_json::to_value(&read_counts).unwrap();
    result["projection_section_counts"] = serde_json::to_value(&section_counts).unwrap();
    result["projection_attribution_assets"] = serde_json::json!(attribution_assets);
    if let Some(page) = budget.section_page {
        result["projection_section_page"] = serde_json::json!({"section":page.section,"page":page.page,"page_size":page.page_size});
    }
    Ok(result)
}

fn bounded_detail_rows<T>(values: Vec<T>, section: &str, budget: &DetailResponseBudget) -> Result<Vec<T>, String> {
    let (start, count) = if let Some(page) = budget.section_page.as_ref().filter(|p| p.section == section) {
        ((page.page - 1).checked_mul(page.page_size).ok_or("detail page overflow")?, page.page_size)
    } else { (0, budget.initial_row_limit) };
    Ok(values.into_iter().skip(start).take(count).collect())
}

fn bounded_allocation_timeline(rows: &[BTreeMap<String, Value>]) -> Result<Value, String> {
    let mut groups: BTreeMap<&str, Vec<&BTreeMap<String, Value>>> = BTreeMap::new();
    for row in rows {
        let time = row.get("time").and_then(Value::as_str).ok_or("holdings chart source is missing event time")?;
        groups.entry(time).or_default().push(row);
    }
    let largest = groups.values().map(Vec::len).max().unwrap_or(1);
    let limit = 2000.min(5000 / largest);
    if limit == 0 || (limit < 2 && groups.len() > 1) { return Err("allocation chart exceeds asset-group response budget".into()); }
    let ordered = groups.keys().copied().collect::<Vec<_>>();
    let sampled = uniform_detail_indices(ordered.len(), limit).into_iter()
        .flat_map(|i| groups[ordered[i]].iter().copied()).collect::<Vec<_>>();
    Ok(serde_json::json!({"rows":sampled,"source_row_count":rows.len(),"sampled":sampled.len()!=rows.len(),
        "source_start":ordered.first(),"source_end":ordered.last()}))
}

fn verified_detail_root(path: &str) -> Result<std::path::PathBuf, String> {
    let path = std::path::Path::new(path);
    reject_detail_symlinks(path)?;
    let root = path.canonicalize().map_err(|e| e.to_string())?;
    if !root.is_dir() { return Err("detail managed root is not a directory".into()); }
    Ok(root)
}

fn reject_detail_symlinks(path: &std::path::Path) -> Result<(), String> {
    for ancestor in path.ancestors() {
        if ancestor.as_os_str().is_empty() {
            continue;
        }
        if std::fs::symlink_metadata(ancestor).map_err(|e| e.to_string())?.file_type().is_symlink() {
            return Err("detail source contains a symlink".into());
        }
    }
    Ok(())
}

fn detail_file_hash(path: &std::path::Path) -> Result<String, String> {
    use std::io::Read;
    use sha2::{Digest, Sha256};
    let mut file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let mut hash = Sha256::new(); let mut buffer = [0_u8; 65536];
    loop { let read = file.read(&mut buffer).map_err(|e| e.to_string())?; if read == 0 { break; } hash.update(&buffer[..read]); }
    Ok(format!("sha256:{:x}", hash.finalize()))
}

fn visit_detail_table(
    root: &std::path::Path, candidate: &str, refs: &[DetailTableRef], primitive_curve: bool,
    mut visit: impl FnMut(&arrow_array::RecordBatch, usize) -> Result<(), String>,
) -> Result<usize, String> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::ProjectionMask;
    let mut total = 0;
    for reference in refs {
        let raw = std::path::Path::new(&reference.path); reject_detail_symlinks(raw)?;
        let path = raw.canonicalize().map_err(|e| e.to_string())?;
        if !path.starts_with(root) || !path.is_file() { return Err("detail source is outside managed artifacts".into()); }
        if std::fs::metadata(&path).map_err(|e| e.to_string())?.len() != reference.byte_count
            || detail_file_hash(&path)? != reference.content_hash { return Err("detail source hash or byte count mismatch".into()); }
        let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
        if builder.metadata().file_metadata().num_rows() as usize != reference.total_row_count { return Err("detail source total row count mismatch".into()); }
        let columns = builder.schema().fields().iter().enumerate().filter_map(|(i, f)| {
            (!primitive_curve || matches!(f.name().as_str(), "Backtest_id"|"Time"|"Session_label"|"Equity_value"|"Portfolio_return"|"Turnover"|"Trade_cost"|"Gross_exposure"|"Selected_count")
                || f.name().starts_with("Contribution_") || f.name().starts_with("Weight_")).then_some(i)
        }).collect::<Vec<_>>();
        let projection = ProjectionMask::roots(builder.parquet_schema(), columns);
        let reader = builder.with_projection(projection).with_batch_size(8192).build().map_err(|e| e.to_string())?;
        let mut count = 0;
        for batch in reader {
            let batch = batch.map_err(|e| e.to_string())?;
            for row in 0..batch.num_rows() {
                if detail_text(&batch, "Backtest_id", row)? == candidate { visit(&batch, row)?; count += 1; }
            }
        }
        if count != reference.row_count { return Err("detail selected candidate row count mismatch".into()); }
        if detail_file_hash(&path)? != reference.content_hash { return Err("detail source changed during projection".into()); }
        total += count;
    }
    Ok(total)
}

fn detail_text(batch: &arrow_array::RecordBatch, column: &str, row: usize) -> Result<String, String> {
    let i = batch.schema().index_of(column).map_err(|e| e.to_string())?;
    detail_arrow_value(batch.column(i).as_ref(), row)?.as_str().map(str::to_string)
        .ok_or_else(|| format!("detail source text is incomplete: {column}"))
}

fn detail_number(batch: &arrow_array::RecordBatch, column: &str, row: usize) -> Result<f64, String> {
    let i = batch.schema().index_of(column).map_err(|e| e.to_string())?;
    let value = detail_arrow_value(batch.column(i).as_ref(), row)?.as_f64()
        .ok_or_else(|| format!("detail source numeric column is incomplete: {column}"))?;
    if !value.is_finite() { return Err(format!("detail source numeric column is non-finite: {column}")); }
    Ok(value)
}

pub(crate) fn detail_arrow_value(array: &dyn arrow_array::Array, row: usize) -> Result<Value, String> {
    use arrow_array::*;
    use arrow_schema::{DataType, TimeUnit};
    if array.is_null(row) { return Ok(Value::Null); }
    macro_rules! primitive { ($t:ty) => { Ok(serde_json::json!(array.as_any().downcast_ref::<$t>().unwrap().value(row))) }; }
    match array.data_type() {
        DataType::Utf8 => primitive!(StringArray), DataType::LargeUtf8 => primitive!(LargeStringArray),
        DataType::Utf8View => primitive!(StringViewArray), DataType::Boolean => primitive!(BooleanArray),
        DataType::Float64 => primitive!(Float64Array), DataType::Float32 => primitive!(Float32Array),
        DataType::Int64 => primitive!(Int64Array), DataType::Int32 => primitive!(Int32Array),
        DataType::UInt64 => primitive!(UInt64Array), DataType::UInt32 => primitive!(UInt32Array),
        DataType::Timestamp(unit, timezone) => {
            let nanos = match unit {
                TimeUnit::Second => array.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row).checked_mul(1_000_000_000),
                TimeUnit::Millisecond => array.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row).checked_mul(1_000_000),
                TimeUnit::Microsecond => array.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row).checked_mul(1000),
                TimeUnit::Nanosecond => Some(array.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row)),
            }.ok_or("detail timestamp overflow")?;
            let value = chrono::DateTime::<chrono::Utc>::from_timestamp_nanos(nanos);
            let fraction = value.timestamp_subsec_nanos();
            let precision = if fraction == 0 { chrono::SecondsFormat::Secs } else if fraction.is_multiple_of(1000) { chrono::SecondsFormat::Micros } else { chrono::SecondsFormat::Nanos };
            let text = match timezone.as_deref() {
                Some("UTC"|"Etc/UTC"|"+00:00") => value.to_rfc3339_opts(precision, false),
                None => value.to_rfc3339_opts(precision, false).trim_end_matches("+00:00").to_string(),
                _ => return Err("detail timestamp timezone is unsupported".into()),
            };
            Ok(Value::String(text))
        }
        other => Err(format!("detail source primitive type is unsupported: {other}")),
    }
}

fn optional_series_have_invalid_length(
    input: &BacktestDetailProjectionInput,
    row_count: usize,
) -> bool {
    [
        &input.portfolio_returns,
        &input.turnover,
        &input.trade_cost,
        &input.gross_exposure,
        &input.selected_count,
    ]
    .iter()
    .any(|values| !values.is_empty() && values.len() != row_count)
        || input
            .contribution_series
            .values()
            .chain(input.weight_series.values())
            .any(|values| {
                values.len()
                    != if input.asset_session_labels.is_empty() {
                        row_count
                    } else {
                        input.asset_session_labels.len()
                    }
            })
}

fn session_close_indices(labels: &[String]) -> Result<Vec<usize>, BacktestDetailProjectionError> {
    let mut indices = Vec::new();
    for (i, label) in labels.iter().enumerate() {
        parse_canonical_date(label)
            .map_err(|_| BacktestDetailProjectionError::InvalidSessionLabel)?;
        if i > 0 && label < &labels[i - 1] {
            return Err(BacktestDetailProjectionError::InvalidSessionLabel);
        }
        if i > 0 && label == &labels[i - 1] {
            indices.pop();
        }
        indices.push(i);
    }
    Ok(indices)
}

fn portfolio_series_assets_match(
    contribution: &BTreeMap<String, Vec<f64>>,
    weights: &BTreeMap<String, Vec<f64>>,
) -> bool {
    contribution.keys().eq(weights.keys())
}

fn mean(values: &[f64]) -> Option<f64> {
    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
}

fn row_text(row: &BTreeMap<String, Value>, names: &[&str]) -> String {
    names
        .iter()
        .find_map(|name| row.get(*name).and_then(Value::as_str))
        .unwrap_or_default()
        .to_string()
}

fn row_number(row: &BTreeMap<String, Value>, names: &[&str]) -> Option<f64> {
    names
        .iter()
        .find_map(|name| row.get(*name).and_then(Value::as_f64))
}

fn portfolio_episode_rows(input: &BacktestDetailProjectionInput) -> Vec<ClosedTradeRow> {
    input
        .rebalance_rows
        .windows(2)
        .enumerate()
        .filter_map(|(index, pair)| {
            let entry_time = row_text(&pair[0], &["Time", "time"]);
            let exit_time = row_text(&pair[1], &["Time", "time"]);
            let entry_price = row_number(&pair[0], &["Equity_value", "equity_value"])?;
            let exit_price = row_number(&pair[1], &["Equity_value", "equity_value"])?;
            if entry_time.is_empty() || exit_time.is_empty() || entry_price == 0.0 {
                return None;
            }
            Some(ClosedTradeRow {
                rank: index + 1,
                asset: "PORTFOLIO".to_string(),
                side: "portfolio_episode".to_string(),
                entry_time,
                exit_time,
                entry_price,
                exit_price,
                trade_return: simple_return(exit_price, entry_price),
            })
        })
        .collect()
}

#[derive(Clone, Copy)]
enum ReturnPeriod {
    Month,
    Year,
}

fn period_return_rows(
    session_labels: &[String],
    equity: &[f64],
    period_kind: ReturnPeriod,
) -> Result<Vec<Value>, BacktestDetailProjectionError> {
    let mut closes: BTreeMap<String, (i64, Option<i64>, f64)> = BTreeMap::new();
    for (session_label, value) in session_labels.iter().zip(equity.iter()) {
        let (year, month, _) = parse_canonical_date(session_label)
            .map_err(|_| BacktestDetailProjectionError::InvalidSessionLabel)?;
        let (key, row_month) = match period_kind {
            ReturnPeriod::Month => (format!("{year:04}-{month:02}"), Some(month)),
            ReturnPeriod::Year => (format!("{year:04}"), None),
        };
        closes.insert(key, (year, row_month, *value));
    }
    let mut anchors = Vec::with_capacity(closes.len() + 1);
    anchors.push(equity[0]);
    anchors.extend(closes.values().map(|(_, _, end_equity)| *end_equity));
    let returns =
        period_return_series(&anchors).map_err(|_| BacktestDetailProjectionError::InvalidValue)?;

    Ok(closes
        .into_iter()
        .zip(returns.simple.into_iter().skip(1))
        .scan(
            equity[0],
            |start_equity, ((period, (year, month, end_equity)), period_return)| {
                let row = serde_json::json!({
                    "period": period,
                    "year": year,
                    "month": month,
                    "return": period_return,
                    "start_equity": *start_equity,
                    "end_equity": end_equity
                });
                *start_equity = end_equity;
                Some(row)
            },
        )
        .collect())
}

fn drawdown_series(time: &[String], equity: &[f64]) -> Vec<DrawdownPoint> {
    let mut peak = f64::NEG_INFINITY;
    time.iter()
        .cloned()
        .zip(equity.iter().copied())
        .map(|(time, value)| {
            peak = peak.max(value);
            DrawdownPoint {
                time,
                drawdown: if peak > 0.0 {
                    simple_return(value, peak)
                } else {
                    0.0
                },
            }
        })
        .collect()
}

fn allocation_change_ledger(
    rows: &[BTreeMap<String, Value>],
) -> Result<Vec<(String, f64, f64)>, BacktestDetailProjectionError> {
    rows.iter()
        .map(|row| {
            let time = row_text(row, &["Time", "time"]);
            let turnover = row_number(row, &["Trade_turnover", "trade_turnover"]);
            let cost = row_number(row, &["Allocated_cost", "allocated_cost"]);
            match (time.is_empty(), turnover, cost) {
                (false, Some(turnover), Some(cost)) if turnover.is_finite() && cost.is_finite() => {
                    Ok((time, turnover, cost))
                }
                _ => Err(BacktestDetailProjectionError::InvalidAllocationChangeLedger),
            }
        })
        .collect()
}

fn turnover_distribution(
    time: &[String],
    turnover: &[f64],
    allocation_change_ledger: &[(String, f64, f64)],
) -> Vec<Value> {
    if !allocation_change_ledger.is_empty() {
        return allocation_change_ledger
            .iter()
            .filter(|(_, value, _)| *value > 0.0)
            .map(|(time, value, _)| serde_json::json!({"time": time, "turnover": value}))
            .collect();
    }
    time.iter()
        .zip(turnover.iter())
        .filter(|(_, value)| **value > 0.0)
        .map(|(time, value)| serde_json::json!({"time": time, "turnover": value}))
        .collect()
}

fn turnover_summary(
    turnover: &[f64],
    trade_cost: &[f64],
    rebalance_rows: &[BTreeMap<String, Value>],
    allocation_change_ledger: &[(String, f64, f64)],
) -> Result<BTreeMap<String, Value>, BacktestDetailProjectionError> {
    let ledger_turnover: Vec<f64> = allocation_change_ledger
        .iter()
        .map(|(_, turnover, _)| *turnover)
        .collect();
    let ledger_cost: Vec<f64> = allocation_change_ledger
        .iter()
        .map(|(_, _, cost)| *cost)
        .collect();
    let (turnover_values, trade_cost_values) = if !allocation_change_ledger.is_empty() {
        (ledger_turnover.as_slice(), ledger_cost.as_slice())
    } else {
        (turnover, trade_cost)
    };
    let trade_events = allocation_change_ledger.len();
    let active: Vec<f64> = turnover_values
        .iter()
        .copied()
        .filter(|value| *value > 0.0)
        .collect();
    let active_events = if allocation_change_ledger.is_empty() {
        active.len()
    } else {
        if rebalance_rows.is_empty() {
            return Err(BacktestDetailProjectionError::InvalidValue);
        }
        let mut count = 0;
        for row in rebalance_rows {
            let value = row_number(row, &["Turnover", "turnover"])
                .filter(|value| value.is_finite())
                .ok_or(BacktestDetailProjectionError::InvalidValue)?;
            if value > 0.0 { count += 1; }
        }
        count
    };
    Ok(BTreeMap::from([
        (
            "active_rebalance_events".to_string(),
            serde_json::json!(active_events),
        ),
        (
            "total_turnover".to_string(),
            serde_json::json!(turnover_values.iter().sum::<f64>()),
        ),
        (
            "average_active_turnover".to_string(),
            serde_json::json!(mean(&active)),
        ),
        (
            "total_trade_cost".to_string(),
            serde_json::json!(trade_cost_values.iter().sum::<f64>()),
        ),
        (
            "checkpoint_events".to_string(),
            serde_json::json!(rebalance_rows.len()),
        ),
        ("trade_events".to_string(), serde_json::json!(trade_events)),
    ]))
}

pub(crate) fn asset_contribution_rows(
    contribution: &BTreeMap<String, Vec<f64>>,
    weights: &BTreeMap<String, Vec<f64>>,
) -> Vec<Value> {
    contribution
        .iter()
        .map(|(asset, values)| {
            let asset_weights = weights
                .get(asset)
                .expect("weight and contribution assets were validated")
                .as_slice();
            serde_json::json!({
                "asset": asset,
                "return_contribution": values.iter().sum::<f64>(),
                "avg_weight": mean(asset_weights),
                "active_days": asset_weights.iter().filter(|value| **value != 0.0).count()
            })
        })
        .collect()
}

pub(crate) fn asset_contribution_summary(rows: &mut [Value], equity: &[f64]) -> BTreeMap<String, Value> {
    let total = rows
        .iter()
        .filter_map(|row| row.get("return_contribution").and_then(Value::as_f64))
        .sum::<f64>();
    if total.abs() > 1e-12 {
        for row in rows.iter_mut() {
            if let Some(contribution) = row.get("return_contribution").and_then(Value::as_f64) {
                row["contribution_share"] = serde_json::json!(contribution / total);
            }
        }
    }
    let portfolio_total_return = equity
        .first()
        .zip(equity.last())
        .and_then(|(first, last)| (*first > 0.0).then_some(simple_return(*last, *first)));
    BTreeMap::from([
        ("asset_count".to_string(), serde_json::json!(rows.len())),
        (
            "total_asset_contribution".to_string(),
            serde_json::json!(total),
        ),
        (
            "portfolio_total_return".to_string(),
            serde_json::json!(portfolio_total_return),
        ),
        (
            "residual_and_compounding".to_string(),
            serde_json::json!(portfolio_total_return.map(|value| value - total)),
        ),
    ])
}

fn risk_diagnostics(
    returns: &[f64],
    drawdown: &[DrawdownPoint],
    trades: &[ClosedTradeRow],
) -> BTreeMap<String, Value> {
    let positive = returns.iter().filter(|value| **value > 0.0).count();
    let max_drawdown = drawdown
        .iter()
        .map(|point| point.drawdown)
        .fold(0.0, f64::min);
    let trade_returns: Vec<f64> = trades.iter().map(|row| row.trade_return).collect();
    let serial_correlation = serial_correlation_diagnostics(&trade_returns);
    let profit_concentration = profit_concentration_diagnostics(&trade_returns);
    let recovery_time = recovery_time_diagnostics(drawdown);
    BTreeMap::from([
        (
            "observation_count".to_string(),
            serde_json::json!(returns.len()),
        ),
        (
            "positive_return_ratio".to_string(),
            serde_json::json!(if returns.is_empty() {
                None
            } else {
                Some(positive as f64 / returns.len() as f64)
            }),
        ),
        ("max_drawdown".to_string(), serde_json::json!(max_drawdown)),
        ("serial_correlation".to_string(), serial_correlation),
        ("profit_concentration".to_string(), profit_concentration),
        ("recovery_time".to_string(), recovery_time),
    ])
}

fn serial_correlation_diagnostics(returns: &[f64]) -> Value {
    let max_lag = returns.len().saturating_sub(1).min(10);
    let lags: Vec<Value> = (1..=max_lag)
        .filter_map(|lag| {
            correlation(&returns[..returns.len() - lag], &returns[lag..])
                .map(|acf| serde_json::json!({"lag": lag, "acf": acf}))
        })
        .collect();
    serde_json::json!({
        "return_source": "closed_trades",
        "sample_count": returns.len(),
        "lag1": lags.first().and_then(|row| row.get("acf")).and_then(Value::as_f64),
        "significance_band": if returns.is_empty() { None } else { Some(1.96 / (returns.len() as f64).sqrt()) },
        "lags": lags,
    })
}

fn profit_concentration_diagnostics(returns: &[f64]) -> Value {
    let mut profits: Vec<f64> = returns
        .iter()
        .copied()
        .filter(|value| value.is_finite() && *value > 0.0)
        .collect();
    profits.sort_by(f64::total_cmp);
    let total = profits.iter().sum::<f64>();
    if profits.is_empty() || !total.is_finite() || total <= 0.0 {
        return serde_json::json!({
            "return_source": "closed_trades",
            "profitable_trade_count": 0,
            "top_20_contribution": null,
            "gini": null,
            "lorenz_curve": [],
        });
    }
    let mut cumulative = 0.0;
    let mut points = Vec::with_capacity(profits.len() + 1);
    points.push((0.0_f64, 0.0_f64));
    for (index, profit) in profits.iter().enumerate() {
        cumulative += profit;
        let trade_share = (index + 1) as f64 / profits.len() as f64;
        let profit_share = cumulative / total;
        if !trade_share.is_finite() || !profit_share.is_finite() {
            return serde_json::json!({
                "return_source": "closed_trades",
                "profitable_trade_count": 0,
                "top_20_contribution": null,
                "gini": null,
                "lorenz_curve": [],
            });
        }
        points.push((trade_share, profit_share));
    }
    let area = points
        .windows(2)
        .map(|pair| {
            let (x0, y0) = pair[0];
            let (x1, y1) = pair[1];
            (x1 - x0) * (y0 + y1) / 2.0
        })
        .sum::<f64>();
    let lorenz: Vec<Value> = points
        .into_iter()
        .map(|(trade_share, profit_share)| {
            serde_json::json!({"trade_share": trade_share, "profit_share": profit_share})
        })
        .collect();
    let top_count = ((profits.len() as f64 * 0.2).ceil() as usize).max(1);
    let top_share = profits.iter().rev().take(top_count).sum::<f64>() / total;
    serde_json::json!({
        "return_source": "closed_trades",
        "profitable_trade_count": profits.len(),
        "top_20_contribution": top_share,
        "gini": 1.0 - 2.0 * area,
        "lorenz_curve": lorenz,
    })
}

fn recovery_time_diagnostics(drawdown: &[DrawdownPoint]) -> Value {
    let mut episodes = Vec::new();
    let mut start: Option<usize> = None;
    for (index, point) in drawdown.iter().enumerate() {
        if point.drawdown < 0.0 && start.is_none() {
            start = Some(index.saturating_sub(1));
        } else if point.drawdown >= 0.0 {
            if let Some(peak_index) = start.take() {
                episodes.push(serde_json::json!({
                    "peak_time": drawdown[peak_index].time,
                    "recovery_time": point.time,
                    "periods": index.saturating_sub(peak_index),
                    "recovered": true,
                }));
            }
        }
    }
    if let Some(peak_index) = start {
        episodes.push(serde_json::json!({
            "peak_time": drawdown[peak_index].time,
            "recovery_time": null,
            "periods": drawdown.len().saturating_sub(1).saturating_sub(peak_index),
            "recovered": false,
        }));
    }
    let mut recovered: Vec<f64> = episodes
        .iter()
        .filter(|row| row["recovered"].as_bool() == Some(true))
        .filter_map(|row| row["periods"].as_f64())
        .collect();
    recovered.sort_by(f64::total_cmp);
    let percentile =
        |probability| (!recovered.is_empty()).then(|| quantile(&recovered, probability));
    serde_json::json!({
        "recovered_count": recovered.len(),
        "unrecovered_count": episodes.len().saturating_sub(recovered.len()),
        "percentiles": {
            "p50_periods": percentile(0.50),
            "p75_periods": percentile(0.75),
            "p90_periods": percentile(0.90),
            "max_periods": recovered.last().copied(),
        },
        "episodes": episodes,
    })
}

struct MetricsEnrichmentContext<'a> {
    returns: &'a [f64],
    benchmark_equity: &'a [f64],
    monthly_rows: &'a [Value],
    drawdown: &'a [DrawdownPoint],
    trades: &'a [ClosedTradeRow],
    weights: &'a BTreeMap<String, Vec<f64>>,
    holding_rows: &'a [BTreeMap<String, Value>],
    selected_count: &'a [f64],
    session_labels: &'a [String],
}

fn enriched_metrics_matrix(
    mut metrics: BTreeMap<String, Value>,
    context: MetricsEnrichmentContext<'_>,
) -> BTreeMap<String, Value> {
    let MetricsEnrichmentContext {
        returns,
        benchmark_equity,
        monthly_rows,
        drawdown,
        trades,
        weights,
        holding_rows,
        selected_count,
        session_labels,
    } = context;
    let finite: Vec<f64> = returns
        .iter()
        .skip(1) // The first session is the equity seed, not a return observation.
        .copied()
        .filter(|value| value.is_finite())
        .collect();
    if !finite.is_empty() {
        let average = finite.iter().sum::<f64>() / finite.len() as f64;
        let variance = finite
            .iter()
            .map(|value| (value - average).powi(2))
            .sum::<f64>()
            / finite.len() as f64;
        let std = variance.sqrt();
        if std > 0.0 {
            insert_metric(
                &mut metrics,
                "skewness",
                standardized_moment(&finite, average, std, 3),
            );
            insert_metric(
                &mut metrics,
                "kurtosis",
                standardized_moment(&finite, average, std, 4) - 3.0,
            );
        }
        let mut ordered = finite.clone();
        ordered.sort_by(f64::total_cmp);
        insert_metric(&mut metrics, "var_95", quantile(&ordered, 0.05));
        insert_metric(&mut metrics, "var_99", quantile(&ordered, 0.01));
        insert_metric(&mut metrics, "cvar_95", lower_tail_mean(&ordered, 0.05));
        insert_metric(&mut metrics, "cvar_99", lower_tail_mean(&ordered, 0.01));
    }

    let path_max_drawdown = drawdown
        .iter()
        .map(|point| point.drawdown)
        .fold(0.0, f64::min);
    insert_metric(
        &mut metrics,
        "max_drawdown_duration_days",
        max_drawdown_calendar_days(drawdown, session_labels) as f64,
    );
    insert_metric(
        &mut metrics,
        "max_drawdown_duration_periods",
        max_drawdown_duration(drawdown) as f64,
    );
    // Headline ratios keep the metrics export's session-close denominator.
    let max_drawdown = metric_value(&metrics, "max_drawdown").unwrap_or(path_max_drawdown);
    if max_drawdown < 0.0 {
        if let Some(value) = metric_value(&metrics, "total_return") {
            insert_metric(&mut metrics, "recovery_factor", value / max_drawdown.abs());
        }
        if let Some(value) = metric_value(&metrics, "cagr") {
            insert_metric(&mut metrics, "calmar", value / max_drawdown.abs());
        }
    }

    let monthly: Vec<f64> = monthly_rows
        .iter()
        .filter_map(|row| row.get("return").and_then(Value::as_f64))
        .collect();
    if !monthly.is_empty() {
        insert_metric(
            &mut metrics,
            "worst_month",
            monthly.iter().copied().fold(f64::INFINITY, f64::min),
        );
        insert_metric(
            &mut metrics,
            "best_month",
            monthly.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        );
        insert_metric(
            &mut metrics,
            "positive_month_ratio",
            monthly.iter().filter(|value| **value > 0.0).count() as f64 / monthly.len() as f64,
        );
    }

    enrich_trade_quality(&mut metrics, trades);
    if let Some(average) = mean(selected_count) {
        insert_metric(&mut metrics, "avg_holdings", average);
    } else {
        enrich_operations(&mut metrics, weights, holding_rows);
    }
    enrich_benchmark(&mut metrics, returns, benchmark_equity);
    metrics
}

fn insert_metric(metrics: &mut BTreeMap<String, Value>, key: &str, value: f64) {
    if value.is_finite() {
        metrics.insert(key.to_string(), serde_json::json!(value));
    }
}

fn metric_value(metrics: &BTreeMap<String, Value>, key: &str) -> Option<f64> {
    metrics.get(key).and_then(Value::as_f64)
}

fn max_drawdown_duration(drawdown: &[DrawdownPoint]) -> usize {
    let (mut longest, mut current) = (0, 0);
    for point in drawdown {
        if point.drawdown < 0.0 {
            current += 1;
            longest = longest.max(current);
        } else {
            current = 0;
        }
    }
    longest
}

/// Calendar days elapsed from peak through recovery (or the last observed bar),
/// using already validated exchange session labels, never the number of bars.
fn max_drawdown_calendar_days(drawdown: &[DrawdownPoint], labels: &[String]) -> i64 {
    let dates: Vec<chrono::NaiveDate> = labels
        .iter()
        .map(|label| {
            chrono::NaiveDate::parse_from_str(label, "%Y-%m-%d").expect("validated session label")
        })
        .collect();
    let mut peak = 0;
    let mut longest = 0;
    let mut underwater = false;
    for (i, point) in drawdown.iter().enumerate() {
        if point.drawdown < 0.0 {
            underwater = true;
        }
        if underwater {
            longest = longest.max((dates[i] - dates[peak]).num_days());
        }
        if point.drawdown >= 0.0 {
            peak = i;
            underwater = false;
        }
    }
    longest
}

fn enrich_trade_quality(metrics: &mut BTreeMap<String, Value>, trades: &[ClosedTradeRow]) {
    if trades.is_empty() {
        return;
    }
    let wins: Vec<f64> = trades
        .iter()
        .map(|trade| trade.trade_return)
        .filter(|value| *value > 0.0)
        .collect();
    let losses: Vec<f64> = trades
        .iter()
        .map(|trade| trade.trade_return)
        .filter(|value| *value < 0.0)
        .collect();
    let gross_profit = wins.iter().sum::<f64>();
    let gross_loss = losses.iter().sum::<f64>();
    insert_metric(metrics, "win_rate", wins.len() as f64 / trades.len() as f64);
    if let Some(value) = mean(&wins) {
        insert_metric(metrics, "average_win", value);
    }
    if let Some(value) = mean(&losses) {
        insert_metric(metrics, "average_loss", value);
    }
    insert_metric(metrics, "gross_profit", gross_profit);
    insert_metric(metrics, "gross_loss", gross_loss);
    if gross_loss < 0.0 {
        insert_metric(metrics, "profit_factor", gross_profit / gross_loss.abs());
    }
    if let (Some(win), Some(loss)) = (mean(&wins), mean(&losses)) {
        if loss < 0.0 {
            insert_metric(metrics, "average_win_loss_ratio", win / loss.abs());
        }
    }
    let (wins_run, losses_run) = consecutive_outcomes(trades);
    insert_metric(metrics, "max_consecutive_wins", wins_run as f64);
    insert_metric(metrics, "max_consecutive_losses", losses_run as f64);
}

fn consecutive_outcomes(trades: &[ClosedTradeRow]) -> (usize, usize) {
    let (mut wins, mut losses, mut current_wins, mut current_losses) = (0, 0, 0, 0);
    for trade in trades {
        if trade.trade_return > 0.0 {
            current_wins += 1;
            current_losses = 0;
            wins = wins.max(current_wins);
        } else if trade.trade_return < 0.0 {
            current_losses += 1;
            current_wins = 0;
            losses = losses.max(current_losses);
        }
    }
    (wins, losses)
}

fn enrich_operations(
    metrics: &mut BTreeMap<String, Value>,
    weights: &BTreeMap<String, Vec<f64>>,
    holding_rows: &[BTreeMap<String, Value>],
) {
    let row_count = weights.values().map(Vec::len).max().unwrap_or(0);
    if row_count > 0 {
        let active_sum = (0..row_count)
            .map(|index| {
                weights
                    .values()
                    .filter(|values| values.get(index).copied().unwrap_or(0.0).abs() > 1e-12)
                    .count() as f64
            })
            .sum::<f64>();
        insert_metric(metrics, "avg_holdings", active_sum / row_count as f64);
        return;
    }

    let mut active_by_time: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for row in holding_rows {
        let time = row
            .get("Time")
            .or_else(|| row.get("time"))
            .and_then(Value::as_str);
        let weight = row
            .get("Target_weight")
            .or_else(|| row.get("target_weight"))
            .or_else(|| row.get("Weight"))
            .or_else(|| row.get("weight"))
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let asset = row
            .get("Asset")
            .or_else(|| row.get("asset"))
            .and_then(Value::as_str);
        if let Some(time) = time.filter(|_| weight.abs() > 1e-12) {
            if let Some(asset) = asset {
                active_by_time
                    .entry(time.to_string())
                    .or_default()
                    .insert(asset.to_string());
            }
        }
    }
    if !active_by_time.is_empty() {
        let active_sum = active_by_time.values().map(BTreeSet::len).sum::<usize>() as f64;
        insert_metric(
            metrics,
            "avg_holdings",
            active_sum / active_by_time.len() as f64,
        );
    }
}

fn enrich_benchmark(
    metrics: &mut BTreeMap<String, Value>,
    returns: &[f64],
    benchmark_equity: &[f64],
) {
    if let (Some(total), Some(benchmark)) = (
        metric_value(metrics, "total_return"),
        metric_value(metrics, "bah_total_return"),
    ) {
        insert_metric(metrics, "excess_return", excess_return(total, benchmark));
    }
    if returns.len() < 2 || benchmark_equity.len() != returns.len() {
        return;
    }
    let benchmark_returns: Vec<f64> = benchmark_equity
        .windows(2)
        .map(|pair| {
            if pair[0] == 0.0 {
                0.0
            } else {
                simple_return(pair[1], pair[0])
            }
        })
        .collect();
    if let Some(value) = correlation(&returns[1..], &benchmark_returns) {
        insert_metric(metrics, "benchmark_correlation", value);
    }
}

fn portfolio_visual_availability(input: &BacktestDetailProjectionInput) -> BTreeMap<String, Value> {
    BTreeMap::from([
        (
            "allocation_timeline".to_string(),
            serde_json::json!(!input.holding_rows.is_empty()),
        ),
        (
            "allocation_changes".to_string(),
            serde_json::json!(!input.allocation_change_rows.is_empty()),
        ),
        (
            "asset_contribution".to_string(),
            serde_json::json!(!input.contribution_series.is_empty()),
        ),
        (
            "turnover".to_string(),
            serde_json::json!(!input.turnover.is_empty()),
        ),
        (
            "asset_ohlc".to_string(),
            serde_json::json!(!input.ohlc_by_asset.is_empty()),
        ),
    ])
}

fn normalize_rows(rows: Vec<BTreeMap<String, Value>>) -> Vec<BTreeMap<String, Value>> {
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|(key, value)| (key.to_ascii_lowercase(), value))
                .collect()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columnar_fixture(bars_per_day: usize) -> (tempfile::TempDir, BacktestDetailProjectionInput, ColumnarDetailInput) {
                use std::fs::File;
        let root = tempfile::tempdir().unwrap();
        let mut raw = intraday_input(bars_per_day);
        raw.risk_gate_summary = BTreeMap::from([
            ("event_count".into(), serde_json::json!(0)), ("enabled".into(), serde_json::json!(false)),
        ]);
        let mut ids = vec!["other:single_backtest:fixed".to_string(); raw.time.len()];
        ids.extend(vec![raw.backtest_id.clone(); raw.time.len()]);
        let times = [raw.time.clone(), raw.time.clone()].concat();
        let sessions = [raw.session_labels.clone(), raw.session_labels.clone()].concat();
        let equity = [raw.equity.clone(), raw.equity.clone()].concat();
        let selected = [raw.selected_count.clone(), raw.selected_count.clone()].concat();
        let execution = df!("Backtest_id" => ids, "Time" => times, "Session_label" => sessions,
            "Equity_value" => equity, "Selected_count" => selected).unwrap();
        let daily = df!("Backtest_id" => vec![raw.backtest_id.clone(); 30],
            "Session_label" => raw.asset_session_labels.clone(), "Time" => raw.asset_session_labels.clone(),
            "Equity_value" => vec![90.0; 30], "Contribution_BTC" => vec![0.001; 30], "Weight_BTC" => vec![1.0; 30]).unwrap();
        let mut tables = BTreeMap::new();
        for (name, frame, candidate_rows) in [
            ("execution_equity_curve", execution, raw.time.len()), ("equity_curve", daily, 30),
            ("holdings", df!("Backtest_id" => Vec::<String>::new()).unwrap(), 0),
            ("rebalance_audit", df!("Backtest_id" => Vec::<String>::new()).unwrap(), 0),
            ("rebalance_trades", df!("Backtest_id" => Vec::<String>::new()).unwrap(), 0),
            ("risk_gate_events", df!("Backtest_id" => Vec::<String>::new()).unwrap(), 0),
        ] {
            let path = root.path().join(format!("{name}.parquet"));
            write_arrow_parquet(File::create(&path).unwrap(), &frame).unwrap();
            tables.insert(name.to_string(), vec![DetailTableRef {
                path: path.to_string_lossy().into(), content_hash: detail_file_hash(&path).unwrap(),
                byte_count: std::fs::metadata(&path).unwrap().len(), total_row_count: frame.height(), row_count: candidate_rows,
            }]);
        }
        let mut context = raw.clone(); context.time.clear(); context.session_labels.clear(); context.equity.clear();
        let source = DetailColumnarSource { run_id:raw.run_id.clone(), candidate_id:raw.backtest_id.clone(),
            managed_root:root.path().to_string_lossy().into(), tables };
        (root, raw, ColumnarDetailInput { context, columnar_source:source,
            response_budget:DetailResponseBudget {curve_limit:2000, initial_row_limit:50, section_page:None} })
    }

    #[test]
    fn columnar_detail_matches_complete_raw_statistics_and_bounded_curves_across_batches() {
        let (_root, raw, columnar) = columnar_fixture(300);
        let full = serde_json::to_value(project_backtest_detail_bundle(raw).unwrap()).unwrap();
        let projected = project_columnar_backtest_detail(columnar).unwrap();
        for (key, value) in full.as_object().unwrap() {
            if ["ohlc", "equity_series", "drawdown_series"].contains(&key.as_str()) {
                let values = value.as_array().unwrap();
                let expected = uniform_detail_indices(values.len(), 2000).iter().map(|&i| values[i].clone()).collect::<Vec<_>>();
                assert_eq!(projected[key], serde_json::json!(expected), "{key}");
            } else if key != "data_quality" {
                assert_eq!(&projected[key], value, "{key}");
            }
        }
        assert_eq!(projected["projection_read_counts"]["execution_equity_curve"], 9000);
        assert_eq!(projected["projection_section_counts"]["equity_series"], 9000);
    }

    #[test]
    fn columnar_detail_rejects_candidate_hash_count_and_external_path() {
        let (_root, _raw, input) = columnar_fixture(1);
        let mut bad = input.clone(); bad.columnar_source.candidate_id = "other:single_backtest:fixed".into();
        assert!(project_columnar_backtest_detail(bad).unwrap_err().contains("identity"));
        let mut bad = input.clone(); bad.columnar_source.tables.get_mut("execution_equity_curve").unwrap()[0].content_hash = format!("sha256:{}", "0".repeat(64));
        assert!(project_columnar_backtest_detail(bad).unwrap_err().contains("hash"));
        let mut bad = input.clone(); bad.columnar_source.tables.get_mut("execution_equity_curve").unwrap()[0].row_count += 1;
        assert!(project_columnar_backtest_detail(bad).unwrap_err().contains("selected candidate row count"));
        let outside = tempfile::tempdir().unwrap(); let mut bad = input;
        bad.columnar_source.managed_root = outside.path().to_string_lossy().into();
        assert!(project_columnar_backtest_detail(bad).unwrap_err().contains("outside managed"));
    }

    #[test]
    fn columnar_detail_empty_execution_role_keeps_actual_zero_count_and_daily_curve() {
                let (_root, _raw, mut input) = columnar_fixture(1);
        let reference = &mut input.columnar_source.tables.get_mut("execution_equity_curve").unwrap()[0];
        let path = std::path::Path::new(&reference.path);
        let empty = df!("Backtest_id" => Vec::<String>::new()).unwrap();
        write_arrow_parquet(std::fs::File::create(path).unwrap(), &empty).unwrap();
        reference.content_hash = detail_file_hash(path).unwrap();
        reference.byte_count = std::fs::metadata(path).unwrap().len();
        reference.total_row_count = 0; reference.row_count = 0;
        let result = project_columnar_backtest_detail(input).unwrap();
        assert_eq!(result["projection_read_counts"]["execution_equity_curve"], 0);
        assert_eq!(result["projection_read_counts"]["equity_curve"], 30);
        assert_eq!(result["projection_section_counts"]["equity_series"], 30);
        assert_eq!(result["equity_series"].as_array().unwrap().len(), 30);
    }

    #[test]
    fn columnar_detail_sampling_ties_even_and_derived_pages_preserve_original_rows() {
        assert_eq!(uniform_detail_indices(6, 3), vec![0, 2, 5]);
        let budget = DetailResponseBudget {curve_limit:2000, initial_row_limit:50,
            section_page:Some(DetailSectionPage {section:"trade_rows".into(),page:2,page_size:50})};
        assert_eq!(bounded_detail_rows((0..123).collect(), "trade_rows", &budget).unwrap(), (50..100).collect::<Vec<_>>());
        let budget = DetailResponseBudget {section_page:Some(DetailSectionPage {section:"trade_rows".into(),page:3,page_size:50}), ..budget};
        assert_eq!(bounded_detail_rows((0..123).collect(), "trade_rows", &budget).unwrap(), (100..123).collect::<Vec<_>>());
    }

    #[test]
    fn columnar_detail_timestamp_preserves_python_iso_precision() {
        use arrow_array::{Array, TimestampNanosecondArray};
        let values = TimestampNanosecondArray::from(vec![1_000_000_000, 1_000_001_000, 1_000_001_001]).with_timezone("UTC");
        let expected = ["1970-01-01T00:00:01+00:00", "1970-01-01T00:00:01.000001+00:00", "1970-01-01T00:00:01.000001001+00:00"];
        for (row, value) in expected.iter().enumerate() { assert_eq!(detail_arrow_value(&values as &dyn Array, row).unwrap(), *value); }
    }

    fn intraday_input(bars_per_day: usize) -> BacktestDetailProjectionInput {
        let labels: Vec<String> = (0..30)
            .flat_map(|day| vec![format!("2026-06-{:02}", day + 1); bars_per_day])
            .collect();
        let equity: Vec<f64> = (0..labels.len())
            .map(|i| if i < bars_per_day { 100.0 } else { 90.0 })
            .collect();
        serde_json::from_value(serde_json::json!({
            "run_id":"test", "backtest_id":"s:single_backtest:fixed", "label":"test", "asset":"PORTFOLIO_NAV",
            "result_type":"portfolio", "time":labels, "session_labels":labels,
            "open":equity,"high":equity,"low":equity,"close":equity,"equity":equity,
            "selected_count": (0..labels.len()).map(|i| (i % 2) as f64).collect::<Vec<_>>(),
            "asset_session_labels":(1..=30).map(|day| format!("2026-06-{day:02}")).collect::<Vec<_>>(),
            "contribution_series":{"BTC":vec![0.001;30]},"weight_series":{"BTC":vec![1.0;30]},
            "metrics_matrix":{"max_drawdown":-0.05,"total_return":-0.1,"cagr":-0.2},
            "source_hashes":["a".repeat(64)],"artifact_source_refs":["canonical.json"],"generated_at":"now"
        })).unwrap()
    }

    #[test]
    fn minute_hour_daily_projection_preserves_units_and_session_attribution() {
        for bars_per_day in [1, 24, 1440] {
            let bundle = project_backtest_detail_bundle(intraday_input(bars_per_day)).unwrap();
            assert_eq!(bundle.equity_series.len(), 30 * bars_per_day);
            assert_eq!(bundle.metrics_matrix["max_drawdown_duration_days"], 29.0);
            assert_eq!(
                bundle.metrics_matrix["max_drawdown_duration_periods"],
                (29 * bars_per_day) as f64
            );
            assert_eq!(bundle.metrics_matrix["avg_holdings"], 0.5);
            assert_eq!(bundle.metrics_matrix["calmar"], -4.0);
            assert!(
                (bundle.asset_contribution_rows[0]["return_contribution"]
                    .as_f64()
                    .unwrap()
                    - 0.03)
                    .abs()
                    < 1e-12
            );
            assert_eq!(bundle.projection_revision, "indexed_detail.v3");
        }
    }

    #[test]
    fn turnover_summary_uses_rebalance_ledger_events_not_zero_daily_curve_fields() {
        let fill_costs = [
            0.14999999999999147,
            0.17268650806650498,
            0.17242747830441374,
            0.17404821099698609,
            0.17378713868048123,
            0.1742265728839527,
        ];
        let mut input = intraday_input(1);
        let event_times = [
            "2025-04-26",
            "2025-07-01",
            "2025-07-10",
            "2025-08-27",
            "2025-09-29",
            "2025-10-25",
        ];
        input.turnover = vec![0.0; input.time.len()];
        input.trade_cost = vec![0.0; input.time.len()];
        input.rebalance_rows = (0..fill_costs.len())
            .map(|index| {
                BTreeMap::from([(
                    "Time".to_string(),
                    serde_json::json!(format!("2026-06-{:02}", index + 1)),
                ), ("Turnover".to_string(), serde_json::json!(1.0))])
            })
            .collect();
        input.allocation_change_rows = fill_costs
            .iter()
            .enumerate()
            .map(|(index, cost)| {
                BTreeMap::from([
                    ("Time".to_string(), serde_json::json!(event_times[index])),
                    ("Trade_turnover".to_string(), serde_json::json!(1.0)),
                    ("Allocated_cost".to_string(), serde_json::json!(cost)),
                ])
            })
            .collect();

        let bundle = project_backtest_detail_bundle(input).unwrap();
        assert_eq!(
            bundle.turnover_distribution,
            serde_json::from_value::<Vec<Value>>(serde_json::json!([
                {"time": "2025-04-26", "turnover": 1.0},
                {"time": "2025-07-01", "turnover": 1.0},
                {"time": "2025-07-10", "turnover": 1.0},
                {"time": "2025-08-27", "turnover": 1.0},
                {"time": "2025-09-29", "turnover": 1.0},
                {"time": "2025-10-25", "turnover": 1.0}
            ]))
            .unwrap()
        );
        assert_eq!(bundle.turnover_summary["trade_events"], 6);
        assert_eq!(bundle.turnover_summary["total_turnover"], 6.0);
        assert_eq!(bundle.turnover_summary["active_rebalance_events"], 6);
        assert_eq!(bundle.turnover_summary["average_active_turnover"], 1.0);
        assert!(
            (bundle.turnover_summary["total_trade_cost"]
                .as_f64()
                .unwrap()
                - 1.0171759089323302)
                .abs()
                < 1e-12
        );
    }

    #[test]
    fn partial_allocation_change_ledger_fails_closed() {
        let mut input = intraday_input(1);
        input.allocation_change_rows = vec![BTreeMap::from([
            ("Time".to_string(), serde_json::json!("2025-01-02")),
            ("Trade_turnover".to_string(), serde_json::json!(1.0)),
        ])];

        assert!(matches!(
            project_backtest_detail_bundle(input),
            Err(BacktestDetailProjectionError::InvalidAllocationChangeLedger)
        ));

        assert_eq!(
            turnover_distribution(&["2025-01-01".to_string()], &[0.5], &[]),
            vec![serde_json::json!({"time": "2025-01-01", "turnover": 0.5})]
        );
    }

    #[test]
    fn turnover_summary_counts_event_action_audit_without_changing_financial_totals() {
        let ledger = vec![
            ("2025-01-02T09:30:00Z".to_string(), 0.2, 0.01),
            ("2025-01-02T09:30:00Z".to_string(), 0.3, 0.02),
            ("2025-01-02T16:00:00Z".to_string(), 0.5, 0.03),
            ("2025-01-03T09:30:00Z".to_string(), 0.0, 0.0),
        ];
        let audit = |values: &[f64]| values.iter().map(|value| BTreeMap::from([
            ("Time".to_string(), serde_json::json!("2025-01-02")),
            ("Turnover".to_string(), serde_json::json!(value)),
        ])).collect::<Vec<_>>();
        let summary = turnover_summary(&[0.0], &[0.0], &audit(&[0.5, 0.5, 0.0]), &ledger).unwrap();
        assert_eq!(summary["active_rebalance_events"], 2);
        assert_eq!(summary["checkpoint_events"], 3);
        assert_eq!(summary["trade_events"], 4);
        assert_eq!(summary["total_turnover"], 1.0);
        assert_eq!(summary["average_active_turnover"], serde_json::json!(1.0 / 3.0));
        assert_eq!(summary["total_trade_cost"], 0.06);
        let one_event = turnover_summary(&[0.0], &[0.0], &audit(&[0.5, 0.0, 0.0]),
            &[ledger[0].clone(), ledger[1].clone(), ledger[3].clone()]).unwrap();
        assert_eq!(one_event["active_rebalance_events"], 1);
        assert_eq!(one_event["checkpoint_events"], 3);
        assert!(matches!(turnover_summary(&[0.0], &[0.0], &[], &ledger),
            Err(BacktestDetailProjectionError::InvalidValue)));
        assert!(matches!(turnover_summary(&[0.0], &[0.0], &[BTreeMap::new()], &ledger),
            Err(BacktestDetailProjectionError::InvalidValue)));
        assert!(matches!(turnover_summary(&[0.0], &[0.0], &audit(&[f64::NAN]), &ledger),
            Err(BacktestDetailProjectionError::InvalidValue)));
        let curve_only = turnover_summary(&[0.0, 0.2, 0.3], &[0.0; 3], &audit(&[0.0; 3]), &[]).unwrap();
        assert_eq!(curve_only["active_rebalance_events"], 2);
    }

    #[test]
    fn indexed_detail_rejects_partial_or_misaligned_session_inputs() {
        let mut input = intraday_input(24);
        input.selected_count.pop();
        assert!(matches!(
            project_backtest_detail_bundle(input),
            Err(BacktestDetailProjectionError::InvalidLength)
        ));
        let mut input = intraday_input(24);
        input.asset_session_labels[0] = "2026-05-31".to_string();
        assert!(matches!(
            project_backtest_detail_bundle(input),
            Err(BacktestDetailProjectionError::InvalidSessionLabel)
        ));
        let mut input = intraday_input(24);
        input.contribution_series.get_mut("BTC").unwrap()[0] = f64::NAN;
        assert!(matches!(
            project_backtest_detail_bundle(input),
            Err(BacktestDetailProjectionError::InvalidValue)
        ));
    }

    #[test]
    fn drawdown_days_include_calendar_gaps_and_recovery_day() {
        let labels = ["2024-02-28", "2024-03-01", "2024-03-04"].map(str::to_string);
        let points = drawdown_series(&labels, &[100.0, 90.0, 100.0]);
        assert_eq!(max_drawdown_calendar_days(&points, &labels), 5);
        assert_eq!(max_drawdown_duration(&points), 1);
    }

    #[test]
    fn portfolio_detail_requires_matching_weight_and_contribution_assets() {
        let contribution = BTreeMap::from([("AAA".to_string(), vec![0.0, 0.1])]);
        let mismatched_weights = BTreeMap::from([("BBB".to_string(), vec![0.0, 1.0])]);

        assert!(!portfolio_series_assets_match(
            &contribution,
            &mismatched_weights
        ));
    }

    #[test]
    fn detail_projector_pairs_closed_trade_without_recomputing_equity() {
        let bundle = project_backtest_detail_bundle(BacktestDetailProjectionInput {
            run_id: "run-1".to_string(),
            backtest_id: "candidate-a:single_backtest:fixed".to_string(),
            label: "Candidate A".to_string(),
            asset: "AAA".to_string(),
            time: vec!["2024-01-01".to_string(), "2024-01-02".to_string()],
            session_labels: vec!["2024-01-01".to_string(), "2024-01-02".to_string()],
            open: vec![100.0, 110.0],
            high: vec![101.0, 112.0],
            low: vec![99.0, 109.0],
            close: vec![100.0, 111.0],
            equity: vec![100.0, 111.0],
            benchmark_equity: vec![100.0, 110.0],
            trade_action: vec![1, 4],
            result_type: "single_asset".to_string(),
            portfolio_returns: Vec::new(),
            turnover: Vec::new(),
            trade_cost: Vec::new(),
            gross_exposure: Vec::new(),
            selected_count: Vec::new(),
            asset_session_labels: Vec::new(),
            contribution_series: BTreeMap::new(),
            weight_series: BTreeMap::new(),
            holding_rows: Vec::new(),
            rebalance_rows: Vec::new(),
            allocation_change_rows: Vec::new(),
            strategy_summary: BTreeMap::new(),
            parameter_summary: BTreeMap::new(),
            semantic_fields: Vec::new(),
            data_quality: BTreeMap::new(),
            risk_gate_rows: Vec::new(),
            risk_gate_summary: BTreeMap::new(),
            ohlc_by_asset: BTreeMap::new(),
            benchmark_label: "Benchmark".to_string(),
            metrics_matrix: BTreeMap::new(),
            source_hashes: vec!["a".repeat(64)],
            artifact_source_refs: vec!["canonical.json".to_string()],
            generated_at: "2026-07-11T00:00:00Z".to_string(),
        })
        .unwrap();

        assert_eq!(bundle.equity_series[1].value, 111.0);
        assert_eq!(bundle.trade_rows.len(), 1);
        assert!((bundle.trade_rows[0].trade_return - 0.11).abs() < 1e-12);
    }

    #[test]
    fn period_rows_use_session_labels_and_central_return_series_for_intraday_equity() {
        let monthly = period_return_rows(
            &[
                "2024-01-02".to_string(),
                "2024-01-02".to_string(),
                "2024-01-31".to_string(),
                "2024-02-01".to_string(),
            ],
            &[100.0, 101.0, 110.0, 121.0],
            ReturnPeriod::Month,
        )
        .expect("canonical session labels");

        assert_eq!(monthly.len(), 2);
        assert_eq!(monthly[0]["period"], "2024-01");
        assert_eq!(monthly[0]["start_equity"], 100.0);
        assert_eq!(monthly[0]["end_equity"], 110.0);
        assert!((monthly[0]["return"].as_f64().unwrap() - 0.1).abs() < 1e-12);
        assert_eq!(monthly[1]["period"], "2024-02");
        assert_eq!(monthly[1]["start_equity"], 110.0);
        assert_eq!(monthly[1]["end_equity"], 121.0);
        assert!((monthly[1]["return"].as_f64().unwrap() - 0.1).abs() < 1e-12);
    }

    #[test]
    fn period_rows_reject_noncanonical_session_labels() {
        assert_eq!(
            period_return_rows(
                &["2024-01-02T16:00:00Z".to_string()],
                &[100.0],
                ReturnPeriod::Month,
            ),
            Err(BacktestDetailProjectionError::InvalidSessionLabel)
        );
    }

    #[test]
    fn operations_metrics_accept_canonical_long_form_holdings() {
        let rows = vec![
            BTreeMap::from([
                ("Time".to_string(), serde_json::json!("2024-01-01")),
                ("Asset".to_string(), serde_json::json!("AAA")),
                ("Target_weight".to_string(), serde_json::json!(0.5)),
            ]),
            BTreeMap::from([
                ("Time".to_string(), serde_json::json!("2024-01-01")),
                ("Asset".to_string(), serde_json::json!("BBB")),
                ("Target_weight".to_string(), serde_json::json!(0.5)),
            ]),
            BTreeMap::from([
                ("Time".to_string(), serde_json::json!("2024-02-01")),
                ("Asset".to_string(), serde_json::json!("AAA")),
                ("Target_weight".to_string(), serde_json::json!(1.0)),
            ]),
        ];
        let mut metrics = BTreeMap::new();

        enrich_operations(&mut metrics, &BTreeMap::new(), &rows);

        assert_eq!(
            metrics.get("avg_holdings").and_then(Value::as_f64),
            Some(1.5)
        );
    }

    #[test]
    fn rich_diagnostics_and_contributions_are_complete() {
        let trades = vec![0.10, -0.05, 0.20, 0.15]
            .into_iter()
            .enumerate()
            .map(|(index, trade_return)| ClosedTradeRow {
                rank: index + 1,
                asset: "AAA".to_string(),
                side: "long".to_string(),
                entry_time: format!("2024-01-0{}", index + 1),
                exit_time: format!("2024-01-0{}", index + 2),
                entry_price: 100.0,
                exit_price: 100.0 * (1.0 + trade_return),
                trade_return,
            })
            .collect::<Vec<_>>();
        let drawdown = vec![
            DrawdownPoint {
                time: "d0".to_string(),
                drawdown: 0.0,
            },
            DrawdownPoint {
                time: "d1".to_string(),
                drawdown: -0.1,
            },
            DrawdownPoint {
                time: "d2".to_string(),
                drawdown: 0.0,
            },
        ];
        let diagnostics = risk_diagnostics(&[0.0, -0.1, 0.2], &drawdown, &trades);
        assert!(diagnostics["serial_correlation"]["lag1"].is_number());
        assert!(diagnostics["profit_concentration"]["gini"].is_number());
        assert_eq!(diagnostics["recovery_time"]["recovered_count"], 1);

        let mut rows = vec![serde_json::json!({"return_contribution": 0.1})];
        let summary = asset_contribution_summary(&mut rows, &[100.0, 121.0]);
        assert_eq!(rows[0]["contribution_share"], 1.0);
        assert!((summary["portfolio_total_return"].as_f64().unwrap() - 0.21).abs() < 1e-12);
    }

    #[test]
    fn h13_zero_close_rejected_and_profit_concentration_ignores_non_finite_without_panic() {
        // Non-finite trade returns (e.g. f64::INFINITY or overflow sum) must never panic.
        let inf_diag = profit_concentration_diagnostics(&[f64::INFINITY, f64::NAN, -1.0]);
        assert_eq!(inf_diag["profitable_trade_count"], 0);
        assert!(inf_diag["gini"].is_null());

        let overflow_diag = profit_concentration_diagnostics(&[f64::MAX, f64::MAX]);
        assert_eq!(overflow_diag["profitable_trade_count"], 0);
        assert!(overflow_diag["gini"].is_null());

        // Zero close price must be rejected upfront in project_backtest_detail_bundle.
        let zero_close_input = BacktestDetailProjectionInput {
            run_id: "run-1".to_string(),
            backtest_id: "strat_a:single_backtest:fixed".to_string(),
            label: "lbl".to_string(),
            asset: "BTC".to_string(),
            time: vec!["2024-01-01T00:00:00Z".into(), "2024-01-02T00:00:00Z".into()],
            session_labels: vec!["2024-01-01".into(), "2024-01-02".into()],
            open: vec![0.0, 100.0],
            high: vec![0.0, 100.0],
            low: vec![0.0, 100.0],
            close: vec![0.0, 100.0],
            equity: vec![100.0, 110.0],
            benchmark_equity: vec![],
            trade_action: vec![1, 4],
            result_type: "single_asset".into(),
            portfolio_returns: vec![],
            turnover: vec![],
            trade_cost: vec![],
            gross_exposure: vec![],
            selected_count: vec![],
            asset_session_labels: vec![],
            contribution_series: BTreeMap::new(),
            weight_series: BTreeMap::new(),
            holding_rows: vec![],
            rebalance_rows: vec![],
            allocation_change_rows: vec![],
            strategy_summary: BTreeMap::new(),
            parameter_summary: BTreeMap::new(),
            semantic_fields: vec![],
            data_quality: BTreeMap::new(),
            risk_gate_rows: vec![],
            risk_gate_summary: BTreeMap::new(),
            ohlc_by_asset: BTreeMap::new(),
            benchmark_label: String::new(),
            metrics_matrix: BTreeMap::new(),
            source_hashes: vec!["a".repeat(64)],
            artifact_source_refs: vec!["ref".into()],
            generated_at: "2024-01-02T00:00:00Z".into(),
        };
        assert_eq!(
            project_backtest_detail_bundle(zero_close_input).unwrap_err(),
            BacktestDetailProjectionError::InvalidValue
        );
    }

    #[test]
    fn m12_reject_detail_symlinks_accepts_valid_relative_path() {
        // Cargo.toml is a valid relative path inside the crate directory during `cargo test`.
        assert!(reject_detail_symlinks(std::path::Path::new("Cargo.toml")).is_ok());
        assert!(reject_detail_symlinks(std::path::Path::new("src/detail.rs")).is_ok());
    }
}
