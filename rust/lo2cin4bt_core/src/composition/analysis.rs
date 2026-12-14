//! Financial analysis of immutable saved composition rows.
//!
//! This module never reconstructs allocation.  The first selected saved NAV is
//! rebased to 100 and all return/cost evidence uses (first, last].
use std::collections::BTreeMap;

use serde::Serialize;

use super::{alignment::Alignment, cash_attribution, contracts::*, diagnostics, metrics_v2};

#[derive(Debug, Serialize)]
pub struct SavedAnalysisOutput {
    pub schema_version: &'static str,
    pub metric_contract_version: &'static str,
    pub metric_definitions: BTreeMap<String, MetricDefinition>,
    pub requested_window: AnalysisWindow,
    pub effective_window: AnalysisWindow,
    pub return_interval_count: usize,
    pub calculation: AnalysisCalculation,
    pub rows: Vec<CompositionRow>,
    pub metrics: BTreeMap<String, MetricValue>,
    pub monthly_returns: Vec<CalendarReturnRow>,
    pub yearly_returns: Vec<CalendarReturnRow>,
    pub correlations: Vec<CorrelationRow>,
    pub correlation_matrix: Option<CorrelationMatrix>,
    pub rolling_correlations: Vec<RollingCorrelationRow>,
    pub variance_contributions: Vec<MetricValue>,
    pub trades: Vec<PooledTrade>,
    pub trade_statistics: TradeStatistics,
    pub attributed_trades: Vec<AttributedTrade>,
    pub cash_attribution: CashAttribution,
    pub initial_saved_equity: f64,
    pub normalized_initial_nav: f64,
    pub monetary_scale: f64,
    pub monetary_unit: &'static str,
    pub excluded_first_row_rebalance_fee: f64,
}

pub struct ReconfiguredOutput {
    pub composition: CompositionOutput,
    pub period_cash_attribution: Vec<PeriodCashAttributionRow>,
}

pub fn period_cash_attribution(
    input: &CompositionInput,
    rows: &[CompositionRow],
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<PeriodCashAttributionRow>, CompositionError> {
    let aligned = super::alignment::align(&input.sources, cancelled)?;
    if aligned.times.len() != rows.len()
        || aligned
            .times
            .iter()
            .zip(rows)
            .any(|(time, row)| *time != row.time_ms)
    {
        return Err(CompositionError::Reconciliation(
            "reconfigured output clock differs from source alignment".into(),
        ));
    }
    cash_attribution::period_rows(input, &aligned, rows, cancelled)
}

type CommonRowGrid = (
        SamplingPeriod,
        Vec<i64>,
        Vec<Vec<usize>>,
        Vec<CompositionRow>,
    );

fn one_common_row(
    input: &CompositionInput,
    period: SamplingPeriod,
    time: i64,
) -> Result<
    CommonRowGrid,
    CompositionError,
> {
    // The full input and alignment have already passed validation. Each source
    // has been trimmed to the selected aligned observation, including an
    // explicitly covered as-of observation. Never remap an alignment error.
    if input.sources.iter().any(|source| {
        source.observations.len() != 1
            || source.observations[0].time_ms > time
            || source.observations[0].valid_until_ms < time
    }) {
        return Err(CompositionError::Preflight(
            "single aligned state lacks source coverage".into(),
        ));
    }
    let indices: Vec<Vec<usize>> = input.sources.iter().map(|_| vec![0]).collect();
    let weights: Vec<f64> = input
        .sources
        .iter()
        .map(|source| f64::from(source.weight_bps) / 10_000.0)
        .collect();
    let observations: Vec<_> = input
        .sources
        .iter()
        .zip(&indices)
        .map(|(source, index)| &source.observations[index[0]])
        .collect();
    let complete = observations.iter().all(|row| {
        row.long_exposure.is_some() && row.short_exposure.is_some() && row.cash_weight.is_some()
    });
    let exposure = |select: fn(&NavObservation) -> Option<f64>| {
        complete.then(|| {
            observations
                .iter()
                .zip(&weights)
                .map(|(row, weight)| select(row).expect("complete exposure") * weight)
                .sum()
        })
    };
    let mut assets = BTreeMap::new();
    let mut gross_assets = BTreeMap::new();
    let asset_weights = observations
        .iter()
        .all(|row| row.asset_weights.is_some())
        .then(|| {
            for (row, weight) in observations.iter().zip(&weights) {
                for (asset, value) in row.asset_weights.as_ref().expect("complete assets") {
                    *assets.entry(asset.clone()).or_insert(0.0) += value * weight;
                    *gross_assets.entry(asset.clone()).or_insert(0.0) += value.abs() * weight;
                }
            }
            assets
        });
    Ok((
        period,
        vec![time],
        indices,
        vec![CompositionRow {
            rebalance_scheduled: false,
            asset_gross_weights: asset_weights.as_ref().map(|_| gross_assets),
            time_ms: time,
            equity: STARTING_INDEX,
            period_return: 0.0,
            normalized_source_nav: vec![STARTING_INDEX; input.sources.len()],
            sleeve_values: weights
                .iter()
                .map(|weight| STARTING_INDEX * weight)
                .collect(),
            weights_after_rebalance: weights.clone(),
            sleeve_pnl: vec![0.0; input.sources.len()],
            rebalance_fee: 0.0,
            gross_transfer_notional: 0.0,
            long_exposure: exposure(|row| row.long_exposure),
            short_exposure: exposure(|row| row.short_exposure),
            cash_weight: exposure(|row| row.cash_weight),
            receivable_weight: complete.then(|| observations.iter().zip(&weights)
                .map(|(row, weight)| row.receivable_weight.unwrap_or(0.0) * weight).sum()),
            position_value_weight: complete.then(|| observations.iter().zip(&weights).map(|(row,w)| row.position_value_weight.unwrap_or(row.long_exposure.unwrap()-row.short_exposure.unwrap()) * w).sum()),
            valuation_basis: if observations.iter().any(|o|o.valuation_basis==PositionValuationBasis::SeparatePositionValue) {PositionValuationBasis::SeparatePositionValue} else {PositionValuationBasis::MarketValue},
            asset_weights,
        }],
    ))
}

pub fn reconfigure(
    mut input: CompositionInput,
    requested_window: AnalysisWindow,
    calculation: AnalysisCalculation,
    cancelled: &dyn Fn() -> bool,
    progress: &dyn Fn(&str, usize, usize),
) -> Result<ReconfiguredOutput, CompositionError> {
    calculation.validate()?;
    super::alignment::validate(&input)?;
    if input.config.risk_free_rate_annual != calculation.risk_free_rate_annual {
        return Err(CompositionError::Preflight(
            "reconfiguration risk-free rates must match".into(),
        ));
    }
    if requested_window.start_time_ms > requested_window.end_time_ms {
        return Err(CompositionError::Preflight(
            "invalid requested window".into(),
        ));
    }
    let full = super::alignment::align(&input.sources, cancelled)?;
    let chosen: Vec<usize> = full
        .times
        .iter()
        .enumerate()
        .filter(|(_, t)| {
            **t >= requested_window.start_time_ms && **t <= requested_window.end_time_ms
        })
        .map(|(i, _)| i)
        .collect();
    if chosen.is_empty() {
        return Err(CompositionError::Preflight(
            "analysis_window_insufficient".into(),
        ));
    }
    for (s, source) in input.sources.iter_mut().enumerate() {
        let first = full.indices[s][chosen[0]];
        let last = full.indices[s][*chosen.last().unwrap()];
        let initial_nav = source.observations[first].nav;
        source.observations = source.observations[first..=last].to_vec();
        if let Some(ledger) = &mut source.attribution {
            ledger.starting_nav = initial_nav;
            ledger.flows = ledger
                .flows
                .iter()
                .filter(|f| f.observation_index > first && f.observation_index <= last)
                .map(|f| {
                    let mut f = f.clone();
                    f.observation_index -= first;
                    f
                })
                .collect();
            ledger.account_income = ledger.account_income.iter()
                .filter(|f| f.observation_index > first && f.observation_index <= last)
                .map(|f| { let mut f = f.clone(); f.observation_index -= first; f })
                .collect();
        }
    }
    let mut transfers = Vec::new();
    if cancelled() {
        return Err(CompositionError::Cancelled);
    }
    let (period, times, indices, rows) = if chosen.len() == 1 {
        one_common_row(&input, full.period, full.times[chosen[0]])?
    } else {
        let composed = super::accounting::allocate(&input, cancelled, progress)?;
        let aligned = composed.aligned;
        transfers = composed.transfers;
        (
            aligned.period,
            aligned.times,
            aligned.indices,
            composed.rows,
        )
    };
    progress("composition_statistics", 0, 1);
    let analysis = analyze_saved(
        input.clone(),
        period,
        times.clone(),
        indices.clone(),
        rows,
        requested_window,
        calculation,
        STARTING_INDEX,
        1.0,
        0.0,
        cancelled,
    )?;
    progress("composition_statistics", 1, 1);
    let aligned = Alignment {
        period,
        times,
        indices,
    };
    let period_cash_attribution =
        cash_attribution::period_rows_analysis(&input, &aligned, &analysis.rows, cancelled)?;
    let cumulative_sleeve_pnl = (0..input.sources.len())
        .map(|source| analysis.rows.iter().map(|row| row.sleeve_pnl[source]).sum())
        .collect();
    let total_rebalance_fees = analysis.rows.iter().map(|row| row.rebalance_fee).sum();
    let composition = CompositionOutput {
        metric_contract_version: "composition_metrics.v2+analysis_mar.v1",
        metric_definitions: analysis.metric_definitions,
        schema_version: CONTRACT,
        config: input.config,
        identities: input
            .sources
            .iter()
            .map(|source| source.identity.clone())
            .collect(),
        source_currencies: input
            .sources
            .iter()
            .map(|source| source.valuation_currency.clone())
            .collect(),
        aligned_period: period,
        start_time_ms: analysis.effective_window.start_time_ms,
        end_time_ms: analysis.effective_window.end_time_ms,
        rows: analysis.rows,
        transfers,
        metrics: analysis.metrics,
        monthly_returns: analysis.monthly_returns,
        yearly_returns: analysis.yearly_returns,
        correlations: analysis.correlations,
        correlation_matrix: analysis.correlation_matrix,
        rolling_correlations: analysis.rolling_correlations,
        cumulative_sleeve_pnl,
        total_rebalance_fees,
        variance_contributions: analysis.variance_contributions,
        trades: analysis.trades,
        trade_statistics: analysis.trade_statistics,
        attributed_trades: analysis.attributed_trades,
        cash_attribution: analysis.cash_attribution,
    };
    Ok(ReconfiguredOutput {
        composition,
        period_cash_attribution,
    })
}

fn periods_per_year(period: SamplingPeriod) -> f64 {
    match period {
        SamplingPeriod::Fixed { seconds } => 365.0 * 86_400.0 / f64::from(seconds),
        SamplingPeriod::CalendarMonths { months } => 12.0 / f64::from(months),
    }
}

fn one_point_metrics(
    row: &CompositionRow,
    period: SamplingPeriod,
) -> BTreeMap<String, MetricValue> {
    let catalog: BTreeMap<String, MetricDefinition> =
        serde_json::from_str(super::metric_catalog::JSON).expect("reviewed metric catalog");
    let mut metrics = BTreeMap::new();
    for id in catalog.keys().filter_map(|id| id.strip_prefix("metrics.")) {
        metrics.insert(
            id.to_owned(),
            MetricValue::unavailable("no_return_observations"),
        );
    }
    for (key, value) in [
        ("return_sample_count", 0.0),
        ("elapsed_years", 0.0),
        ("periods_per_year", periods_per_year(period)),
        ("scheduled_rebalances", 0.0),
        ("rebalance_count", 0.0),
        ("total_turnover", 0.0),
    ] {
        metrics.insert(
            key.into(),
            MetricValue::finite(value, "invalid_state_metric"),
        );
    }
    for (key, value) in [
        ("average_long_exposure", row.long_exposure),
        ("average_short_exposure", row.short_exposure),
        ("average_cash_weight", row.cash_weight),
    ] {
        metrics.insert(
            key.into(),
            value.map_or_else(
                || MetricValue::unavailable("source_look_through_evidence_missing"),
                |value| MetricValue::finite(value, "missing_exposure"),
            ),
        );
    }
    metrics
}

fn add_configured_mar(
    rows: &[CompositionRow],
    period: SamplingPeriod,
    mar: f64,
    metrics: &mut BTreeMap<String, MetricValue>,
) -> Result<(), CompositionError> {
    let mut excess = Vec::with_capacity(rows.len().saturating_sub(1));
    for pair in rows.windows(2) {
        let years = (pair[1].time_ms - pair[0].time_ms) as f64 / (365.0 * 86_400_000.0);
        let threshold = (mar.ln_1p() * years).exp_m1();
        let value = pair[1].equity / pair[0].equity - 1.0 - threshold;
        if !threshold.is_finite() || !value.is_finite() {
            return Err(CompositionError::Preflight(
                "configured MAR interval derivation overflow".into(),
            ));
        }
        excess.push(value);
    }
    if excess.is_empty() {
        for key in [
            "downside_risk_mar_configured",
            "annualized_downside_risk_mar_configured",
            "sortino_mar_configured",
        ] {
            metrics.insert(
                key.into(),
                MetricValue::unavailable("no_return_observations"),
            );
        }
        return Ok(());
    }
    let downside =
        (excess.iter().map(|r| r.min(0.0).powi(2)).sum::<f64>() / excess.len() as f64).sqrt();
    let annual = downside * periods_per_year(period).sqrt();
    let mean = excess.iter().sum::<f64>() / excess.len() as f64;
    metrics.insert(
        "downside_risk_mar_configured".into(),
        MetricValue::finite(downside, "nonfinite_configured_mar_downside"),
    );
    metrics.insert(
        "annualized_downside_risk_mar_configured".into(),
        MetricValue::finite(annual, "nonfinite_configured_mar_downside"),
    );
    metrics.insert(
        "sortino_mar_configured".into(),
        MetricValue::finite(
            mean / downside * periods_per_year(period).sqrt(),
            "zero_downside_deviation",
        ),
    );
    Ok(())
}

fn add_mar_definitions(definitions: &mut BTreeMap<String, MetricDefinition>, sample_count: usize) {
    for (key, formula, annualized, definition) in [
        (
            "metrics.downside_risk_mar_configured",
            "metrics.downside_risk_mar_configured.v1",
            false,
            "sqrt(sum(min(r_i-MAR_i,0)^2)/n), with effective annual MAR compounded over each actual interval.",
        ),
        (
            "metrics.annualized_downside_risk_mar_configured",
            "metrics.annualized_downside_risk_mar_configured.v1",
            true,
            "Configured-MAR downside risk times sqrt(periods_per_year).",
        ),
        (
            "metrics.sortino_mar_configured",
            "metrics.sortino_mar_configured.v1",
            true,
            "Mean(r_i-MAR_i) divided by configured-MAR downside risk, annualized.",
        ),
    ] {
        definitions.insert(
            key.into(),
            MetricDefinition {
                formula_id: formula.into(),
                unit: "ratio".into(),
                basis: if annualized { "annualized_net_nav" } else { "net_nav" }.into(),
                definition: definition.into(),
                cost_scope: "source_costs_in_nav_plus_outer_fees".into(),
                sample_basis: "return_intervals".into(),
                sample_count,
                producer: "composition/analysis.rs".into(),
                source_roles: vec!["composition_equity".into()],
            },
        );
    }
}

fn namespace_window_trade_definitions(definitions: &mut BTreeMap<String, MetricDefinition>) {
    let keys: Vec<String> = definitions
        .keys()
        .filter(|key| key.starts_with("cash_attribution.") || key.starts_with("trade_statistics."))
        .cloned()
        .collect();
    for key in keys {
        let mut definition = definitions.remove(&key).expect("existing definition");
        let namespaced = if let Some(field) = key.strip_prefix("cash_attribution.") {
            format!("analysis_cash_attribution.{field}")
        } else {
            format!(
                "analysis_trade_statistics.{}",
                key.strip_prefix("trade_statistics.")
                    .expect("filtered prefix")
            )
        };
        definition.formula_id = format!("{namespaced}.entry_after_boundary.v1");
        definition.basis = format!(
            "{}; entry_time_ms must be strictly after first_effective_time",
            definition.basis
        );
        definition.producer = "composition/analysis.rs".into();
        definitions.insert(namespaced, definition);
    }
}

#[expect(clippy::too_many_arguments, reason = "Keep source, clock, units and financial proof explicit at the attribution boundary")]
pub fn analyze_saved(
    mut input: CompositionInput,
    period: SamplingPeriod,
    times: Vec<i64>,
    indices: Vec<Vec<usize>>,
    rows: Vec<CompositionRow>,
    requested_window: AnalysisWindow,
    calculation: AnalysisCalculation,
    initial_saved_equity: f64,
    monetary_scale: f64,
    excluded_first_row_rebalance_fee: f64,
    cancelled: &dyn Fn() -> bool,
) -> Result<SavedAnalysisOutput, CompositionError> {
    calculation.validate()?;
    if rows.is_empty() || times.len() != rows.len() || indices.len() != input.sources.len() {
        return Err(CompositionError::Preflight(
            "analysis window has no saved rows".into(),
        ));
    }
    let aligned = Alignment {
        period,
        times,
        indices,
    };
    input.config.risk_free_rate_annual = calculation.risk_free_rate_annual;
    let (mut metrics, correlations, correlation_matrix, rolling_correlations, variance_contributions) =
        if rows.len() == 1 {
            (
                one_point_metrics(&rows[0], aligned.period),
                Vec::new(),
                super::correlation::empty(&input.sources),
                Vec::new(),
                Vec::new(),
            )
        } else {
            diagnostics::analyze(&input, &aligned, &rows, cancelled)?
        };
    add_configured_mar(
        &rows,
        aligned.period,
        calculation.minimum_acceptable_return_annual,
        &mut metrics,
    )?;
    let (trades, mut trade_statistics) = diagnostics::pool_trades_analysis(
        &input.sources,
        rows[0].time_ms,
        rows.last().expect("nonempty").time_ms,
    );
    let (attributed_trades, cash_attribution) =
        cash_attribution::attribute_analysis(&input, &aligned, &rows, cancelled)?;
    trade_statistics.capital_weighted_profit_factor = cash_attribution.profit_factor.clone();
    let monthly_returns = diagnostics::calendar_returns(&rows, false);
    let yearly_returns = diagnostics::calendar_returns(&rows, true);
    // The legacy catalog validates only its existing IDs. Additive MAR IDs
    // receive their separate definitions below.
    let legacy_metrics: BTreeMap<String, MetricValue> = metrics
        .iter()
        .filter(|(key, _)| !key.ends_with("_mar_configured"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let mut metric_definitions = metrics_v2::definitions(
        &legacy_metrics,
        &cash_attribution,
        &trade_statistics,
        &rows,
        monthly_returns.len(),
        &trades,
        &attributed_trades,
    )?;
    namespace_window_trade_definitions(&mut metric_definitions);
    add_mar_definitions(&mut metric_definitions, rows.len().saturating_sub(1));
    Ok(SavedAnalysisOutput {
        schema_version: "strategy_composition_analysis_result.v2",
        metric_contract_version: "composition_metrics.v2+analysis_mar.v1",
        metric_definitions,
        requested_window,
        effective_window: AnalysisWindow {
            start_time_ms: rows[0].time_ms,
            end_time_ms: rows.last().expect("nonempty").time_ms,
        },
        return_interval_count: rows.len() - 1,
        calculation,
        rows,
        metrics,
        monthly_returns,
        yearly_returns,
        correlations,
        correlation_matrix,
        rolling_correlations,
        variance_contributions,
        trades,
        trade_statistics,
        attributed_trades,
        cash_attribution,
        initial_saved_equity,
        normalized_initial_nav: STARTING_INDEX,
        monetary_scale,
        monetary_unit: "index_units",
        excluded_first_row_rebalance_fee,
    })
}
