//! Additive metric semantics. Legacy fields and the accounting clock stay fixed.
use std::collections::BTreeMap;

use super::contracts::*;
use crate::metrics::NavPerformance;

pub(super) fn extend(
    config: &CompositionConfig,
    rows: &[CompositionRow],
    nav: &NavPerformance,
    periods_per_year: f64,
    metrics: &mut BTreeMap<String, MetricValue>,
) {
    let mut put = |key: &str, value: f64, reason: &str| {
        metrics.insert(key.into(), MetricValue::finite(value, reason));
    };
    let n = nav.returns.len();
    let mean = nav.returns.iter().sum::<f64>() / n as f64;
    let downside = (nav.returns.iter().map(|r| r.min(0.0).powi(2)).sum::<f64>() / n as f64).sqrt();
    put("return_sample_count", n as f64, "no_return_observations");
    put(
        "profitable_period_ratio",
        nav.returns.iter().filter(|r| **r > 0.0).count() as f64 / n as f64,
        "no_return_observations",
    );
    put("downside_risk_mar_zero", downside, "no_return_observations");
    put(
        "annualized_downside_risk_mar_zero",
        downside * periods_per_year.sqrt(),
        "no_return_observations",
    );
    put(
        "sortino_mar_zero",
        mean / downside * periods_per_year.sqrt(),
        "no_downside_or_insufficient_observations",
    );
    // An effective annual rate compounds across the actual elapsed interval,
    // including variable-length calendar months. No linear annual/A shortcut.
    let excess: Vec<f64> = rows
        .windows(2)
        .zip(&nav.returns)
        .map(|(pair, r)| {
            let years = (pair[1].time_ms - pair[0].time_ms) as f64 / (365.0 * 86_400_000.0);
            r - (config.risk_free_rate_annual.ln_1p() * years).exp_m1()
        })
        .collect();
    let excess_mean = excess.iter().sum::<f64>() / n as f64;
    let excess_std = if n > 1 {
        (excess
            .iter()
            .map(|r| (r - excess_mean).powi(2))
            .sum::<f64>()
            / (n - 1) as f64)
            .sqrt()
    } else {
        f64::NAN
    };
    put(
        "sharpe_effective_rf",
        excess_mean / excess_std * periods_per_year.sqrt(),
        "zero_variance_or_nonfinite_excess_returns",
    );
    let underwater: Vec<f64> = nav.drawdown.iter().copied().filter(|d| *d < 0.0).collect();
    put(
        "average_underwater_drawdown",
        underwater.iter().sum::<f64>() / underwater.len() as f64,
        "no_underwater_observations",
    );
    put(
        "average_episode_drawdown",
        nav.average_drawdown,
        "insufficient_observations",
    );
    let scheduled = rows.iter().filter(|r| r.rebalance_scheduled).count();
    let active = rows
        .iter()
        .filter(|r| r.gross_transfer_notional > 0.0)
        .count();
    let turnover: f64 = rows
        .iter()
        .map(|r| r.gross_transfer_notional / (r.equity + r.rebalance_fee))
        .sum();
    put(
        "scheduled_rebalances",
        scheduled as f64,
        "invalid_event_count",
    );
    put("rebalance_count", active as f64, "invalid_event_count");
    put("total_turnover", turnover, "invalid_turnover");
    put(
        "avg_turnover",
        turnover / active as f64,
        "no_active_rebalances",
    );
    put(
        "avg_scheduled_turnover",
        turnover / scheduled as f64,
        "no_scheduled_rebalances",
    );
    // Left-endpoint time weighting is a valuation-grid estimate. Terminal
    // holdings have no subsequent holding interval and receive no time weight.
    type Select = fn(&CompositionRow) -> Option<f64>;
    for (key, select) in [
        (
            "time_weighted_long_exposure",
            (|r: &CompositionRow| r.long_exposure) as Select,
        ),
        (
            "time_weighted_short_exposure",
            (|r: &CompositionRow| r.short_exposure) as Select,
        ),
        (
            "time_weighted_cash_weight",
            (|r: &CompositionRow| r.cash_weight) as Select,
        ),
        (
            "time_weighted_gross_exposure",
            (|r: &CompositionRow| Some(r.long_exposure? + r.short_exposure?)) as Select,
        ),
        (
            "time_weighted_net_exposure",
            (|r: &CompositionRow| Some(r.long_exposure? - r.short_exposure?)) as Select,
        ),
        (
            "time_weighted_gross_holdings",
            (|r: &CompositionRow| {
                Some(
                    r.asset_gross_weights
                        .as_ref()?
                        .values()
                        .filter(|w| **w > 1e-12)
                        .count() as f64,
                )
            }) as Select,
        ),
    ] {
        let weighted = rows
            .windows(2)
            .try_fold((0.0, 0.0), |(sum, duration), pair| {
                let dt = (pair[1].time_ms - pair[0].time_ms) as f64;
                Some((sum + select(&pair[0])? * dt, duration + dt))
            });
        metrics.insert(
            key.into(),
            match weighted {
                Some((sum, duration)) => MetricValue::finite(sum / duration, "invalid_duration"),
                None => MetricValue::unavailable("source_actual_holdings_or_exposure_missing"),
            },
        );
    }
}

pub(super) fn definitions(
    metrics: &BTreeMap<String, MetricValue>,
    cash: &CashAttribution,
    trades: &TradeStatistics,
    rows: &[CompositionRow],
    month_count: usize,
    pooled: &[PooledTrade],
    attributed: &[AttributedTrade],
) -> Result<BTreeMap<String, MetricDefinition>, CompositionError> {
    let catalog: BTreeMap<String, MetricDefinition> =
        serde_json::from_str(super::metric_catalog::JSON)
            .map_err(|e| CompositionError::Preflight(format!("metric definition catalog: {e}")))?;
    let mut output = BTreeMap::new();
    for (namespace, object) in [
        ("metrics", serde_json::to_value(metrics)),
        ("cash_attribution", serde_json::to_value(cash)),
        ("trade_statistics", serde_json::to_value(trades)),
    ] {
        let object = object.map_err(|e| CompositionError::Preflight(e.to_string()))?;
        for (key, value) in object.as_object().expect("serialized metric object") {
            if value.get("value").is_none() {
                continue;
            }
            let id = format!("{namespace}.{key}");
            let mut definition = catalog.get(&id).cloned().ok_or_else(|| {
                CompositionError::Preflight(format!("unregistered composition metric: {id}"))
            })?;
            definition.sample_count = match definition.sample_basis.as_str() {
                "return_intervals" => rows.len().saturating_sub(1),
                "valuations" => rows.len(),
                "underwater_valuations" => {
                    let mut peak = rows[0].equity;
                    rows.iter()
                        .filter(|r| {
                            peak = peak.max(r.equity);
                            r.equity < peak
                        })
                        .count()
                }
                "drawdown_episodes" => {
                    let (mut peak, mut active, mut count) = (rows[0].equity, false, 0);
                    for row in rows {
                        if row.equity < peak {
                            if !active {
                                count += 1;
                            }
                            active = true;
                        } else {
                            peak = row.equity;
                            active = false;
                        }
                    }
                    count
                }
                "source_closed_cycles" => trades.included_count,
                "source_winning_cycles" => {
                    pooled.iter().filter(|t| t.trade.net_return > 0.0).count()
                }
                "source_losing_cycles" => {
                    pooled.iter().filter(|t| t.trade.net_return < 0.0).count()
                }
                "attributed_winning_cycles" => attributed
                    .iter()
                    .filter(|t| t.scope == "closed" && t.net_pnl > 0.0)
                    .count(),
                "attributed_losing_cycles" => attributed
                    .iter()
                    .filter(|t| t.scope == "closed" && t.net_pnl < 0.0)
                    .count(),
                "attributed_boundary_cycles" => attributed
                    .iter()
                    .filter(|t| t.scope == "boundary_closed")
                    .count(),
                "attributed_open_cycles" => attributed
                    .iter()
                    .filter(|t| t.scope == "open_at_end")
                    .count(),
                "attributed_all_cycles" => attributed.len(),
                "attributed_closed_cycles" => cash.closed_count,
                "active_rebalances" => rows
                    .iter()
                    .filter(|r| r.gross_transfer_notional > 0.0)
                    .count(),
                "scheduled_rebalances" => rows.iter().filter(|r| r.rebalance_scheduled).count(),
                "calendar_month_buckets" => month_count,
                "unavailable_benchmark" => 0,
                _ => {
                    return Err(CompositionError::Preflight(format!(
                        "unknown metric sample basis: {id}"
                    )))
                }
            };
            output.insert(id, definition);
        }
    }
    Ok(output)
}
