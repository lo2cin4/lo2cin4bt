use std::collections::BTreeMap;

use chrono::{Datelike, TimeZone, Utc};

use super::{alignment::Alignment, contracts::*};
use crate::metrics::{nav_performance, NavPerformance};
use crate::statistics::{
    average_ranks, correlation, lower_tail_mean, quantile, rolling_correlation, standardized_moment,
};

type Analysis = (
    BTreeMap<String, MetricValue>,
    Vec<CorrelationRow>,
    Option<CorrelationMatrix>,
    Vec<RollingCorrelationRow>,
    Vec<MetricValue>,
);

pub(super) fn analyze(
    input: &CompositionInput,
    aligned: &Alignment,
    rows: &[CompositionRow],
    cancelled: &dyn Fn() -> bool,
) -> Result<Analysis, CompositionError> {
    let equity: Vec<f64> = rows.iter().map(|r| r.equity).collect();
    // This contract uses complete UTC grids (including explicitly evidenced
    // exchange closures), not an assumed 252-session stock calendar.
    let periods_per_year = match aligned.period {
        SamplingPeriod::Fixed { seconds } => 365.0 * 86_400.0 / f64::from(seconds),
        SamplingPeriod::CalendarMonths { months } => 12.0 / f64::from(months),
    };
    let years = (rows.last().unwrap().time_ms - rows[0].time_ms) as f64 / (365.0 * 86_400_000.0);
    let nav = nav_performance(
        &equity,
        years,
        periods_per_year,
        input.config.risk_free_rate_annual,
    )
    .map_err(|e| CompositionError::Preflight(e.to_string()))?;
    let mut metrics = BTreeMap::new();
    for (key, value, reason) in [
        ("total_return", nav.total_return, "invalid_return"),
        ("cagr", nav.annualized_return, "annualization_overflow"),
        (
            "annualized_std",
            nav.annualized_std,
            "insufficient_observations",
        ),
        (
            "annualized_downside_risk",
            nav.annualized_downside_risk,
            "insufficient_observations",
        ),
        (
            "max_drawdown",
            nav.max_drawdown,
            "insufficient_observations",
        ),
        (
            "average_drawdown",
            nav.average_drawdown,
            "insufficient_observations",
        ),
        ("recovery_factor", nav.recovery_factor, "no_drawdown"),
        (
            "sharpe",
            nav.sharpe,
            "zero_variance_or_insufficient_observations",
        ),
        (
            "sortino",
            nav.sortino,
            "no_downside_or_insufficient_observations",
        ),
        ("calmar", nav.calmar, "no_drawdown"),
        (
            "periods_per_year",
            periods_per_year,
            "invalid_annualization",
        ),
        ("elapsed_years", years, "invalid_duration"),
    ] {
        metrics.insert(key.to_owned(), MetricValue::finite(value, reason));
    }
    super::metrics_v2::extend(&input.config, rows, &nav, periods_per_year, &mut metrics);
    let mut ordered = nav.returns.clone();
    ordered.sort_by(f64::total_cmp);
    for (key, value) in [
        ("var_95", quantile(&ordered, 0.05)),
        ("var_99", quantile(&ordered, 0.01)),
        ("cvar_95", lower_tail_mean(&ordered, 0.05)),
        ("cvar_99", lower_tail_mean(&ordered, 0.01)),
    ] {
        metrics.insert(
            key.to_owned(),
            MetricValue::finite(value, "no_return_observations"),
        );
    }
    let average = nav.returns.iter().sum::<f64>() / nav.returns.len() as f64;
    let std = (nav
        .returns
        .iter()
        .map(|v| (v - average).powi(2))
        .sum::<f64>()
        / nav.returns.len() as f64)
        .sqrt();
    for (key, order, offset) in [("skewness", 3, 0.0), ("kurtosis", 4, 3.0)] {
        metrics.insert(
            key.to_owned(),
            MetricValue::finite(
                standardized_moment(&nav.returns, average, std, order) - offset,
                "zero_variance",
            ),
        );
    }
    let (mut peak, mut longest_periods, mut current_periods, mut longest_ms, mut underwater) =
        (0, 0, 0, 0, false);
    for (i, dd) in nav.drawdown.iter().enumerate() {
        if *dd < 0.0 {
            underwater = true;
            current_periods += 1;
            longest_periods = longest_periods.max(current_periods);
        }
        if underwater {
            longest_ms = longest_ms.max(rows[i].time_ms - rows[peak].time_ms);
        }
        if *dd >= 0.0 {
            peak = i;
            current_periods = 0;
            underwater = false;
        }
    }
    metrics.insert(
        "max_drawdown_duration_days".into(),
        MetricValue::finite(longest_ms as f64 / 86_400_000.0, "invalid_duration"),
    );
    metrics.insert(
        "max_drawdown_duration_periods".into(),
        MetricValue::finite(longest_periods as f64, "invalid_duration"),
    );
    let months = calendar_returns(rows, false);
    if !months.is_empty() {
        for (key, value) in [
            (
                "best_month",
                months
                    .iter()
                    .map(|m| m.net_return)
                    .fold(f64::NEG_INFINITY, f64::max),
            ),
            (
                "worst_month",
                months
                    .iter()
                    .map(|m| m.net_return)
                    .fold(f64::INFINITY, f64::min),
            ),
            (
                "positive_month_ratio",
                months.iter().filter(|m| m.net_return > 0.0).count() as f64 / months.len() as f64,
            ),
        ] {
            metrics.insert(key.into(), MetricValue::finite(value, "no_months"));
        }
    } else {
        for key in ["best_month", "worst_month", "positive_month_ratio"] {
            metrics.insert(
                key.into(),
                MetricValue::unavailable("valuation_grid_cannot_resolve_calendar_months"),
            );
        }
    }
    // A composition is not an asset and has no implied buy-and-hold benchmark.
    for key in [
        "bah_total_return",
        "bah_cagr",
        "bah_sharpe",
        "benchmark_correlation",
        "excess_return",
        "alpha",
        "beta",
    ] {
        metrics.insert(
            key.into(),
            MetricValue::unavailable("benchmark_not_selected"),
        );
    }
    let complete_exposure = rows.iter().all(|r| r.long_exposure.is_some());
    for (key, extract) in [
        ("average_long_exposure", 0),
        ("average_short_exposure", 1),
        ("average_cash_weight", 2),
    ] {
        let value = if complete_exposure {
            MetricValue::finite(
                rows.iter()
                    .map(|r| {
                        match extract {
                            0 => r.long_exposure,
                            1 => r.short_exposure,
                            _ => r.cash_weight,
                        }
                        .unwrap()
                    })
                    .sum::<f64>()
                    / rows.len() as f64,
                "missing_exposure",
            )
        } else {
            MetricValue::unavailable("source_look_through_evidence_missing")
        };
        metrics.insert(key.into(), value);
    }
    metrics.insert(
        "avg_holdings".into(),
        if rows.iter().all(|r| r.asset_weights.is_some()) {
            MetricValue::finite(
                rows.iter()
                    .map(|r| {
                        r.asset_weights
                            .as_ref()
                            .unwrap()
                            .values()
                            .filter(|w| w.abs() > 1e-12)
                            .count()
                    })
                    .sum::<usize>() as f64
                    / rows.len() as f64,
                "missing_holdings",
            )
        } else {
            MetricValue::unavailable("source_actual_holdings_evidence_missing")
        },
    );

    let mut members = Vec::with_capacity(input.sources.len());
    let mut daily = Vec::new();
    let closes = super::correlation::daily_closes(aligned);
    for (i, source) in input.sources.iter().enumerate() {
        if cancelled() {
            return Err(CompositionError::Cancelled);
        }
        let source_equity: Vec<f64> = aligned.indices[i]
            .iter()
            .map(|j| source.observations[*j].nav)
            .collect();
        let perf = nav_performance(
            &source_equity,
            years,
            periods_per_year,
            input.config.risk_free_rate_annual,
        )
        .map_err(|e| CompositionError::Preflight(e.to_string()))?;
        members.push(perf);
        if closes.len() >= 2 {
            let equity: Vec<_> = closes.iter().map(|&j| source_equity[j]).collect();
            daily.push(
                nav_performance(
                    &equity,
                    (equity.len() - 1) as f64 / 365.0,
                    365.0,
                    input.config.risk_free_rate_annual,
                )
                .map_err(|e| CompositionError::Preflight(e.to_string()))?,
            );
        }
    }
    let correlations = pairwise(&members, cancelled)?;
    // Reuse both the aligned returns and the existing triangular pair table on daily grids.
    let matrix = if aligned.period == (SamplingPeriod::Fixed { seconds: 86_400 }) {
        super::correlation::matrix(&input.sources, &members, &correlations, cancelled)?
    } else {
        let daily_pairs = pairwise(&daily, cancelled)?;
        super::correlation::matrix(&input.sources, &daily, &daily_pairs, cancelled)?
    };
    let mut rolling = Vec::new();
    for &[a, b] in &input.config.rolling_pairs {
        if cancelled() {
            return Err(CompositionError::Cancelled);
        }
        for (i, value) in rolling_correlation(&members[a].returns, &members[b].returns, input.config.rolling_window)
            .into_iter()
            .enumerate()
        {
            rolling.push(RollingCorrelationRow {
                time_ms: rows[i + input.config.rolling_window].time_ms,
                left: a,
                right: b,
                sample_count: input.config.rolling_window,
                pearson: corr_metric(value, input.config.rolling_window),
            });
        }
    }
    let contributions: Vec<Vec<f64>> = (0..=input.sources.len())
        .map(|source| {
            rows.windows(2)
                .map(|pair| {
                    if source == input.sources.len() {
                        -pair[1].rebalance_fee / pair[0].equity
                    } else {
                        pair[1].sleeve_pnl[source] / pair[0].equity
                    }
                })
                .collect()
        })
        .collect();
    let variance = covariance(&nav.returns, &nav.returns);
    let risk_contributions = contributions
        .iter()
        .map(|c| {
            MetricValue::finite(
                covariance(c, &nav.returns) / variance,
                "zero_portfolio_variance_or_insufficient_observations",
            )
        })
        .collect();
    Ok((metrics, correlations, matrix, rolling, risk_contributions))
}

fn pairwise(
    members: &[NavPerformance],
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<CorrelationRow>, CompositionError> {
    let ranks: Vec<Vec<f64>> = members.iter().map(|m| average_ranks(&m.returns)).collect();
    let mut correlations = Vec::new();
    for a in 0..members.len() {
        for b in a..members.len() {
            if cancelled() {
                return Err(CompositionError::Cancelled);
            }
            let n = members[a].returns.len();
            correlations.push(CorrelationRow {
                left: a,
                right: b,
                sample_count: n,
                pearson: corr_metric(correlation(&members[a].returns, &members[b].returns), n),
                spearman: corr_metric(correlation(&ranks[a], &ranks[b]), n),
                joint_loss_frequency: MetricValue::finite(
                    members[a].returns
                        .iter()
                        .zip(&members[b].returns)
                        .filter(|(x, y)| **x < 0.0 && **y < 0.0)
                        .count() as f64
                        / n as f64,
                    "no_returns",
                ),
                joint_drawdown_frequency: MetricValue::finite(
                    members[a].drawdown[1..]
                        .iter()
                        .zip(&members[b].drawdown[1..])
                        .filter(|(x, y)| **x < 0.0 && **y < 0.0)
                        .count() as f64
                        / n as f64,
                    "no_returns",
                ),
            });
        }
    }
    Ok(correlations)
}

fn corr_metric(value: Option<f64>, n: usize) -> MetricValue {
    MetricValue::finite(
        value.unwrap_or(f64::NAN),
        if n < 2 {
            "insufficient_observations"
        } else {
            "constant_or_numerically_degenerate_returns"
        },
    )
}

fn covariance(a: &[f64], b: &[f64]) -> f64 {
    if a.len() != b.len() || a.len() < 2 {
        return f64::NAN;
    }
    let ma = a.iter().sum::<f64>() / a.len() as f64;
    let mb = b.iter().sum::<f64>() / b.len() as f64;
    a.iter()
        .zip(b)
        .map(|(x, y)| (x - ma) * (y - mb))
        .sum::<f64>()
        / (a.len() - 1) as f64
}

pub(super) fn calendar_returns(rows: &[CompositionRow], yearly: bool) -> Vec<CalendarReturnRow> {
    let mut grouped: BTreeMap<String, (f64, usize)> = BTreeMap::new();
    for pair in rows.windows(2) {
        let row = &pair[1];
        // End-labelled interval ending exactly at midnight belongs to the
        // preceding calendar period. No zero seed return is counted.
        let time = Utc
            .timestamp_millis_opt(row.time_ms - 1)
            .single()
            .expect("validated time");
        let from = Utc
            .timestamp_millis_opt(pair[0].time_ms)
            .single()
            .expect("validated time");
        if from.year() != time.year() || (!yearly && from.month() != time.month()) {
            // A weekly or quarterly interval can straddle a reporting boundary.
            // Its entire return must not be assigned to the ending month/year.
            // Finer, proved valuations are needed to recover that breakdown.
            return Vec::new();
        }
        let key = if yearly {
            format!("{:04}", time.year())
        } else {
            format!("{:04}-{:02}", time.year(), time.month())
        };
        let entry = grouped.entry(key).or_insert((1.0, 0));
        entry.0 *= 1.0 + row.period_return;
        entry.1 += 1;
    }
    grouped
        .into_iter()
        .map(|(period, (factor, interval_count))| CalendarReturnRow {
            period,
            net_return: factor - 1.0,
            interval_count,
        })
        .collect()
}

pub(super) fn pool_trades(
    sources: &[StrategySource],
    start: i64,
    end: i64,
) -> (Vec<PooledTrade>, TradeStatistics) {
    pool_trades_with_boundary(sources, start, end, false)
}

pub(super) fn pool_trades_analysis(
    sources: &[StrategySource],
    start: i64,
    end: i64,
) -> (Vec<PooledTrade>, TradeStatistics) {
    pool_trades_with_boundary(sources, start, end, true)
}

fn pool_trades_with_boundary(
    sources: &[StrategySource],
    start: i64,
    end: i64,
    exclude_entry_at_start: bool,
) -> (Vec<PooledTrade>, TradeStatistics) {
    let mut trades = Vec::new();
    let mut missing = Vec::new();
    let mut excluded = 0;
    for (source_index, source) in sources.iter().enumerate() {
        match &source.closed_asset_trades {
            None => missing.push(source_index),
            Some(ledger) => {
                for trade in ledger {
                    if trade.entry_time_ms >= start
                        && !(exclude_entry_at_start && trade.entry_time_ms == start)
                        && trade.exit_time_ms <= end
                    {
                        trades.push(PooledTrade {
                            source_index,
                            trade: trade.clone(),
                        });
                    } else {
                        excluded += 1;
                    }
                }
            }
        }
    }
    trades.sort_by(|a, b| {
        (a.trade.exit_time_ms, a.source_index, &a.trade.trade_id).cmp(&(
            b.trade.exit_time_ms,
            b.source_index,
            &b.trade.trade_id,
        ))
    });
    let wins: Vec<f64> = trades
        .iter()
        .map(|t| t.trade.net_return)
        .filter(|r| *r > 0.0)
        .collect();
    let losses: Vec<f64> = trades
        .iter()
        .map(|t| t.trade.net_return)
        .filter(|r| *r < 0.0)
        .collect();
    let all = |value: f64, reason: &str| {
        if missing.is_empty() {
            MetricValue::finite(value, reason)
        } else {
            MetricValue::unavailable("source_closed_asset_trade_ledger_missing")
        }
    };
    let summary = TradeStatistics {
        basis: if exclude_entry_at_start {
            "analysis_closed_asset_trades_entry_strictly_after_first_effective_row_unweighted_count.v1"
        } else {
            "closed_asset_trades_fully_within_common_range_unweighted_count"
        },
        included_count: trades.len(),
        excluded_boundary_count: excluded,
        win_rate: all(
            wins.len() as f64 / trades.len() as f64,
            "no_closed_asset_trades",
        ),
        average_trade_return: all(
            trades.iter().map(|t| t.trade.net_return).sum::<f64>() / trades.len() as f64,
            "no_closed_asset_trades",
        ),
        average_winning_trade_return: all(
            wins.iter().sum::<f64>() / wins.len() as f64,
            "no_winning_trades",
        ),
        average_losing_trade_return: all(
            losses.iter().sum::<f64>() / losses.len() as f64,
            "no_losing_trades",
        ),
        capital_weighted_profit_factor: MetricValue::unavailable(
            "requires_sleeve_allocated_trade_cash_pnl_not_sum_of_trade_percentages",
        ),
        missing_ledger_sources: missing,
    };
    (trades, summary)
}
