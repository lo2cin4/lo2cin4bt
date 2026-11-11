//! Additive benchmark comparisons on adjacent original saved NAV intervals.
use super::{CompositionRow, MetricDefinition, MetricValue};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const YEAR_MS: f64 = 365.0 * 86_400_000.0;

fn same_f64_sample(a: f64, b: f64) -> bool {
    if a == b {
        return true;
    }
    let scale = a.abs().max(b.abs()).max(1.0);
    (a - b).abs() <= 8.0 * f64::EPSILON * scale
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BenchmarkObservation {
    pub event_time_ms: i64,
    pub available_time_ms: i64,
    pub valid_until_ms: i64,
    pub value: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct BenchmarkAlignmentRow {
    pub time_ms: i64,
    pub portfolio_nav: f64,
    pub benchmark_value: Option<f64>,
    pub benchmark_normalized_nav: Option<f64>,
    pub benchmark_available_time_ms: Option<i64>,
    pub benchmark_valid_until_ms: Option<i64>,
    pub paired_interval: bool,
    pub unavailable_reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct BenchmarkComparison {
    #[serde(skip)]
    pub alignment: Vec<BenchmarkAlignmentRow>,
    pub schema_version: &'static str,
    pub namespace: String,
    pub precision_policy: &'static str,
    pub n_portfolio_intervals: usize,
    pub n_paired_intervals: usize,
    pub n_dropped_intervals: usize,
    pub paired_contiguous: bool,
    pub complete_window_coverage: bool,
    pub paired_elapsed_ms: i64,
    pub metrics: BTreeMap<String, MetricValue>,
    pub metric_definitions: BTreeMap<String, MetricDefinition>,
    pub sample_counts: BTreeMap<String, usize>,
}

pub fn compare(
    rows: &[CompositionRow],
    observations: &[BenchmarkObservation],
    coverage_start_ms: i64,
    coverage_end_ms: i64,
    passive: bool,
    rf_annual: f64,
    cancelled: &dyn Fn() -> bool,
) -> Result<BenchmarkComparison, String> {
    if rows.is_empty()
        || observations.is_empty()
        || observations.len() > 250_000
        || coverage_start_ms > coverage_end_ms
        || !rf_annual.is_finite()
        || rf_annual <= -1.0
    {
        return Err("composition_benchmark_input_invalid".into());
    }
    for (i, observation) in observations.iter().enumerate() {
        if !observation.value.is_finite()
            || observation.value <= 0.0
            || observation.event_time_ms > observation.available_time_ms
            || observation.available_time_ms > observation.valid_until_ms
            || (i > 0 && observations[i - 1].available_time_ms >= observation.available_time_ms)
        {
            return Err("composition_benchmark_observation_invalid".into());
        }
    }
    let mut points = Vec::with_capacity(rows.len());
    let mut alignment = Vec::with_capacity(rows.len());
    for (i, row) in rows.iter().enumerate() {
        if cancelled() {
            return Err("composition cancelled".into());
        }
        if !row.equity.is_finite()
            || row.equity <= 0.0
            || (i > 0 && rows[i - 1].time_ms >= row.time_ms)
        {
            return Err("composition_benchmark_portfolio_grid_invalid".into());
        }
        let eligible = observations.partition_point(|o| o.available_time_ms <= row.time_ms);
        let point =
            if eligible == 0 || row.time_ms < coverage_start_ms || row.time_ms > coverage_end_ms {
                None
            } else {
                let o = &observations[eligible - 1];
                if o.event_time_ms <= row.time_ms && row.time_ms <= o.valid_until_ms {
                    Some(o.value)
                } else {
                    None
                }
            };
        let original = if eligible == 0 {
            None
        } else {
            Some(&observations[eligible - 1])
        };
        alignment.push(BenchmarkAlignmentRow {
            time_ms: row.time_ms,
            portfolio_nav: row.equity,
            benchmark_value: point,
            benchmark_normalized_nav: None,
            benchmark_available_time_ms: original.map(|o| o.available_time_ms),
            benchmark_valid_until_ms: original.map(|o| o.valid_until_ms),
            paired_interval: false,
            unavailable_reason: if point.is_some() {
                None
            } else {
                Some(
                    if row.time_ms < coverage_start_ms || row.time_ms > coverage_end_ms {
                        "benchmark_outside_coverage"
                    } else if eligible == 0 {
                        "benchmark_not_yet_available"
                    } else {
                        "benchmark_stale"
                    }
                    .into(),
                )
            },
        });
        points.push(point);
    }
    if let Some(first) = points[0] {
        for row in &mut alignment {
            row.benchmark_normalized_nav = row.benchmark_value.and_then(|v| {
                let n = v / first * 100.0;
                n.is_finite().then_some(n)
            });
        }
    }
    let mut pairs = Vec::new();
    let mut elapsed: i64 = 0;
    for i in 1..rows.len() {
        if let (Some(left), Some(right)) = (points[i - 1], points[i]) {
            let duration = rows[i]
                .time_ms
                .checked_sub(rows[i - 1].time_ms)
                .ok_or("composition_benchmark_duration_overflow")?;
            elapsed = elapsed
                .checked_add(duration)
                .ok_or("composition_benchmark_duration_overflow")?;
            alignment[i].paired_interval = true;
            pairs.push((
                i,
                rows[i].equity / rows[i - 1].equity - 1.0,
                right / left - 1.0,
                duration,
            ));
        }
    }
    let n = pairs.len();
    let contiguous = n > 0 && pairs.windows(2).all(|p| p[1].0 == p[0].0 + 1);
    let full = n > 0 && n == rows.len() - 1;
    let namespace = if passive {
        "benchmark_passive"
    } else {
        "benchmark_strategy"
    };
    let mut result = BenchmarkComparison {
        alignment,
        schema_version: "composition_benchmark_comparison.v1",
        namespace: namespace.into(),
        precision_policy: "f64_scaled_ulp_sample_degeneracy.v2",
        n_portfolio_intervals: rows.len() - 1,
        n_paired_intervals: n,
        n_dropped_intervals: rows.len() - 1 - n,
        paired_contiguous: contiguous,
        complete_window_coverage: full,
        paired_elapsed_ms: elapsed,
        metrics: BTreeMap::new(),
        metric_definitions: BTreeMap::new(),
        sample_counts: BTreeMap::new(),
    };
    let descriptions = [
        ("total_return", "ratio", "B_last/B_first-1; every original portfolio interval must be covered"),
        ("cagr", "ratio/year", "(B_last/B_first)^(365 days/elapsed)-1; complete same window"),
        ("excess_return", "ratio", "P_last/P_first-B_last/B_first; complete same window"),
        ("sharpe_annualized", "ratio", "mean(rb-rf_i)/sample_sd(rb)*sqrt(n/elapsed_years); full window only"),
        ("beta", "ratio", "sample_covariance(portfolio_returns,benchmark_returns)/sample_variance(benchmark_returns)"),
        ("alpha_period", "ratio", "mean(rp-rf_i)-beta*mean(rb-rf_i); rf_i=(1+rf_annual)^(duration/365 days)-1"),
        ("correlation", "ratio", "sample_covariance(rp,rb)/sqrt(sample_variance(rp)*sample_variance(rb))"),
        ("tracking_error_period", "ratio", "sample_standard_deviation(rp-rb) on paired adjacent original intervals"),
        ("information_ratio_period", "ratio", "mean(rp-rb)/sample_standard_deviation(rp-rb)"),
        ("information_ratio_annualized", "ratio", "period IR*sqrt(n_paired/paired_elapsed_years), only a single contiguous paired span"),
    ];
    for (key, unit, definition) in descriptions {
        result.metrics.insert(
            key.into(),
            MetricValue::unavailable(if n == 0 {
                "benchmark_no_return_intervals"
            } else {
                "benchmark_insufficient_samples"
            }),
        );
        result.sample_counts.insert(key.into(), n);
        result.metric_definitions.insert(
            key.into(),
            MetricDefinition {
                formula_id: format!("{namespace}.{key}.v1"),
                unit: unit.into(),
                basis: "adjacent_original_portfolio_grid_no_gap_bridging".into(),
                definition: definition.into(),
                cost_scope: "portfolio saved after-cost NAV; benchmark retained series semantics"
                    .into(),
                sample_basis: "independently recorded n_paired_intervals; elapsed 365-day year"
                    .into(),
                sample_count: n,
                producer: "composition::benchmark::compare".into(),
                source_roles: vec!["composition_benchmark_alignment".into()],
            },
        );
    }
    if full {
        let b_ratio = points[points.len() - 1].unwrap() / points[0].unwrap();
        let p_ratio = rows[rows.len() - 1].equity / rows[0].equity;
        result.metrics.insert(
            "total_return".into(),
            MetricValue::finite(b_ratio - 1.0, "benchmark_derived_nonfinite"),
        );
        result.metrics.insert(
            "cagr".into(),
            MetricValue::finite(
                b_ratio.powf(YEAR_MS / elapsed as f64) - 1.0,
                "benchmark_derived_nonfinite",
            ),
        );
        result.metrics.insert(
            "excess_return".into(),
            MetricValue::finite(p_ratio - b_ratio, "benchmark_derived_nonfinite"),
        );
    } else {
        for key in ["total_return", "cagr", "excess_return"] {
            result.metrics.insert(
                key.into(),
                MetricValue::unavailable(if rows.len() == 1 {
                    "benchmark_no_return_intervals"
                } else {
                    "benchmark_window_coverage_incomplete"
                }),
            );
            result.sample_counts.insert(key.into(), 0);
            result.metric_definitions.get_mut(key).unwrap().sample_count = 0;
        }
    }
    if n < 2 {
        return Ok(result);
    }
    let mean_p = pairs.iter().map(|p| p.1).sum::<f64>() / n as f64;
    let mean_b = pairs.iter().map(|p| p.2).sum::<f64>() / n as f64;
    let mean_a = mean_p - mean_b;
    let variance_p_raw = pairs.iter().map(|p| (p.1 - mean_p).powi(2)).sum::<f64>() / (n - 1) as f64;
    let variance_b_raw = pairs.iter().map(|p| (p.2 - mean_b).powi(2)).sum::<f64>() / (n - 1) as f64;
    let variance_p = if pairs
        .windows(2)
        .all(|window| same_f64_sample(window[0].1, window[1].1))
    {
        0.0
    } else {
        variance_p_raw
    };
    let variance_b = if pairs
        .windows(2)
        .all(|window| same_f64_sample(window[0].2, window[1].2))
    {
        0.0
    } else {
        variance_b_raw
    };
    let covariance = pairs
        .iter()
        .map(|p| (p.1 - mean_p) * (p.2 - mean_b))
        .sum::<f64>()
        / (n - 1) as f64;
    let tracking_raw = (pairs
        .iter()
        .map(|p| (p.1 - p.2 - mean_a).powi(2))
        .sum::<f64>()
        / (n - 1) as f64)
        .sqrt();
    let tracking = if pairs
        .windows(2)
        .all(|window| same_f64_sample(window[0].1 - window[0].2, window[1].1 - window[1].2))
    {
        0.0
    } else {
        tracking_raw
    };
    result.metrics.insert(
        "tracking_error_period".into(),
        MetricValue::finite(tracking, "benchmark_derived_nonfinite"),
    );
    if variance_b > 0.0 {
        if full {
            let mean_rf = pairs
                .iter()
                .map(|p| (p.3 as f64 / YEAR_MS * rf_annual.ln_1p()).exp_m1())
                .sum::<f64>()
                / n as f64;
            result.metrics.insert(
                "sharpe_annualized".into(),
                MetricValue::finite(
                    (mean_b - mean_rf) / variance_b.sqrt()
                        * (n as f64 * YEAR_MS / elapsed as f64).sqrt(),
                    "derived_rate_nonfinite",
                ),
            );
        } else {
            result.metrics.insert(
                "sharpe_annualized".into(),
                MetricValue::unavailable("benchmark_window_coverage_incomplete"),
            );
        }
        let beta = covariance / variance_b;
        result.metrics.insert(
            "beta".into(),
            MetricValue::finite(beta, "benchmark_derived_nonfinite"),
        );
        let rates: Vec<f64> = pairs
            .iter()
            .map(|p| (p.3 as f64 / YEAR_MS * rf_annual.ln_1p()).exp_m1())
            .collect();
        let mean_rf = rates.iter().sum::<f64>() / n as f64;
        result.metrics.insert(
            "alpha_period".into(),
            MetricValue::finite(
                (mean_p - mean_rf) - beta * (mean_b - mean_rf),
                "derived_rate_nonfinite",
            ),
        );
        if variance_p > 0.0 {
            result.metrics.insert(
                "correlation".into(),
                MetricValue::finite(
                    covariance / (variance_p * variance_b).sqrt(),
                    "benchmark_derived_nonfinite",
                ),
            );
        } else {
            result.metrics.insert(
                "correlation".into(),
                MetricValue::unavailable("benchmark_zero_portfolio_variance"),
            );
        }
    } else {
        for key in ["beta", "alpha_period", "correlation", "sharpe_annualized"] {
            result.metrics.insert(
                key.into(),
                MetricValue::unavailable("benchmark_zero_variance"),
            );
        }
    }
    if tracking > 0.0 {
        let ir = mean_a / tracking;
        result.metrics.insert(
            "information_ratio_period".into(),
            MetricValue::finite(ir, "benchmark_derived_nonfinite"),
        );
        result.metrics.insert(
            "information_ratio_annualized".into(),
            if contiguous {
                MetricValue::finite(
                    ir * (n as f64 * YEAR_MS / elapsed as f64).sqrt(),
                    "benchmark_derived_nonfinite",
                )
            } else {
                MetricValue::unavailable("benchmark_noncontiguous_intervals")
            },
        );
    } else {
        for key in ["information_ratio_period", "information_ratio_annualized"] {
            result.metrics.insert(
                key.into(),
                MetricValue::unavailable("benchmark_zero_tracking_error"),
            );
        }
    }
    Ok(result)
}

#[cfg(test)]
mod xm0c_tests {
    use super::{compare, BenchmarkObservation, CompositionRow};

    fn rows(times: &[i64]) -> Vec<CompositionRow> {
        times
            .iter()
            .map(|time_ms| CompositionRow {
                rebalance_scheduled: false,
                asset_gross_weights: None,
                time_ms: *time_ms,
                equity: 100.0,
                period_return: 0.0,
                normalized_source_nav: vec![],
                sleeve_values: vec![],
                weights_after_rebalance: vec![],
                sleeve_pnl: vec![],
                rebalance_fee: 0.0,
                gross_transfer_notional: 0.0,
                long_exposure: None,
                short_exposure: None,
                cash_weight: None,
                receivable_weight: None,
                position_value_weight: None, valuation_basis: crate::composition::PositionValuationBasis::MarketValue,
                asset_weights: None,
            })
            .collect()
    }

    #[test]
    fn benchmark_alignment_honors_valuation_time_and_exact_ttl() {
        let portfolio = rows(&[0, 50, 100, 200, 300]);
        let observations = vec![
            BenchmarkObservation {
                event_time_ms: 0,
                available_time_ms: 0,
                valid_until_ms: 0,
                value: 100.0,
            },
            BenchmarkObservation {
                event_time_ms: 100,
                available_time_ms: 100,
                valid_until_ms: 200,
                value: 110.0,
            },
            BenchmarkObservation {
                event_time_ms: 200,
                available_time_ms: 201,
                valid_until_ms: 250,
                value: 120.0,
            },
        ];

        let result = compare(&portfolio, &observations, 0, 300, true, 0.0, &|| false).unwrap();
        assert_eq!(result.alignment[0].benchmark_value, Some(100.0));
        assert_eq!(
            result.alignment[1].unavailable_reason.as_deref(),
            Some("benchmark_stale")
        );
        assert_eq!(result.alignment[2].benchmark_value, Some(110.0));
        assert_eq!(result.alignment[3].benchmark_value, Some(110.0));
        assert_eq!(
            result.alignment[4].unavailable_reason.as_deref(),
            Some("benchmark_stale")
        );
    }

    #[test]
    fn benchmark_does_not_backfill_first_price_or_future_observation_mutations() {
        let before_first = rows(&[50]);
        let observations = vec![BenchmarkObservation {
            event_time_ms: 100,
            available_time_ms: 100,
            valid_until_ms: 200,
            value: 110.0,
        }];
        let result = compare(&before_first, &observations, 0, 50, true, 0.0, &|| false).unwrap();
        assert_eq!(result.alignment[0].benchmark_value, None);
        assert_eq!(
            result.alignment[0].unavailable_reason.as_deref(),
            Some("benchmark_not_yet_available")
        );

        let portfolio = rows(&[0, 100]);
        let mut original = vec![
            BenchmarkObservation {
                event_time_ms: 0,
                available_time_ms: 0,
                valid_until_ms: 100,
                value: 100.0,
            },
            BenchmarkObservation {
                event_time_ms: 100,
                available_time_ms: 100,
                valid_until_ms: 200,
                value: 110.0,
            },
        ];
        let baseline = compare(&portfolio, &original, 0, 100, true, 0.0, &|| false).unwrap();
        let baseline_prefix =
            compare(&portfolio[..1], &original[..1], 0, 0, true, 0.0, &|| false).unwrap();
        original[1].value = 999.0;
        let mutated = compare(&portfolio, &original, 0, 100, true, 0.0, &|| false).unwrap();
        assert_eq!(
            baseline.alignment[0].benchmark_value,
            mutated.alignment[0].benchmark_value
        );
        assert_eq!(mutated.alignment[1].benchmark_value, Some(999.0));
        assert_eq!(
            baseline_prefix.alignment[0].benchmark_value,
            baseline.alignment[0].benchmark_value
        );
        assert_eq!(
            baseline_prefix.alignment[0].benchmark_value,
            mutated.alignment[0].benchmark_value
        );
    }
}
