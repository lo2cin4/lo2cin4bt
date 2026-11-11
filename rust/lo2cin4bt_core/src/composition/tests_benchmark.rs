use super::{compare_benchmark, BenchmarkObservation, CompositionRow};
fn rows(values: &[f64]) -> Vec<CompositionRow> {
    values
        .iter()
        .enumerate()
        .map(|(i, value)| CompositionRow {
            time_ms: i as i64 * 86_400_000,
            equity: *value,
            period_return: 0.0,
            rebalance_scheduled: false,
            asset_gross_weights: None,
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
fn observations(values: &[f64]) -> Vec<BenchmarkObservation> {
    values
        .iter()
        .enumerate()
        .map(|(i, v)| BenchmarkObservation {
            event_time_ms: i as i64 * 86_400_000,
            available_time_ms: i as i64 * 86_400_000,
            valid_until_ms: i as i64 * 86_400_000,
            value: *v,
        })
        .collect()
}
#[test]
fn benchmark_complete_and_strategy_namespaces_do_not_share_bah_identity() {
    let portfolio = rows(&[100.0, 110.0, 99.0, 118.8]);
    let source = observations(&[100.0, 105.0, 94.5, 108.675]);
    for passive in [true, false] {
        let out = compare_benchmark(&portfolio, &source, 0, 259_200_000, passive, 0.04, &|| {
            false
        })
        .unwrap();
        assert_eq!(out.n_paired_intervals, 3);
        assert!(out.complete_window_coverage);
        assert!((out.metrics["total_return"].value.unwrap() - 0.08675).abs() < 1e-12);
        assert!((out.metrics["excess_return"].value.unwrap() - 0.10125).abs() < 1e-12);
        assert_eq!(
            out.metric_definitions["total_return"].formula_id,
            format!("{}.total_return.v1", out.namespace)
        );
        assert!(out.metrics["alpha_period"].value.is_some());
        assert_eq!(
            out.alignment.iter().filter(|r| r.paired_interval).count(),
            3
        );
    }
}
#[test]
fn benchmark_interior_gap_never_bridges_and_future_stale_are_explicit() {
    let portfolio = rows(&[100.0, 110.0, 115.0, 120.0, 130.0, 135.0]);
    let mut source = observations(&[100.0, 105.0, 110.0, 120.0, 125.0, 130.0]);
    source.remove(2);
    let out =
        compare_benchmark(&portfolio, &source, 0, 432_000_000, true, 0.03, &|| false).unwrap();
    assert_eq!(out.n_paired_intervals, 3);
    assert_eq!(out.n_dropped_intervals, 2);
    assert!(!out.paired_contiguous);
    assert_eq!(
        out.metrics["total_return"].unavailable_reason.as_deref(),
        Some("benchmark_window_coverage_incomplete")
    );
    assert_eq!(
        out.metrics["information_ratio_annualized"]
            .unavailable_reason
            .as_deref(),
        Some("benchmark_noncontiguous_intervals")
    );
    assert_eq!(
        out.alignment[2].unavailable_reason.as_deref(),
        Some("benchmark_stale")
    );
    let mut future = observations(&[100.0, 105.0]);
    future[0].available_time_ms = 1;
    future[0].valid_until_ms = 1;
    let out = compare_benchmark(&portfolio[..2], &future, 0, 86_400_000, true, 0.0, &|| {
        false
    })
    .unwrap();
    assert_eq!(out.n_paired_intervals, 0);
    assert_eq!(
        out.alignment[0].unavailable_reason.as_deref(),
        Some("benchmark_not_yet_available")
    );
}
#[test]
fn benchmark_onepoint_zero_variance_and_cancel_are_not_invented_returns() {
    let portfolio = rows(&[100.0, 110.0, 100.0]);
    let source = observations(&[100.0, 100.0, 100.0]);
    let one =
        compare_benchmark(&portfolio[..1], &source[..1], 0, 0, false, 0.0, &|| false).unwrap();
    assert_eq!(one.n_paired_intervals, 0);
    assert!(one.metrics.values().all(|v| v.value.is_none()));
    let out = compare_benchmark(&portfolio, &source, 0, 172_800_000, true, 0.0, &|| false).unwrap();
    assert_eq!(
        out.metrics["beta"].unavailable_reason.as_deref(),
        Some("benchmark_zero_variance")
    );
    assert!(
        compare_benchmark(&portfolio, &source, 0, 172_800_000, true, 0.0, &|| true)
            .unwrap_err()
            .contains("cancelled")
    );
}

#[test]
fn benchmark_exact_growth_and_proportional_precision_vectors() {
    let portfolio = rows(&[100.0, 102.0, 101.0, 105.0]);
    let constant = observations(&[100.0, 110.0, 121.0, 133.1]);
    let out =
        compare_benchmark(&portfolio, &constant, 0, 259_200_000, true, 0.04, &|| false).unwrap();
    assert_eq!(
        out.metrics["beta"].unavailable_reason.as_deref(),
        Some("benchmark_zero_variance")
    );
    assert_eq!(
        out.metrics["alpha_period"].unavailable_reason.as_deref(),
        Some("benchmark_zero_variance")
    );
    let proportional = observations(&[200.0, 204.0, 202.0, 210.0]);
    let out = compare_benchmark(
        &portfolio,
        &proportional,
        0,
        259_200_000,
        false,
        0.04,
        &|| false,
    )
    .unwrap();
    assert!((out.metrics["beta"].value.unwrap() - 1.0).abs() < 1e-10);
    assert!(out.metrics["alpha_period"].value.unwrap().abs() < 1e-10);
    for key in ["information_ratio_period", "information_ratio_annualized"] {
        assert_eq!(
            out.metrics[key].unavailable_reason.as_deref(),
            Some("benchmark_zero_tracking_error")
        );
    }
    // Variation much smaller than typical returns but well above propagated division rounding is retained.
    let small = observations(&[100.0, 100.00000001, 100.00000004, 100.00000002]);
    let out = compare_benchmark(&portfolio, &small, 0, 259_200_000, true, 0.0, &|| false).unwrap();
    assert!(out.metrics["beta"].value.is_some());
}
