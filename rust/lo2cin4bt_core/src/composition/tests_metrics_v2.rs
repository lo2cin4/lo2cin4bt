use super::*;

fn numeric(out: &CompositionOutput, key: &str) -> f64 {
    out.metrics
        .get(key)
        .unwrap_or_else(|| panic!("missing {key}"))
        .value
        .unwrap()
}

#[test]
fn metrics_v2_full_sample_sortino_preserves_legacy_and_uses_real_intervals() {
    let mut value = input();
    value.config.risk_free_rate_annual = 0.0;
    value.sources = vec![source(
        "only",
        &[100., 90., 99., 108.9, 119.79],
        86400,
        10000,
    )];
    let out = run(value);
    assert_abs_diff_eq!(
        numeric(&out, "sortino_mar_zero"),
        365.0_f64.sqrt(),
        epsilon = 1e-9
    );
    assert_abs_diff_eq!(
        numeric(&out, "sortino"),
        0.5 * 365.0_f64.sqrt(),
        epsilon = 1e-9
    );
    assert_abs_diff_eq!(
        numeric(&out, "downside_risk_mar_zero"),
        0.05,
        epsilon = 1e-12
    );
    assert_eq!(numeric(&out, "return_sample_count"), 4.0);
    assert_eq!(numeric(&out, "profitable_period_ratio"), 0.75);
}

#[test]
fn metrics_v2_effective_rf_and_underwater_drawdown_have_explicit_bases() {
    let mut value = input();
    value.sources = vec![source(
        "only",
        &[100., 90., 99., 108.9, 119.79],
        86400,
        10000,
    )];
    let out = run(value.clone());
    let expected = (0.05 - (1.04_f64.powf(1.0 / 365.0) - 1.0)) / 0.1 * 365.0_f64.sqrt();
    assert_abs_diff_eq!(
        numeric(&out, "sharpe_effective_rf"),
        expected,
        epsilon = 1e-9
    );
    value.sources = vec![source("only", &[100., 90., 95., 100., 80.], 86400, 10000)];
    let out = run(value);
    assert_abs_diff_eq!(
        numeric(&out, "average_underwater_drawdown"),
        -7.0 / 60.0,
        epsilon = 1e-12
    );
    assert_abs_diff_eq!(
        numeric(&out, "average_episode_drawdown"),
        -0.15,
        epsilon = 1e-12
    );
}

#[test]
fn metrics_v2_counts_scheduled_and_active_events_not_transfer_rows() {
    let mut value = input();
    value.config.mode = AllocationMode::Periodic;
    value.config.rebalance_schedule = Some(RebalanceSchedule::EveryObservation);
    value.config.rebalance_fee_bps = 100;
    let out = run(value.clone());
    assert_eq!(out.transfers.len(), 2);
    assert_eq!(numeric(&out, "scheduled_rebalances"), 1.0);
    assert_eq!(numeric(&out, "rebalance_count"), 1.0);
    assert_abs_diff_eq!(numeric(&out, "total_turnover"), 0.2, epsilon = 1e-12);
    assert_abs_diff_eq!(numeric(&out, "avg_turnover"), 0.2, epsilon = 1e-12);
    let json = serde_json::to_value(&out).unwrap();
    assert_eq!(json["rows"][1]["rebalance_scheduled"], true);
    value.sources = vec![source("one", &[100., 100., 100.], 86400, 10000)];
    let out = run(value);
    assert_eq!(numeric(&out, "scheduled_rebalances"), 1.0);
    assert_eq!(numeric(&out, "rebalance_count"), 0.0);
    assert_eq!(numeric(&out, "avg_scheduled_turnover"), 0.0);
    assert_eq!(
        out.metrics["avg_turnover"].unavailable_reason.as_deref(),
        Some("no_active_rebalances")
    );
    assert_eq!(numeric(&out, "downside_risk_mar_zero"), 0.0);
    assert!(out.metrics["sortino_mar_zero"].value.is_none());
}

#[test]
fn metrics_v2_net_zero_still_has_gross_holdings_and_exposure() {
    let mut value = input();
    value.sources = vec![
        source("long", &[100., 100., 100.], 86400, 5000),
        source("short", &[100., 100., 100.], 86400, 5000),
    ];
    for (i, source) in value.sources.iter_mut().enumerate() {
        for observation in &mut source.observations {
            observation.long_exposure = Some(if i == 0 { 1.0 } else { 0.0 });
            observation.short_exposure = Some(if i == 0 { 0.0 } else { 1.0 });
            observation.cash_weight = Some(if i == 0 { 0.0 } else { 2.0 });
            observation.asset_weights = Some(BTreeMap::from([(
                "same".into(),
                if i == 0 { 1.0 } else { -1.0 },
            )]));
        }
    }
    let out = run(value);
    assert_eq!(numeric(&out, "avg_holdings"), 0.0);
    assert_eq!(numeric(&out, "time_weighted_gross_holdings"), 1.0);
    assert_eq!(numeric(&out, "time_weighted_gross_exposure"), 1.0);
    assert_eq!(numeric(&out, "time_weighted_net_exposure"), 0.0);
    assert_eq!(
        serde_json::to_value(&out).unwrap()["rows"][0]["asset_gross_weights"]["same"],
        1.0
    );
}

#[test]
fn metrics_v2_cash_counts_expectancy_and_missing_ledger_do_not_become_zero() {
    let mut value = input();
    value.config.mode = AllocationMode::Periodic;
    value.config.rebalance_schedule = Some(RebalanceSchedule::EveryObservation);
    value.sources = vec![
        with_cash(
            source("a", &[100., 200., 100., 100.], 3600, 5000),
            0,
            Some(7_200_000),
        ),
        with_cash(
            source("b", &[100., 100., 80., 80.], 3600, 5000),
            0,
            Some(7_200_000),
        ),
    ];
    let json = serde_json::to_value(run(value)).unwrap();
    assert_eq!(
        json["cash_attribution"]["winning_closed_count"]["value"],
        1.0
    );
    assert_eq!(
        json["cash_attribution"]["losing_closed_count"]["value"],
        1.0
    );
    assert_eq!(json["cash_attribution"]["flat_closed_count"]["value"], 0.0);
    assert_eq!(json["cash_attribution"]["average_net_pnl"]["value"], -1.25);
    let missing = serde_json::to_value(run(input())).unwrap();
    assert_eq!(
        missing["cash_attribution"]["winning_closed_count"]["unavailable_reason"],
        "source_valuation_pnl_ledger_missing"
    );
}

#[test]
fn metrics_v2_every_generated_metric_has_a_versioned_definition() {
    let json = serde_json::to_value(run(input())).unwrap();
    assert_eq!(json["metric_contract_version"], "composition_metrics.v2");
    let definitions = json["metric_definitions"].as_object().expect("definitions");
    let mut actual = std::collections::BTreeSet::new();
    for namespace in ["metrics", "cash_attribution", "trade_statistics"] {
        for (key, metric) in json[namespace].as_object().unwrap() {
            if metric.get("value").is_none() {
                continue;
            }
            let id = format!("{namespace}.{key}");
            actual.insert(id.clone());
            let definition = &definitions[&id];
            for required in [
                "formula_id",
                "unit",
                "basis",
                "definition",
                "cost_scope",
                "sample_basis",
            ] {
                assert!(
                    !definition[required].as_str().unwrap_or("").is_empty(),
                    "{id}: {required}"
                );
            }
            assert!(definition["sample_count"].is_u64(), "{id}");
        }
    }
    assert_eq!(actual, definitions.keys().cloned().collect());
}

#[test]
fn metrics_v2_unknown_generated_metric_fails_before_publication() {
    let mut out = run(input());
    out.metrics.insert(
        "undeclared_metric".into(),
        MetricValue::finite(1.0, "unused"),
    );
    let error = super::super::metrics_v2::definitions(
        &out.metrics,
        &out.cash_attribution,
        &out.trade_statistics,
        &out.rows,
        out.monthly_returns.len(),
        &out.trades,
        &out.attributed_trades,
    )
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("unregistered composition metric: metrics.undeclared_metric"));
}

#[test]
fn metrics_v2_source_order_and_nav_scale_do_not_change_portfolio_metrics() {
    let value = input();
    let original = run(value.clone());
    let mut changed = value;
    changed.sources.reverse();
    for source in &mut changed.sources {
        for observation in &mut source.observations {
            observation.nav *= 1000.0;
        }
    }
    let other = run(changed);
    for (key, metric) in &original.metrics {
        match (metric.value, other.metrics[key].value) {
            (Some(left), Some(right)) => assert_abs_diff_eq!(left, right, epsilon = 1e-9),
            (None, None) => assert_eq!(
                metric.unavailable_reason,
                other.metrics[key].unavailable_reason
            ),
            _ => panic!("availability changed: {key}"),
        }
    }
}
