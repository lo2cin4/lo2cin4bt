use std::collections::BTreeMap;

use approx::assert_abs_diff_eq;
use chrono::{TimeZone, Utc};

use super::*;
use crate::statistics::{average_ranks, correlation, rolling_correlation};

#[path = "tests_correlation.rs"]
mod composition_correlation_matrix;

#[test]
fn signed_receivable_is_separate_from_cash_and_must_reconcile() {
    let mut v = input();
    for source in &mut v.sources {
        for row in &mut source.observations {
            row.cash_weight = Some(0.35);
            row.receivable_weight = Some(0.05);
        }
    }
    let result = compose(v.clone(), &|| false, &|_, _, _| {}).unwrap();
    assert_abs_diff_eq!(result.rows[0].cash_weight.unwrap(), 0.35, epsilon = 1e-10);
    assert_abs_diff_eq!(result.rows[0].receivable_weight.unwrap(), 0.05, epsilon = 1e-10);
    v.sources[0].observations[0].receivable_weight = Some(0.04);
    assert!(compose(v, &|| false, &|_, _, _| {}).is_err());
}

#[test]
fn dividend_income_reconciles_without_becoming_trade_pnl() {
    let mut v = input();
    let mut s = with_cash(source("a", &[100., 102., 102.], 3600, 10000), 0, None);
    let ledger = s.attribution.as_mut().unwrap();
    ledger.flows[1].gross_pnl = 0.0;
    ledger.account_income.push(SourceAccountIncome {observation_index:1, dividend_income:2.0, idle_cash_interest:None,
        withholding_tax:None, tax_policy:"not_modeled".into()});
    v.sources = vec![s];
    v.config.mode = AllocationMode::InitialOnly;
    v.config.rebalance_schedule = None;
    let result = compose(v.clone(), &|| false, &|_, _, _| {}).unwrap();
    assert_abs_diff_eq!(result.cash_attribution.account_dividend_net_income_total.value.unwrap(), 2.0, epsilon=1e-10);
    assert_abs_diff_eq!(result.attributed_trades[0].net_pnl, 0.0, epsilon=1e-10);
    v.sources[0].attribution.as_mut().unwrap().account_income[0].withholding_tax = Some(0.0);
    assert!(compose(v, &|| false, &|_, _, _| {}).is_err());
}

fn with_cash(mut s: StrategySource, entry: i64, exit: Option<i64>) -> StrategySource {
    let flows = s
        .observations
        .iter()
        .enumerate()
        .map(|(i, o)| SourcePnl {
            observation_index: i,
            cycle_index: 0,
            gross_pnl: if i == 0 {
                0.0
            } else {
                o.nav - s.observations[i - 1].nav
            },
            trade_cost: 0.0,
            borrow_cost: 0.0,
            funding_pnl: 0.0,
            entry_notional: if i == 0 { 100.0 } else { 0.0 },
        })
        .collect();
    s.attribution = Some(SourceAttribution {
        starting_nav: s.observations[0].nav,
        flows,
        account_income: Vec::new(),
        cycles: vec![AttributionCycle {
            trade_id: "position_1".into(),
            asset: "ASSET".into(),
            side: "long".into(),
            entry_time_ms: entry,
            exit_time_ms: exit,
        }],
    });
    s
}

#[test]
fn cash_attribution_uses_actual_units_during_open_trade_not_final_weight() {
    let mut v = input();
    let hour = 3_600_000;
    v.sources = vec![
        with_cash(
            source("a", &[100., 200., 100., 100.], 3600, 5000),
            0,
            Some(2 * hour),
        ),
        with_cash(
            source("b", &[100., 100., 80., 80.], 3600, 5000),
            0,
            Some(2 * hour),
        ),
    ];
    v.config.mode = AllocationMode::Periodic;
    v.config.rebalance_schedule = Some(RebalanceSchedule::EveryObservation);
    let out = compose(v.clone(), &|| false, &|_, _, _| {}).unwrap();
    // t1: A=100 B=50 ->75/75. t2: A=37.5 B=60.
    assert_abs_diff_eq!(out.rows[2].equity, 97.5, epsilon = 1e-10);
    assert_abs_diff_eq!(out.attributed_trades[0].net_pnl, 12.5, epsilon = 1e-10);
    assert_abs_diff_eq!(out.attributed_trades[1].net_pnl, -15., epsilon = 1e-10);
    assert_abs_diff_eq!(
        out.trade_statistics
            .capital_weighted_profit_factor
            .value
            .unwrap(),
        5. / 6.,
        epsilon = 1e-10
    );
    assert_abs_diff_eq!(
        out.cash_attribution.win_rate.value.unwrap(),
        0.5,
        epsilon = 1e-10
    );
    v.config.mode = AllocationMode::InitialOnly;
    v.config.rebalance_schedule = None;
    let initial = compose(v, &|| false, &|_, _, _| {}).unwrap();
    assert_abs_diff_eq!(initial.attributed_trades[0].net_pnl, 0., epsilon = 1e-10);
    assert_abs_diff_eq!(initial.rows.last().unwrap().equity, 90., epsilon = 1e-10);
}

#[test]
fn cash_attribution_keeps_boundary_open_cycles_and_outer_fees_separate() {
    let mut v = input();
    v.sources = vec![
        with_cash(
            source("a", &[100., 200., 100., 100.], 3600, 5000),
            -1,
            Some(7_200_000),
        ),
        with_cash(source("b", &[100., 100., 80., 80.], 3600, 5000), 0, None),
    ];
    v.config.mode = AllocationMode::Periodic;
    v.config.rebalance_schedule = Some(RebalanceSchedule::EveryObservation);
    v.config.rebalance_fee_bps = 100;
    let out = compose(v, &|| false, &|_, _, _| {}).unwrap();
    assert_eq!(out.attributed_trades[0].scope, "boundary_closed");
    assert_eq!(out.attributed_trades[1].scope, "open_at_end");
    assert_eq!(out.cash_attribution.closed_count, 0);
    assert!(out.cash_attribution.profit_factor.value.is_none());
    assert!(out.total_rebalance_fees > 0.);
    assert_abs_diff_eq!(
        out.attributed_trades.iter().map(|t| t.net_pnl).sum::<f64>() - out.total_rebalance_fees,
        out.rows.last().unwrap().equity - 100.,
        epsilon = 1e-10
    );
}

#[test]
fn cash_attribution_keeps_fine_source_flows_and_does_not_double_charge_costs() {
    let mut v = input();
    let mut minute = with_cash(
        source("m", &[100., 101., 103., 100., 99.], 60, 5000),
        0,
        Some(240_000),
    );
    // The final -1 is a source fee, already included in NAV.
    let f = &mut minute.attribution.as_mut().unwrap().flows[4];
    f.gross_pnl = 0.;
    f.trade_cost = 0.7;
    f.borrow_cost = 0.3;
    minute.attribution.as_mut().unwrap().cycles[0].side = "short".into();
    v.sources = vec![
        minute,
        with_cash(source("h", &[100., 100., 100.], 120, 5000), 0, None),
    ];
    let out = compose(v, &|| false, &|_, _, _| {}).unwrap();
    assert_eq!(out.rows.len(), 3);
    assert_abs_diff_eq!(
        out.attributed_trades[0].source_trade_cost,
        0.35,
        epsilon = 1e-10
    );
    assert_abs_diff_eq!(
        out.attributed_trades[0].source_borrow_cost,
        0.15,
        epsilon = 1e-10
    );
    assert_abs_diff_eq!(out.attributed_trades[0].net_pnl, -0.5, epsilon = 1e-10);
    assert_abs_diff_eq!(out.rows[2].equity, 99.5, epsilon = 1e-10);
}

#[test]
fn incorrect_missing_or_nonfinite_cash_evidence_is_not_zero_or_fabricated() {
    let mut v = input();
    v.sources = vec![with_cash(
        source("a", &[100., 110., 100.], 3600, 10000),
        0,
        Some(7_200_000),
    )];
    for case in 0..5 {
        let mut broken = v.clone();
        let l = broken.sources[0].attribution.as_mut().unwrap();
        match case {
            0 => {
                l.flows.remove(1);
            }
            1 => l.flows[1].cycle_index = 99,
            2 => l.flows[1].gross_pnl = f64::NAN,
            3 => l.flows[1].trade_cost = -1.,
            _ => l.flows.swap(1, 2),
        };
        assert!(compose(broken, &|| false, &|_, _, _| {}).is_err());
    }
    v.sources[0].attribution = None;
    let out = compose(v, &|| false, &|_, _, _| {}).unwrap();
    assert_eq!(out.cash_attribution.missing_sources, vec![0]);
    assert!(out.cash_attribution.gross_profit.value.is_none());
}

#[test]
fn sparse_unchanged_open_cycle_remains_visible_without_leaking_future_exit() {
    let mut v = input();
    let mut s = with_cash(
        source("a", &[100., 100., 100.], 3600, 10000),
        -1,
        Some(99_000_000),
    );
    s.attribution.as_mut().unwrap().flows.truncate(1);
    v.sources = vec![s];
    let out = compose(v, &|| false, &|_, _, _| {}).unwrap();
    assert_eq!(out.attributed_trades.len(), 1);
    let trade = &out.attributed_trades[0];
    assert_eq!(trade.scope, "open_at_end");
    assert_eq!(trade.exit_time_ms, None);
    assert_eq!(trade.net_pnl, 0.);
    assert_eq!(out.cash_attribution.closed_count, 0);
}

fn source(id: &str, values: &[f64], seconds: u32, weight_bps: u32) -> StrategySource {
    StrategySource {
        identity: SourceIdentity {
            run_id: format!("run_{id}"),
            candidate_id: format!("{id}:single_backtest:fixed"),
            result_hash: "a".repeat(64),
            parameter_hash: "b".repeat(64),
            data_version: "sealed_test_data.v1".into(),
        },
        weight_bps,
        period: SamplingPeriod::Fixed { seconds },
        valuation_currency: "USD".into(),
        cash_flow_adjusted: true,
        observations: values
            .iter()
            .enumerate()
            .map(|(i, nav)| NavObservation {
                time_ms: i as i64 * i64::from(seconds) * 1000,
                valid_until_ms: i as i64 * i64::from(seconds) * 1000,
                nav: *nav,
                long_exposure: Some(0.6),
                short_exposure: Some(0.0),
                cash_weight: Some(0.4),
                receivable_weight: None,
                position_value_weight: None, valuation_basis: crate::composition::PositionValuationBasis::MarketValue,
                asset_weights: Some(BTreeMap::from([("ASSET".into(), 0.6)])),
            })
            .collect(),
        closed_asset_trades: Some(Vec::new()),
        attribution: None,
    }
}

fn input() -> CompositionInput {
    CompositionInput {
        config: CompositionConfig {
            schema_version: CONTRACT.into(),
            mode: AllocationMode::InitialOnly,
            rebalance_schedule: None,
            rebalance_fee_bps: 0,
            risk_free_rate_annual: 0.04,
            rolling_window: 3,
            rolling_pairs: vec![],
            valuation_mode: ValuationMode::UnconvertedReturnIndex,
        },
        sources: vec![
            source("a", &[100., 120., 120.], 86400, 5000),
            source("b", &[100., 80., 100.], 86400, 5000),
        ],
    }
}

fn run(value: CompositionInput) -> CompositionOutput {
    compose(value, &|| false, &|_, _, _| {}).unwrap()
}

#[test]
fn initial_allocation_uses_drifting_weights_not_constant_weighted_returns() {
    let result = run(input());
    assert_eq!(result.rows[0].equity, 100.0);
    assert_abs_diff_eq!(result.rows[1].equity, 100.0, epsilon = 1e-12);
    assert_abs_diff_eq!(result.rows[2].equity, 110.0, epsilon = 1e-12);
    assert_abs_diff_eq!(
        result.rows[1].weights_after_rebalance[0],
        0.6,
        epsilon = 1e-12
    );
    assert!(result.transfers.is_empty());
}

#[test]
fn periodic_allocation_is_self_financing_and_not_look_ahead() {
    let mut value = input();
    value.config.mode = AllocationMode::Periodic;
    value.config.rebalance_schedule = Some(RebalanceSchedule::EveryObservation);
    let result = run(value);
    assert_abs_diff_eq!(result.rows[2].equity, 112.5, epsilon = 1e-12);
    assert_eq!(result.transfers.len(), 2);
    assert_abs_diff_eq!(
        result
            .transfers
            .iter()
            .map(|r| r.cash_transfer)
            .sum::<f64>(),
        0.0,
        epsilon = 1e-12
    );
}

#[test]
fn fees_are_on_gross_transfers_and_target_net_capital() {
    let mut value = input();
    value.config.mode = AllocationMode::Periodic;
    value.config.rebalance_schedule = Some(RebalanceSchedule::EveryObservation);
    value.config.rebalance_fee_bps = 100;
    let result = run(value);
    // Before transfer [60,40], after [49.9,49.9]; purchases+sales=20, fee=.2.
    assert_abs_diff_eq!(result.rows[1].equity, 99.8, epsilon = 1e-10);
    assert_abs_diff_eq!(result.rows[1].rebalance_fee, 0.2, epsilon = 1e-10);
    assert_abs_diff_eq!(result.rows[2].equity, 112.275, epsilon = 1e-10);
    assert_abs_diff_eq!(result.total_rebalance_fees, 0.2, epsilon = 1e-10);
    assert_abs_diff_eq!(
        result.metrics["total_return"].value.unwrap(),
        0.12275,
        epsilon = 1e-12
    );
    assert_abs_diff_eq!(
        result.metrics["max_drawdown"].value.unwrap(),
        -0.002,
        epsilon = 1e-12
    );
    assert_abs_diff_eq!(
        100.0 + result.cumulative_sleeve_pnl.iter().sum::<f64>() - result.total_rebalance_fees,
        result.rows[2].equity,
        epsilon = 1e-10
    );
}

#[test]
fn one_source_100_percent_is_identity_and_does_not_pay_phantom_fees() {
    let mut value = input();
    value.sources = vec![source("only", &[400., 360., 440., 500.], 86400, 10000)];
    value.config.mode = AllocationMode::Periodic;
    value.config.rebalance_schedule = Some(RebalanceSchedule::EveryObservation);
    value.config.rebalance_fee_bps = 20;
    let result = run(value);
    for (row, expected) in result.rows.iter().zip([100., 90., 110., 125.]) {
        assert_abs_diff_eq!(row.equity, expected, epsilon = 1e-10);
    }
    assert_eq!(result.total_rebalance_fees, 0.0);
    assert_eq!(
        result.metrics["bah_total_return"]
            .unavailable_reason
            .as_deref(),
        Some("benchmark_not_selected")
    );
}

#[test]
fn minute_nav_is_aggregated_to_the_hour_without_averaging_returns() {
    let mut value = input();
    let minute: Vec<f64> = (0..=120)
        .map(|i| if i % 60 == 0 { 100.0 + i as f64 } else { 999.0 })
        .collect();
    value.sources = vec![
        source("minute", &minute, 60, 5000),
        source("hour", &[100., 100., 100.], 3600, 5000),
    ];
    let result = run(value);
    assert_eq!(
        result.aligned_period,
        SamplingPeriod::Fixed { seconds: 3600 }
    );
    assert_eq!(result.rows.len(), 3);
    assert_abs_diff_eq!(result.rows[1].equity, 130.0, epsilon = 1e-10);
    assert_abs_diff_eq!(result.rows[2].equity, 160.0, epsilon = 1e-10);
}

#[test]
fn common_dates_use_real_timestamps_and_rebase_at_intersection() {
    let mut value = input();
    value.sources[1].observations.remove(0);
    let result = run(value);
    assert_eq!(result.start_time_ms, 86_400_000);
    assert_eq!(result.rows[0].equity, 100.0);
    assert_abs_diff_eq!(result.rows[1].equity, 112.5, epsilon = 1e-10);
}

#[test]
fn unexpected_gap_is_not_silently_forward_filled() {
    let mut value = input();
    value.sources[0].observations.remove(1);
    assert!(compose(value, &|| false, &|_, _, _| {})
        .unwrap_err()
        .to_string()
        .contains("no valid as-of NAV"));
}

#[test]
fn explicit_calendar_closure_can_carry_previous_valuation() {
    let mut value = input();
    value.sources[0].observations.remove(1);
    value.sources[0].observations[0].valid_until_ms = 86_400_000;
    let result = run(value);
    assert_abs_diff_eq!(result.rows[1].equity, 90.0, epsilon = 1e-10);
}

#[test]
fn future_available_price_never_moves_back_into_previous_boundary() {
    let mut value = input();
    value.sources[0].observations[1].time_ms += 1;
    value.sources[0].observations[1].valid_until_ms += 1;
    assert!(compose(value, &|| false, &|_, _, _| {}).is_err());
}

#[test]
fn monthly_grid_uses_calendar_boundaries_including_leap_february() {
    let mut value = input();
    for source in &mut value.sources {
        source.period = SamplingPeriod::CalendarMonths { months: 1 };
        for (row, month) in source.observations.iter_mut().zip([1, 2, 3]) {
            row.time_ms = Utc
                .with_ymd_and_hms(2024, month, 1, 0, 0, 0)
                .unwrap()
                .timestamp_millis();
            row.valid_until_ms = row.time_ms;
        }
    }
    let result = run(value);
    assert_eq!(
        result.rows[2].time_ms - result.rows[1].time_ms,
        29 * 86_400_000
    );
    assert_eq!(
        result
            .monthly_returns
            .iter()
            .map(|r| r.period.as_str())
            .collect::<Vec<_>>(),
        vec!["2024-01", "2024-02"]
    );
}

#[test]
fn source_currency_is_preserved_and_mode_does_not_claim_fx_conversion() {
    let mut value = input();
    value.sources[1].valuation_currency = "USDT".into();
    let result = run(value);
    assert_eq!(result.source_currencies, vec!["USD", "USDT"]);
    assert!(serde_json::to_string(&result.config)
        .unwrap()
        .contains("unconverted_return_index"));
}

#[test]
fn valid_weights_do_not_imply_full_market_exposure() {
    let result = run(input());
    for row in result.rows {
        assert_abs_diff_eq!(row.long_exposure.unwrap(), 0.6, epsilon = 1e-12);
        assert_abs_diff_eq!(row.cash_weight.unwrap(), 0.4, epsilon = 1e-12);
        assert_abs_diff_eq!(row.asset_weights.unwrap()["ASSET"], 0.6, epsilon = 1e-12);
    }
}

#[test]
fn trade_win_rate_pools_counts_and_keeps_source_identity() {
    let mut value = input();
    value.sources[0].closed_asset_trades = Some(vec![ClosedAssetTrade {
        trade_id: "one".into(),
        asset: "A".into(),
        entry_time_ms: 0,
        exit_time_ms: 86400000,
        net_return: 0.1,
    }]);
    value.sources[1].closed_asset_trades = Some(
        (0..9)
            .map(|i| ClosedAssetTrade {
                trade_id: format!("b{i}"),
                asset: "B".into(),
                entry_time_ms: 0,
                exit_time_ms: 86400000,
                net_return: -0.1,
            })
            .collect(),
    );
    let result = run(value);
    assert_eq!(result.trade_statistics.included_count, 10);
    assert_abs_diff_eq!(
        result.trade_statistics.win_rate.value.unwrap(),
        0.1,
        epsilon = 1e-12
    );
    assert_eq!(result.trades[0].source_index, 0);
    assert_eq!(result.trades[9].source_index, 1);
}

#[test]
fn missing_ledger_does_not_pretend_to_be_zero_trades_or_complete_win_rate() {
    let mut value = input();
    value.sources[0].closed_asset_trades = None;
    let result = run(value);
    assert!(result.trade_statistics.win_rate.value.is_none());
    assert_eq!(result.trade_statistics.missing_ledger_sources, vec![0]);
}

#[test]
fn boundary_crossing_trades_are_explicitly_excluded_not_repriced() {
    let mut value = input();
    value.sources[0].closed_asset_trades = Some(vec![ClosedAssetTrade {
        trade_id: "crosses".into(),
        asset: "A".into(),
        entry_time_ms: -1000,
        exit_time_ms: 1000,
        net_return: 0.4,
    }]);
    let result = run(value);
    assert_eq!(result.trade_statistics.excluded_boundary_count, 1);
    assert_eq!(result.trade_statistics.included_count, 0);
}

#[test]
fn fail_closed_on_weight_identity_schema_nav_and_cashflow_errors() {
    for case in 0..8 {
        let mut value = input();
        match case {
            0 => value.sources[0].weight_bps = 4999,
            1 => value.sources[1].identity = value.sources[0].identity.clone(),
            2 => value.config.schema_version = "unknown".into(),
            3 => value.sources[0].observations[1].nav = f64::NAN,
            4 => value.sources[0].observations[1].nav = 0.0,
            5 => value.sources[0].cash_flow_adjusted = false,
            6 => value.sources[0].observations[1].cash_weight = Some(1.0),
            _ => value.sources[0].identity.result_hash = "not a hash".into(),
        }
        assert!(
            compose(value, &|| false, &|_, _, _| {}).is_err(),
            "case {case}"
        );
    }
}

#[test]
fn constant_returns_are_undefined_not_zero_correlation() {
    let mut value = input();
    value.sources[1] = source("flat", &[100., 100., 100.], 86400, 5000);
    let result = run(value);
    assert!(result
        .correlations
        .iter()
        .filter(|r| r.right == 1)
        .all(|r| r.pearson.value.is_none()));
}

#[test]
fn spearman_uses_average_tied_ranks() {
    assert_eq!(average_ranks(&[1., 2., 2., 4.]), vec![1., 2.5, 2.5, 4.]);
}

#[test]
fn sliding_correlation_matches_independent_batch_windows() {
    let x: Vec<f64> = (0..1000).map(|i| (i as f64 * 0.123).sin() * 0.04).collect();
    let y: Vec<f64> = (0..1000).map(|i| (i as f64 * 0.411).cos() * 0.01).collect();
    for window in [3, 7, 60, 127] {
        for (i, value) in rolling_correlation(&x, &y, window).iter().enumerate() {
            assert_abs_diff_eq!(
                value.unwrap(),
                correlation(&x[i..i + window], &y[i..i + window]).unwrap(),
                epsilon = 1e-9
            );
        }
    }
}

#[test]
fn rolling_constant_window_after_variable_returns_stays_undefined() {
    let x = vec![0.2, 0.3, 0.001, 0.001, 0.001, 0.001, 0.001, 0.001];
    let y = vec![0.2, 0.3, 0.001, -0.003, 0.2, 0.02, 0.01, 0.04];
    let result = rolling_correlation(&x, &y, 3);
    assert!(result[2..].iter().all(Option::is_none));
}

#[test]
fn quarterly_return_is_not_mislabeled_as_a_single_month_return() {
    let mut value = input();
    for source in &mut value.sources {
        source.period = SamplingPeriod::CalendarMonths { months: 3 };
        for (row, month) in source.observations.iter_mut().zip([1, 4, 7]) {
            row.time_ms = Utc
                .with_ymd_and_hms(2024, month, 1, 0, 0, 0)
                .unwrap()
                .timestamp_millis();
            row.valid_until_ms = row.time_ms;
        }
    }
    let result = run(value);
    assert!(result.monthly_returns.is_empty());
    assert_eq!(result.yearly_returns.len(), 1);
    assert_eq!(
        result.metrics["best_month"].unavailable_reason.as_deref(),
        Some("valuation_grid_cannot_resolve_calendar_months")
    );
}

#[test]
fn period_cash_attribution_matches_attributed_trades_scope_classification() {
    let day = 86_400_000_i64;
    let mut value = input();
    value.config.rebalance_fee_bps = 0;
    value.sources[0] = source("a", &[100.0, 110.0, 120.0], 86_400, 10_000);
    value.sources.truncate(1);
    // Trade 1: entered before start (day 0) and STILL OPEN at end (day 2) -> "open_at_end"
    // Trade 2: entered at start (day 0) and closed before end (day 1) -> "closed" in compose,
    //          "boundary_closed" in analysis/reconfigure.
    value.sources[0].attribution = Some(SourceAttribution {
        starting_nav: 100.0,
        cycles: vec![
            AttributionCycle {
                trade_id: "pre_start_still_open".into(),
                asset: "A".into(),
                side: "long".into(),
                entry_time_ms: -day,
                exit_time_ms: None,
            },
            AttributionCycle {
                trade_id: "at_start_closed_before_end".into(),
                asset: "B".into(),
                side: "long".into(),
                entry_time_ms: 0,
                exit_time_ms: Some(day),
            },
        ],
        flows: vec![
            SourcePnl {
                observation_index: 1,
                cycle_index: 0,
                gross_pnl: 4.0,
                trade_cost: 0.0,
                borrow_cost: 0.0,
                entry_notional: 0.0,
                funding_pnl: 0.0,
            },
            SourcePnl {
                observation_index: 1,
                cycle_index: 1,
                gross_pnl: 6.0,
                trade_cost: 0.0,
                borrow_cost: 0.0,
                entry_notional: 50.0,
                funding_pnl: 0.0,
            },
            SourcePnl {
                observation_index: 2,
                cycle_index: 0,
                gross_pnl: 10.0,
                trade_cost: 0.0,
                borrow_cost: 0.0,
                entry_notional: 0.0,
                funding_pnl: 0.0,
            },
        ],
        account_income: vec![],
    });

    // 1. Compose + period_cash_attribution parity (exclude_entry_at_start = false)
    let composed = run(value.clone());
    let period = super::period_cash_attribution(&value, &composed.rows, &|| false).unwrap();
    let trade_scope_by_id: BTreeMap<_, _> = composed
        .attributed_trades
        .iter()
        .map(|t| (t.trade_id.as_str(), t.scope))
        .collect();
    assert_eq!(trade_scope_by_id["pre_start_still_open"], "open_at_end");
    assert_eq!(trade_scope_by_id["at_start_closed_before_end"], "closed");
    for row in &period {
        let tid = row.trade_id.as_deref().unwrap();
        assert_eq!(
            row.scope, trade_scope_by_id[tid],
            "period row scope must match attributed_trades scope for {tid}"
        );
    }

    // 2. Reconfigure / analysis parity (exclude_entry_at_start = true)
    let risk_free_rate_annual = value.config.risk_free_rate_annual;
    let reconfigured = super::reconfigure(
        value,
        AnalysisWindow {
            start_time_ms: 0,
            end_time_ms: 2 * day,
        },
        AnalysisCalculation {
            schema_version: ANALYSIS_CONTRACT.into(),
            risk_free_rate_annual,
            minimum_acceptable_return_annual: 0.0,
            interval_boundary: "left_open_right_closed".into(),
            initial_allocation_fee_policy: "no_initial_allocation_fee".into(),
        },
        &|| false,
        &|_, _, _| {},
    )
    .unwrap();
    let analysis_scope_by_id: BTreeMap<_, _> = reconfigured
        .composition
        .attributed_trades
        .iter()
        .map(|t| (t.trade_id.as_str(), t.scope))
        .collect();
    assert_eq!(analysis_scope_by_id["pre_start_still_open"], "open_at_end");
    assert_eq!(
        analysis_scope_by_id["at_start_closed_before_end"],
        "boundary_closed"
    );
    for row in &reconfigured.period_cash_attribution {
        let tid = row.trade_id.as_deref().unwrap();
        assert_eq!(
            row.scope, analysis_scope_by_id[tid],
            "reconfigured period row scope must match analysis attributed_trades scope for {tid}"
        );
    }
}

#[test]
fn covariance_contributions_reconcile_with_cost_as_separate_component() {
    let mut value = input();
    value.sources[0] = source("a", &[100., 120., 115., 130., 125.], 86400, 5000);
    value.sources[1] = source("b", &[100., 80., 100., 90., 98.], 86400, 5000);
    value.config.mode = AllocationMode::Periodic;
    value.config.rebalance_schedule = Some(RebalanceSchedule::EveryObservation);
    value.config.rebalance_fee_bps = 100;
    let result = run(value);
    assert_eq!(result.variance_contributions.len(), 3);
    assert_abs_diff_eq!(
        result
            .variance_contributions
            .iter()
            .map(|v| v.value.unwrap())
            .sum::<f64>(),
        1.0,
        epsilon = 1e-9
    );
}

#[test]
fn cancellation_prevents_partial_success() {
    assert!(matches!(
        compose(input(), &|| true, &|_, _, _| {}),
        Err(CompositionError::Cancelled)
    ));
}

#[test]
fn shared_metrics_refactor_preserves_existing_batch_calculation() {
    let equity = vec![100., 102., 97., 105.];
    let nav = crate::metrics::nav_performance(&equity, 3.0 / 365.0, 365.0, 0.04).unwrap();
    let batch = crate::metrics::run_metrics_batch(crate::metrics::MetricsBatchInput {
        time_unit: 365,
        risk_free_rate: 0.04,
        backtest_ids: vec!["oracle:single_backtest:fixed".into()],
        equity: equity.clone(),
        bah_equity: equity,
        session_labels: vec![
            "2024-01-01".into(),
            "2024-01-02".into(),
            "2024-01-03".into(),
            "2024-01-04".into(),
        ],
        close: vec![],
        trade_actions: vec![],
        trade_returns: vec![],
        position_size: vec![],
        group_start: vec![0],
        group_end: vec![4],
    })
    .unwrap();
    assert_eq!(nav.total_return, batch.metrics[0].total_return);
    assert_eq!(nav.sharpe, batch.metrics[0].sharpe);
    assert_eq!(nav.annualized_return, batch.metrics[0].annualized_return);
    assert_eq!(nav.max_drawdown, batch.metrics[0].max_drawdown);
}

#[path = "tests_metrics_v2.rs"]
mod metrics_v2;

#[test]
fn derivative_position_value_is_not_notional_and_funding_stays_separate() {
    let mut v=input();let mut source=with_cash(source("a",&[100.,102.,102.],3600,10000),0,None);
    for row in &mut source.observations {
        row.long_exposure=Some(1.2);row.short_exposure=Some(0.0);row.cash_weight=Some(0.99);
        row.position_value_weight=Some(0.01);row.valuation_basis=PositionValuationBasis::SeparatePositionValue;
        row.asset_weights=Some(BTreeMap::from([("ASSET".into(),1.2)]));
    }
    source.attribution.as_mut().unwrap().flows[1].gross_pnl=0.0;
    source.attribution.as_mut().unwrap().flows[1].funding_pnl=2.0;
    v.sources=vec![source];v.config.mode=AllocationMode::InitialOnly;v.config.rebalance_schedule=None;
    let result=compose(v.clone(),&||false,&|_,_,_|{}).unwrap();
    assert_abs_diff_eq!(result.rows[0].long_exposure.unwrap(),1.2,epsilon=1e-10);
    assert_abs_diff_eq!(result.rows[0].position_value_weight.unwrap(),0.01,epsilon=1e-10);
    assert_abs_diff_eq!(result.cash_attribution.source_funding_pnl_total.value.unwrap(),2.0,epsilon=1e-10);
    v.sources[0].observations[0].position_value_weight=Some(0.02);
    assert!(compose(v,&||false,&|_,_,_|{}).is_err());
}
