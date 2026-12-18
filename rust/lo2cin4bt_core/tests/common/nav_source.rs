use lo2cin4bt_core::composition::{NavObservation, SamplingPeriod, SourceIdentity, StrategySource};

pub(super) fn source(id: &str, weight_bps: u32, times: &[i64], nav: &[f64]) -> StrategySource {
    assert_eq!(times.len(), nav.len());
    StrategySource {
        identity: SourceIdentity {
            run_id: format!("run_{id}"),
            candidate_id: format!("{id}:single_backtest:fixed"),
            result_hash: "a".repeat(64),
            parameter_hash: "b".repeat(64),
            data_version: "golden".into(),
        },
        weight_bps,
        period: SamplingPeriod::Fixed { seconds: 86_400 },
        valuation_currency: "USD".into(),
        cash_flow_adjusted: true,
        observations: times
            .iter()
            .zip(nav)
            .map(|(&time_ms, &nav)| NavObservation {
                time_ms,
                valid_until_ms: time_ms,
                nav,
                long_exposure: None,
                short_exposure: None,
                cash_weight: None,
                receivable_weight: None,
                position_value_weight: None,
                valuation_basis: Default::default(),
                asset_weights: None,
            })
            .collect(),
        closed_asset_trades: None,
        attribution: None,
    }
}
