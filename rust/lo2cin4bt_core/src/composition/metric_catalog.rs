//! Reviewed, explicit metric definitions. Unknown generated metrics fail publication.
pub(super) const JSON: &str = r#"{
  "metrics.total_return": {
    "formula_id": "metrics.total_return.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "E_last/E_first - 1; after all source and outer costs.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.cagr": {
    "formula_id": "metrics.cagr.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "(E_last/E_first)^(1/actual_years)-1; year=365 days.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.annualized_std": {
    "formula_id": "metrics.annualized_std.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Sample standard deviation of simple interval returns (ddof=1) times sqrt(A).",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.annualized_downside_risk": {
    "formula_id": "metrics.annualized_downside_risk.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Legacy: sqrt(sum(min(r,0)^2)/count(r<0)) times sqrt(A).",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.max_drawdown": {
    "formula_id": "metrics.max_drawdown.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Minimum E_t/running_max(E)-1, including the starting valuation.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.average_drawdown": {
    "formula_id": "metrics.average_drawdown.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Legacy mean of each drawdown episode minimum, including an unresolved episode; not mean underwater valuation.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "drawdown_episodes",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.recovery_factor": {
    "formula_id": "metrics.recovery_factor.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Total return / abs(maximum drawdown).",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.sharpe": {
    "formula_id": "metrics.sharpe.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Legacy: (mean(r)-annual_rf/A)/sample_std(r) times sqrt(A); nominal linear rf.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.sortino": {
    "formula_id": "metrics.sortino.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Legacy: (mean(r)-annual_rf/A)/sqrt(sum(min(r,0)^2)/count(r<0)) times sqrt(A).",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.calmar": {
    "formula_id": "metrics.calmar.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "CAGR / abs(maximum drawdown) on the aligned valuation grid.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.periods_per_year": {
    "formula_id": "metrics.periods_per_year.v1",
    "unit": "count_per_year",
    "basis": "net_nav",
    "definition": "Fixed UTC grid: 365*86400/seconds; calendar months:12/months.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.elapsed_years": {
    "formula_id": "metrics.elapsed_years.v1",
    "unit": "years",
    "basis": "net_nav",
    "definition": "Actual last-minus-first availability time / (365 days).",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.var_95": {
    "formula_id": "metrics.var_95.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Signed 5% return quantile; linear interpolation at (n-1)*0.05.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.var_99": {
    "formula_id": "metrics.var_99.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Signed 1% return quantile; linear interpolation at (n-1)*0.01.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.cvar_95": {
    "formula_id": "metrics.cvar_95.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Signed mean of the worst ceil(n*0.05) returns; minimum one tail observation.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.cvar_99": {
    "formula_id": "metrics.cvar_99.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Signed mean of the worst ceil(n*0.01) returns; minimum one tail observation.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.skewness": {
    "formula_id": "metrics.skewness.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Population centered moment m3/m2^(3/2), without bias correction; zero variance unavailable.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.kurtosis": {
    "formula_id": "metrics.kurtosis.v1",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Population excess kurtosis m4/m2^2 - 3, without bias correction.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.max_drawdown_duration_days": {
    "formula_id": "metrics.max_drawdown_duration_days.v1",
    "unit": "days",
    "basis": "net_nav",
    "definition": "Longest peak-to-recovery/end elapsed time, including unfinished episodes; not necessarily the deepest episode.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.max_drawdown_duration_periods": {
    "formula_id": "metrics.max_drawdown_duration_periods.v1",
    "unit": "count",
    "basis": "net_nav",
    "definition": "Longest consecutive sequence of underwater valuation observations.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.best_month": {
    "formula_id": "metrics.best_month.v1",
    "unit": "ratio",
    "basis": "calendar_buckets",
    "definition": "Maximum existing calendar-month bucket return; legacy buckets may include partial boundary months.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "calendar_month_buckets",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_calendar"
    ]
  },
  "metrics.worst_month": {
    "formula_id": "metrics.worst_month.v1",
    "unit": "ratio",
    "basis": "calendar_buckets",
    "definition": "Minimum existing calendar-month bucket return; legacy buckets may include partial boundary months.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "calendar_month_buckets",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_calendar"
    ]
  },
  "metrics.positive_month_ratio": {
    "formula_id": "metrics.positive_month_ratio.v1",
    "unit": "ratio",
    "basis": "calendar_buckets",
    "definition": "Positive calendar-month bucket count / all existing month buckets; includes partial boundary months.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "calendar_month_buckets",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_calendar"
    ]
  },
  "metrics.bah_total_return": {
    "formula_id": "metrics.bah_total_return.v1",
    "unit": "ratio",
    "basis": "benchmark_unavailable",
    "definition": "Unavailable: this input contract does not select a benchmark; no source is silently substituted.",
    "cost_scope": "not_applicable",
    "sample_basis": "unavailable_benchmark",
    "producer": "composition/diagnostics.rs",
    "source_roles": []
  },
  "metrics.bah_cagr": {
    "formula_id": "metrics.bah_cagr.v1",
    "unit": "ratio",
    "basis": "benchmark_unavailable",
    "definition": "Unavailable: this input contract does not select a benchmark; no source is silently substituted.",
    "cost_scope": "not_applicable",
    "sample_basis": "unavailable_benchmark",
    "producer": "composition/diagnostics.rs",
    "source_roles": []
  },
  "metrics.bah_sharpe": {
    "formula_id": "metrics.bah_sharpe.v1",
    "unit": "ratio",
    "basis": "benchmark_unavailable",
    "definition": "Unavailable: this input contract does not select a benchmark; no source is silently substituted.",
    "cost_scope": "not_applicable",
    "sample_basis": "unavailable_benchmark",
    "producer": "composition/diagnostics.rs",
    "source_roles": []
  },
  "metrics.benchmark_correlation": {
    "formula_id": "metrics.benchmark_correlation.v1",
    "unit": "ratio",
    "basis": "benchmark_unavailable",
    "definition": "Unavailable: this input contract does not select a benchmark; no source is silently substituted.",
    "cost_scope": "not_applicable",
    "sample_basis": "unavailable_benchmark",
    "producer": "composition/diagnostics.rs",
    "source_roles": []
  },
  "metrics.excess_return": {
    "formula_id": "metrics.excess_return.v1",
    "unit": "ratio",
    "basis": "benchmark_unavailable",
    "definition": "Unavailable: this input contract does not select a benchmark; no source is silently substituted.",
    "cost_scope": "not_applicable",
    "sample_basis": "unavailable_benchmark",
    "producer": "composition/diagnostics.rs",
    "source_roles": []
  },
  "metrics.alpha": {
    "formula_id": "metrics.alpha.v1",
    "unit": "ratio",
    "basis": "benchmark_unavailable",
    "definition": "Unavailable: this input contract does not select a benchmark; no source is silently substituted.",
    "cost_scope": "not_applicable",
    "sample_basis": "unavailable_benchmark",
    "producer": "composition/diagnostics.rs",
    "source_roles": []
  },
  "metrics.beta": {
    "formula_id": "metrics.beta.v1",
    "unit": "ratio",
    "basis": "benchmark_unavailable",
    "definition": "Unavailable: this input contract does not select a benchmark; no source is silently substituted.",
    "cost_scope": "not_applicable",
    "sample_basis": "unavailable_benchmark",
    "producer": "composition/diagnostics.rs",
    "source_roles": []
  },
  "metrics.average_long_exposure": {
    "formula_id": "metrics.average_long_exposure.v1",
    "unit": "ratio",
    "basis": "look_through",
    "definition": "Arithmetic mean of net-NAV-weighted source long exposures over all valuations, including seed and terminal.",
    "cost_scope": "not_applicable",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "metrics.average_short_exposure": {
    "formula_id": "metrics.average_short_exposure.v1",
    "unit": "ratio",
    "basis": "look_through",
    "definition": "Arithmetic mean of net-NAV-weighted source short exposures over all valuations, including seed and terminal.",
    "cost_scope": "not_applicable",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "metrics.average_cash_weight": {
    "formula_id": "metrics.average_cash_weight.v1",
    "unit": "ratio",
    "basis": "look_through",
    "definition": "Arithmetic mean of net-NAV-weighted source cash weights over all valuations, including seed and terminal.",
    "cost_scope": "not_applicable",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "metrics.avg_holdings": {
    "formula_id": "metrics.avg_holdings.v1",
    "unit": "count",
    "basis": "look_through",
    "definition": "Arithmetic mean count of nonzero NET asset weights (abs > 1e-12); offsetting long/short positions can count as zero.",
    "cost_scope": "not_applicable",
    "sample_basis": "valuations",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "metrics.return_sample_count": {
    "formula_id": "metrics.return_sample_count.v2",
    "unit": "count",
    "basis": "net_nav",
    "definition": "Number of true interval returns = valuation count minus one; no seed zero.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.profitable_period_ratio": {
    "formula_id": "metrics.profitable_period_ratio.v2",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Count(r>0)/n over true interval returns; flat intervals stay in denominator.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.downside_risk_mar_zero": {
    "formula_id": "metrics.downside_risk_mar_zero.v2",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "sqrt(sum(min(r,0)^2)/n); MAR is explicitly fixed at zero; denominator includes all returns.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.annualized_downside_risk_mar_zero": {
    "formula_id": "metrics.annualized_downside_risk_mar_zero.v2",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Full-sample MAR=0 downside deviation times sqrt(A), a historical scaling convention.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.sortino_mar_zero": {
    "formula_id": "metrics.sortino_mar_zero.v2",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "mean(r)/sqrt(sum(min(r,0)^2)/n) times sqrt(A); numerator and denominator both use MAR=0.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.sharpe_effective_rf": {
    "formula_id": "metrics.sharpe_effective_rf.v2",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "mean(r-f_t)/sample_std(r-f_t) times sqrt(A), f_t=expm1(log1p(annual_rf)*actual_interval_years).",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.average_underwater_drawdown": {
    "formula_id": "metrics.average_underwater_drawdown.v2",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Mean of all strictly negative underwater valuation drawdowns; no underwater observations is unavailable.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "underwater_valuations",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.average_episode_drawdown": {
    "formula_id": "metrics.average_episode_drawdown.v2",
    "unit": "ratio",
    "basis": "net_nav",
    "definition": "Explicit alias of the legacy mean of drawdown episode minima, including an unresolved episode.",
    "cost_scope": "source_costs_in_nav_plus_outer_fees",
    "sample_basis": "drawdown_episodes",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity"
    ]
  },
  "metrics.scheduled_rebalances": {
    "formula_id": "metrics.scheduled_rebalances.v2",
    "unit": "count",
    "basis": "outer_transfers",
    "definition": "Eligible scheduled checkpoints, including zero-turnover checks; seed and terminal excluded.",
    "cost_scope": "not_applicable",
    "sample_basis": "scheduled_rebalances",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_transfers"
    ]
  },
  "metrics.rebalance_count": {
    "formula_id": "metrics.rebalance_count.v2",
    "unit": "count",
    "basis": "outer_transfers",
    "definition": "Count of events with positive gross transfer notional; not transfer-table row count.",
    "cost_scope": "not_applicable",
    "sample_basis": "active_rebalances",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_transfers"
    ]
  },
  "metrics.total_turnover": {
    "formula_id": "metrics.total_turnover.v2",
    "unit": "ratio",
    "basis": "outer_transfers",
    "definition": "Sum over events: purchases plus redemptions / equity before outer transfer fees.",
    "cost_scope": "not_applicable",
    "sample_basis": "scheduled_rebalances",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_transfers"
    ]
  },
  "metrics.avg_turnover": {
    "formula_id": "metrics.avg_turnover.v2",
    "unit": "ratio",
    "basis": "outer_transfers",
    "definition": "Total two-sided turnover / active event count; no active events is unavailable.",
    "cost_scope": "not_applicable",
    "sample_basis": "active_rebalances",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_transfers"
    ]
  },
  "metrics.avg_scheduled_turnover": {
    "formula_id": "metrics.avg_scheduled_turnover.v2",
    "unit": "ratio",
    "basis": "outer_transfers",
    "definition": "Total two-sided turnover / scheduled event count, including zero-turnover checkpoints.",
    "cost_scope": "not_applicable",
    "sample_basis": "scheduled_rebalances",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_transfers"
    ]
  },
  "metrics.time_weighted_long_exposure": {
    "formula_id": "metrics.time_weighted_long_exposure.v2",
    "unit": "ratio",
    "basis": "look_through",
    "definition": "Left-endpoint time average of source long exposures weighted by actual sleeve NAV; valuation-grid estimate; terminal snapshot has zero duration.",
    "cost_scope": "not_applicable",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "metrics.time_weighted_short_exposure": {
    "formula_id": "metrics.time_weighted_short_exposure.v2",
    "unit": "ratio",
    "basis": "look_through",
    "definition": "Left-endpoint time average of source short exposures weighted by actual sleeve NAV; valuation-grid estimate; terminal snapshot has zero duration.",
    "cost_scope": "not_applicable",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "metrics.time_weighted_cash_weight": {
    "formula_id": "metrics.time_weighted_cash_weight.v2",
    "unit": "ratio",
    "basis": "look_through",
    "definition": "Left-endpoint time average of source cash weights weighted by actual sleeve NAV; valuation-grid estimate; terminal snapshot has zero duration.",
    "cost_scope": "not_applicable",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "metrics.time_weighted_gross_exposure": {
    "formula_id": "metrics.time_weighted_gross_exposure.v2",
    "unit": "ratio",
    "basis": "look_through",
    "definition": "Left-endpoint time average of long plus short exposure; valuation-grid estimate; terminal snapshot has zero duration.",
    "cost_scope": "not_applicable",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "metrics.time_weighted_net_exposure": {
    "formula_id": "metrics.time_weighted_net_exposure.v2",
    "unit": "ratio",
    "basis": "look_through",
    "definition": "Left-endpoint time average of long minus short exposure; valuation-grid estimate; terminal snapshot has zero duration.",
    "cost_scope": "not_applicable",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "metrics.time_weighted_gross_holdings": {
    "formula_id": "metrics.time_weighted_gross_holdings.v2",
    "unit": "count",
    "basis": "look_through",
    "definition": "Left-endpoint time average of count of assets with sum(source absolute weights * actual sleeve weight) > 1e-12; valuation-grid estimate; terminal snapshot has zero duration.",
    "cost_scope": "not_applicable",
    "sample_basis": "return_intervals",
    "producer": "composition/metrics_v2.rs",
    "source_roles": [
      "composition_equity",
      "composition_assets"
    ]
  },
  "cash_attribution.closed_net_pnl": {
    "formula_id": "cash_attribution.closed_net_pnl.v1",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Sum attributed net P&L of cycles opened and closed within the common window.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_closed_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.boundary_closed_net_pnl": {
    "formula_id": "cash_attribution.boundary_closed_net_pnl.v1",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Within-window incremental P&L of cycles opened before the window and closed within it.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_boundary_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.open_cycle_net_pnl": {
    "formula_id": "cash_attribution.open_cycle_net_pnl.v1",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Within-window P&L of cycles open at end; may include realized partial exits.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_open_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.gross_profit": {
    "formula_id": "cash_attribution.gross_profit.v1",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Sum positive attributed net P&L of complete closed cycles; includes source costs.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_winning_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.gross_loss": {
    "formula_id": "cash_attribution.gross_loss.v1",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Absolute sum negative attributed net P&L of complete closed cycles.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_losing_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.win_rate": {
    "formula_id": "cash_attribution.win_rate.v1",
    "unit": "ratio",
    "basis": "attributed_pnl",
    "definition": "Count of positive attributed complete-cycle net P&L / complete closed count; flat cycles included.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_closed_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.average_profit": {
    "formula_id": "cash_attribution.average_profit.v1",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Mean positive attributed net P&L across winning complete closed cycles.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_winning_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.average_loss": {
    "formula_id": "cash_attribution.average_loss.v1",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Mean negative attributed net P&L across losing complete closed cycles; negative sign retained.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_losing_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.profit_factor": {
    "formula_id": "cash_attribution.profit_factor.v1",
    "unit": "ratio",
    "basis": "attributed_pnl",
    "definition": "Sum positive attributed closed net P&L / absolute sum negative; no losses is unavailable.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_closed_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.reconciled_net_pnl": {
    "formula_id": "cash_attribution.reconciled_net_pnl.v1",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Closed + boundary + open-cycle net P&L (including source funding and cash-in-lieu where present) + net account dividend income - outer fees = E_last-E_first.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_all_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.winning_closed_count": {
    "formula_id": "cash_attribution.winning_closed_count.v2",
    "unit": "count",
    "basis": "attributed_pnl",
    "definition": "Number of complete attributed closed cycles with net P&L > 0; missing ledger is unavailable.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_closed_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.losing_closed_count": {
    "formula_id": "cash_attribution.losing_closed_count.v2",
    "unit": "count",
    "basis": "attributed_pnl",
    "definition": "Number of complete attributed closed cycles with net P&L < 0; missing ledger is unavailable.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_closed_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.flat_closed_count": {
    "formula_id": "cash_attribution.flat_closed_count.v2",
    "unit": "count",
    "basis": "attributed_pnl",
    "definition": "Number of complete attributed closed cycles with net P&L exactly zero before display rounding.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_closed_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.average_net_pnl": {
    "formula_id": "cash_attribution.average_net_pnl.v2",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Sum attributed complete closed net P&L / complete closed count, including flat cycles.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_closed_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.payoff_ratio": {
    "formula_id": "cash_attribution.payoff_ratio.v2",
    "unit": "ratio",
    "basis": "attributed_pnl",
    "definition": "Mean winning attributed closed P&L / abs(mean losing attributed closed P&L); both groups required.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_closed_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.source_trade_cost_total": {
    "formula_id": "cash_attribution.source_trade_cost_total.v2",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Sum attributed source trade costs across closed, boundary and open cycles; already deducted in NAV.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_all_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.source_borrow_cost_total": {
    "formula_id": "cash_attribution.source_borrow_cost_total.v2",
    "unit": "index_units",
    "basis": "attributed_pnl",
    "definition": "Sum attributed source borrow costs across all cycle scopes; already deducted in NAV.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_all_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  },
  "cash_attribution.source_funding_pnl_total": {
    "formula_id": "cash_attribution.source_funding_pnl_total.v1",
    "unit": "index_units",
    "basis": "source_funding",
    "definition": "Signed native funding credited or charged to source cycles, scaled by held sleeve units.",
    "cost_scope": "source_native_funding",
    "sample_basis": "attributed_all_cycles",
    "producer": "composition/cash_attribution.rs",
    "source_roles": ["composition_trade_attribution"]
  },
  "cash_attribution.account_dividend_net_income_total": {
    "formula_id": "cash_attribution.account_dividend_net_income_total.v1",
    "unit": "index_units",
    "basis": "account_income",
    "definition": "Signed attributed dividend entitlements less withholding only when modeled, separate from closed-trade P&L; settlement transfers are not income.",
    "cost_scope": "source_modeled_tax_only_outer_fees_separate",
    "sample_basis": "return_intervals",
    "producer": "composition/cash_attribution.rs",
    "source_roles": ["composition_equity"]
  },
  "trade_statistics.win_rate": {
    "formula_id": "trade_statistics.win_rate.v1",
    "unit": "ratio",
    "basis": "source_trades",
    "definition": "Positive source-return closed cycles / all fully-in-window source closed cycles; pooled counts, not capital-weighted percentages.",
    "cost_scope": "source_ledger_costs",
    "sample_basis": "source_closed_cycles",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_trades"
    ]
  },
  "trade_statistics.average_trade_return": {
    "formula_id": "trade_statistics.average_trade_return.v1",
    "unit": "ratio",
    "basis": "source_trades",
    "definition": "Unweighted arithmetic mean of complete source-cycle net returns; not a funded trade return.",
    "cost_scope": "source_ledger_costs",
    "sample_basis": "source_closed_cycles",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_trades"
    ]
  },
  "trade_statistics.average_winning_trade_return": {
    "formula_id": "trade_statistics.average_winning_trade_return.v1",
    "unit": "ratio",
    "basis": "source_trades",
    "definition": "Unweighted mean positive source-cycle net return.",
    "cost_scope": "source_ledger_costs",
    "sample_basis": "source_winning_cycles",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_trades"
    ]
  },
  "trade_statistics.average_losing_trade_return": {
    "formula_id": "trade_statistics.average_losing_trade_return.v1",
    "unit": "ratio",
    "basis": "source_trades",
    "definition": "Unweighted mean negative source-cycle net return.",
    "cost_scope": "source_ledger_costs",
    "sample_basis": "source_losing_cycles",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_trades"
    ]
  },
  "trade_statistics.capital_weighted_profit_factor": {
    "formula_id": "trade_statistics.capital_weighted_profit_factor.v1",
    "unit": "ratio",
    "basis": "attributed_pnl",
    "definition": "Alias of attributed complete closed-cycle profit factor, not sums of percentage returns.",
    "cost_scope": "source_costs_in_attributed_pnl_outer_fees_separate",
    "sample_basis": "attributed_closed_cycles",
    "producer": "composition/diagnostics.rs",
    "source_roles": [
      "composition_trade_attribution",
      "composition_equity"
    ]
  }
}"#;
