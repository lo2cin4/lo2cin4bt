# metricstracker

The [Rust core](../rust/lo2cin4bt_core/src/metrics.rs) computes performance
metrics after validation. [Parquet input](../rust/lo2cin4bt_core/src/metrics_parquet.rs)
and [publication](../rust/lo2cin4bt_core/src/desktop_runner/backtest/publication.rs)
also run in Rust. The desktop reads published evidence for the selected
candidate. See [runtime flow](../docs/runtime-flow.md).

## Metric Assumptions

- `time_unit`: annual sessions after the mandatory Rust session-close
  projection, usually `252` for traditional exchanges and `365` for crypto.
- `risk_free_rate`: annual rate as decimal, for example `0.04` for 4%.
- Calmar is canonicalized as:

```text
(Annualized_return - risk_free_rate) / abs(Max_drawdown)
```

See [metric assumptions](../docs/ai/AI_MANUAL_SKILL.md#metric-assumptions)
and [the test guide](../docs/BACKTEST_TESTING.md).
