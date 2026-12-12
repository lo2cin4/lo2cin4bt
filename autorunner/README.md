# Run Center and backtests

The v2.4.0 [Rust scheduler](../desktop/src-tauri/src/scheduler.rs) accepts
`strategy_run` configs through Run Center. This directory retains a
[configuration template](templates/config_template.json). Use the
[bundled catalogue](../backtester/contracts/strategy/examples/) to run
examples without copying them into your workspace.

## Authoring and execution

1. Save a custom strategy directly under `workspace/runs/`. Declare
   `data.bar_time`, `data.stream_binding`, the account, execution assumptions
   and any parameter domains explicitly.
2. The [native compiler](../rust/lo2cin4bt_core/src/strategy_compiler/)
   checks and normalizes the config, including [formula indicators](../docs/rust-fast-path-coverage.md#formula-indicator-dsl).
3. The [native runner](../rust/lo2cin4bt_core/src/desktop_runner/) loads
   market data, executes the requested backtest or matrix, validates results
   and publishes app-managed evidence in `outputs/app/`.
4. For [walk-forward analysis](../validation_workflow/README.md), reference
   the strategy from a `wfa_run` in `workspace/wfa/`.

See [runtime flow](../docs/runtime-flow.md) and [testing](../docs/BACKTEST_TESTING.md).
