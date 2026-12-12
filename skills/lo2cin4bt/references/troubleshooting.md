# Troubleshooting lo2cin4bt v2.4.0

Start with the [desktop troubleshooting guide](../../../Troubleshooting.md).
Verify the ZIP, both executables, frontend assets, WebView2, and local port.
In PowerShell, check `Invoke-RestMethod http://127.0.0.1:2424/api/app/health`
for version `2.4.0`, status `ok` and runtime `rust`. Use the actual configured
port. For source builds, follow [Path B](../../../docs/INSTALL.md#building-from-source-path-b).

## No Configs In Run Center

Possible causes:

- The bundled catalogue under `backtester/contracts/strategy/examples/` is missing or unreadable.
- A custom config was removed from `workspace/runs/` or `workspace/wfa/`.
- Config JSON is invalid or does not use current supported contract.

Fix:

- Check repository integrity and inspect the Built-in tab. Run Center reads bundled configs directly.
- Check `/api/app/run-center/configs` and the configured workspace root.
- Use `indicator-recipes.md` and the [formula syntax](../../../Troubleshooting.md#formula-indicators)
  to create supported custom strategies when requested.
- Refresh Run Center after saving the config.

## Run Completes But Metrics Page Missing

Check:

- `outputs/app/artifact_manifests/{run_id}.json`
- `outputs/app/run_snapshots/{run_id}/`
- `outputs/app/chart_payloads/{run_id}/`
- Run Center batch result status.

Distinguish original result artifacts from derived display caches. If the saved
formal index and source tables are intact but a display projection is old, the
detail service regenerates only that view from verified sources. A backtest rerun
is not required. If the original result contract really lacks required evidence,
report the precise missing table/field before proposing a rerun; do not alter a
strategy config or delete results to hide a reader failure.

For missing holdings, signals, contribution or N/A metrics:

- Compare `candidate_detail_index.v1` roles and per-candidate row counts with
  `data_quality.source_table_counts` and full pageable output totals.
- Check `projection_revision`, exact candidate identity and committed hashes.
  A stale view may be reprojected; corrupt original data must fail closed.
- Keep execution observations and session-close data separate. An intraday
  result can have tens of thousands of bars but only a few dozen session dates.
- Allocation charts must span the entire history, not only the first page of
  holdings. All event rows remain available through the existing table pages.
- Check whether outcome metrics describe closed asset trades or portfolio NAV
  intervals, and whether N/A is mathematically legitimate, before calling it loss.

## Strategy Composition Shows Parameters Unavailable

- Inspect the committed `canonical_result_bundle.v1` and
  `portfolio_matrix_summary.v1`, not the candidate slug or current workspace config.
- Compact envelopes can omit configs while the full parameter values remain in
  summary `rows[].semantic_combo`. The candidate catalog reconciles this with
  canonical `config.resolved_params` through the [Rust source catalogue](../../../desktop/src-tauri/src/read_side/compositions/sources/candidates.rs).
- Intact saved summary evidence needs a reader correction, not a backtest rerun.
  Verify exact candidate identity, managed path, schema, size and committed hash;
  never silently accept conflicting values or parse numbers out of IDs.
- A fixed configuration means no parameter sweep, not a strategy without settings.
  Truly missing parameter evidence must remain unavailable, not labelled fixed.
- Catalog display is separate from source admission: missing asset ledgers or
  full provenance can still make an old result ineligible for composition.
- Inspect `plotter/web/e2e/composition.spec.ts` and the native composition tests.

## Deleted Config Still Shows Somewhere

- Deleted workspace config disappears from Run Center after refresh.
- Completed results remain in `outputs/app/` until local outputs/registry entries are cleaned.
- Do not delete user evidence without explicit approval.

## yfinance Or Internet Data Fails

- Check network access.
- Try again later.
- Confirm symbol spelling.
- Use daily bars for Yahoo Finance. If public data is unavailable, report the
  failure and ask before changing sources.

## Binance/Coinbase Symbol Problem

- Binance examples usually use symbols such as `BTCUSDT`.
- Coinbase examples may use product style such as `BTC-USD`.
- Do not mix provider-specific symbol conventions without an adapter.
- Binance and Coinbase history is paginated, but available depth still depends
  on the product listing date and provider availability.
- Requested end timestamps are exclusive. Provider rows outside the requested
  half-open window are rejected before duplicate validation.

## FUTU / IBKR Does Not Work

Native Rust sockets connect to Futu OpenD or TWS / IB Gateway for historical
data. Check gateway status, login, configured host and port, API permissions
and entitlements. See [broker connections](../../../Troubleshooting.md#broker-connections).
Passing config validation alone does not prove access to market data.

## Result Looks Wrong

Inspect in order:

1. Selected config.
2. Normalized config/snapshot.
3. Provider, bound execution/decision `BarSpec`, session calendar, timezone.
4. Data health and effective start.
5. Universe/provenance and missing assets.
6. Benchmark symbol/provider.
7. Costs and slippage.
8. Equity artifact.
9. Holdings, rebalance audit, and rebalance trades.
10. WFA selected rows or Parameter Matrix candidates.
11. App payload JSON.
12. Frontend component.

Never decide from a screenshot alone.

## WFA Admission Versus Window Execution

- Before data is loaded and windows are planned, app admission builds a
  structural request with `run_scope="single"`, retaining the declared
  `walk_forward_analysis` or `rolling_validation` workflow identity. This
  request is only checked for capabilities; it is not executed as a backtest.
- The actual train/test requests must still use `validation_train_window` /
  `validation_test_window` and explicit `workflow.window`. Never bypass that
  validation or invent date bounds to make preflight pass.
- `Validation window requests require workflow.window` at app startup usually
  indicates that admission was mistakenly compiled as window execution. Check
  the app entrypoint, not just the strategy's config or the lower-level runner.
- Preserve the underlying failure reason in the failed run, not only a generic
  `validation_workflow failed` message.
- Check [WFA admission](../../../desktop/src-tauri/src/scheduler/wfa.rs)
  and [window tests](../../../rust/lo2cin4bt_core/src/desktop_runner/wfa/tests.rs).
