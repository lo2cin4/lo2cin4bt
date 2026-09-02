# Troubleshooting lo2cin4bt 2.3.0

Use this for current browser-first lo2cin4bt.

## Fast Health Check

```bash
uv run --locked --exact python scripts/doctor.py
```

Expected:

- Python 3.12+.
- Required Python packages available.
- Node and npm available unless `--skip-node` is used.
- `plotter/web/package-lock.json` exists.

## App Does Not Open

Check:

1. Did `uv run --locked --exact python main.py` start without error?
2. Is the URL exactly `http://127.0.0.1:2424/`?
3. Is port 2424 already occupied?
4. Did `plotter/web/dist/` get built?

Fix:

```bash
cd plotter/web
npm ci
npm run build
cd ../..
uv run --locked --exact python main.py
```

Windows port check:

```powershell
Get-NetTCPConnection -LocalPort 2424
```

## Frontend Looks Blank Or Old

- Rebuild `plotter/web`.
- Hard refresh the browser.
- Restart `uv run --locked --exact python main.py`.
- Confirm API health: `http://127.0.0.1:2424/api/app/health`.

## No Configs In Run Center

Possible causes:

- The workspace is a clean public clone and no example configs have been initialized yet.
- The local example files were intentionally deleted from `workspace/runs/` or `workspace/wfa/`.
- Config JSON is invalid or does not use current supported contract.

Fix:

- Ask the AI agent to initialize supported example configs from bundled contracts into the ignored workspace folders, then refresh Run Center.
- Run `uv run --locked --exact python scripts/doctor.py` if the folders are
  still empty after launch.
- If the user intentionally deleted the examples, ask Codex to create a supported `strategy_run` config using `indicator-recipes.md`.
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
  canonical `config.resolved_params` through `app/api/candidate_parameter_catalog.py`.
- Intact saved summary evidence needs a reader correction, not a backtest rerun.
  Verify exact candidate identity, managed path, schema, size and committed hash;
  never silently accept conflicting values or parse numbers out of IDs.
- A fixed configuration means no parameter sweep, not a strategy without settings.
  Truly missing parameter evidence must remain unavailable, not labelled fixed.
- Catalog display is separate from source admission: missing asset ledgers or
  full provenance can still make an old result ineligible for composition.
- Regression coverage: `tests/test_candidate_parameter_catalog.py`,
  `tests/test_composition_api.py`, and the real API picker scenario in
  `plotter/web/e2e/composition.spec.ts`.

## Deleted Config Still Shows Somewhere

- Deleted workspace config disappears from Run Center after refresh.
- Completed results remain in `outputs/app/` until local outputs/registry entries are cleaned.
- Do not delete user evidence without explicit approval.

## yfinance Or Internet Data Fails

- Check network access.
- Try again later.
- Confirm symbol spelling.
- `1m` requests are limited to the most recent 8 calendar days by the current
  fail-closed adapter contract.
- Other certified yfinance intraday intervals are limited to the most recent
  60 calendar days and are not paginated.
- Use file-backed data if public provider is unavailable.

## Binance/Coinbase Symbol Problem

- Binance examples usually use symbols such as `BTCUSDT`.
- Coinbase examples may use product style such as `BTC-USD`.
- Do not mix provider-specific symbol conventions without an adapter.
- Binance and Coinbase history is paginated, but available depth still depends
  on the product listing date and provider availability.
- Requested end timestamps are exclusive. Provider rows outside the requested
  half-open window are rejected before duplicate validation.

## FUTU / IBKR Does Not Work

These are not first-run features. They require:

- Optional Python packages from the locked `brokers` dependency group
  (`uv sync --locked --group brokers`).
- Local gateway app.
- API permissions.
- Host/port config.
- Market-data entitlements.

If the gateway is missing, call it an environment issue, not a strategy config issue.
Config/schema acceptance proves only that the requested bar contract is
supported by the adapter. It does not prove that the current machine has the
package, gateway, login, permissions, or entitlement needed to download it.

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
- Regression coverage: `tests/test_wfa_admission_boundary.py` exercises public
  config loading and app admission separately from real window execution tests
  in `tests/test_unified_portfolio_wfa_runner.py`.
