# Frontend Pages

Use this to teach users how to read the browser app.

## Command Center

Look first:

- Recent completed runs.
- Latest result links.
- Successful/failed module counts.
- Whether the user should open Run Center, Metrics, or WFA next.

Can mislead:

- A recent run being listed does not prove every artifact needed by every page exists.
- A failed or partial run may still have useful logs but should not be treated as final evidence.

Source:

- `GET /api/app/command-center`
- `plotter/web/src/pages/CommandCenterPage.tsx`

## Run Center

Look first:

- Config list for Backtests and WFA. The eight accepted source-bound internal
  inputs are hidden from the ordinary list; general strategy/config version
  grouping is not yet implemented.
- Batch status.
- Stage/status messages.
- Buttons to open config or output folders.

Can mislead:

- Deleted workspace configs disappear after refresh, but completed output artifacts remain until outputs/registry are cleaned.
- Stale running jobs may need registry/log inspection.
- Backtests and WFA use different config folders and artifact directories.

Source:

- `GET /api/app/run-center/configs`
- `POST /api/app/batches`
- `plotter/web/src/pages/RunCenterPage.tsx`

## Metrics Overview

Look first:

- Strategy Table selected row.
- Total return, CAGR, Sharpe, Calmar, max drawdown.
- Benchmark label and whether benchmark is shown.
- Data health, effective start, loaded assets, warnings.

Can mislead:

- `QQQ Buy & Hold` and `SPY Benchmark` differ because the benchmark symbol differs, even if both are buy-and-hold.
- Parameter Matrix winners are not WFA proof.
- Portfolio rows may have rebalance counts rather than closed single-asset trade counts.

Source:

- `GET /api/app/metrics/{run_id}/overview`
- `outputs/app/chart_payloads/{run_id}/metrics_overview_payload.json`
- `plotter/web/src/pages/MetricsOverviewPage.tsx`

## Parameter Matrix

Look first:

- Parameter axes and candidate table.
- Objective/ranking basis.
- Robust shortlist and acceptance templates.
- Cluster/plateau evidence if available.

Can mislead:

- It is in-sample/grid evidence unless linked to WFA OOS.
- No-domain or single-axis table-only state is not automatically an error.
- Candidate review helps choose what to validate next; it is not a final production signal.

Source:

- `GET /api/app/metrics/{run_id}/parameter-matrix`
- `plotter/web/src/pages/ParameterMatrixPage.tsx`

## Backtests

Look first:

- Selected strategy summary.
- Equity and benchmark curves.
- Drawdown, monthly/yearly rows, risk metrics.
- Trades or reconstructed closed portfolio legs.
- Allocation changes, target holdings, asset contribution, turnover, costs, risk gates.

Can mislead:

- Missing gross/net or slippage sensitivity means not generated, not zero.
- Portfolio rebalance rows are not identical to single-asset closed trades.
- Same date rows may be open/close session events; inspect exchange time.

Source:

- `GET /api/app/backtests/{run_id}/{backtest_id}`
- `plotter/web/src/pages/BacktestsPage.tsx`

## Strategy Allocation / 策略資金組合

The unreleased 2.3.0 route `/compositions` selects committed backtests and exact
candidate parameters, including candidates outside the overview top 20.

- Choose sources, enter positive percentages totaling 100%, then select initial
  allocation (drifting weights) or periodic rebalancing. Confirmation saves a
  config under `workspace/compositions/` and uses the existing sequential queue.
- The main builder shows only added sources. “Add strategies / 加入策略” opens
  a viewport-bounded picker with saved runs and parameter candidates side by
  side; narrow screens use two steps. Search/pagination preserves checked
  run/candidate identities across pages. Each checkbox performs bounded source
  admission before the source enters the selected cart; an invalid source stays
  unchecked with a local rerun-required reason, while valid choices remain usable.
  Close/Escape aborts pending reads without changing existing allocations.
  Parameters have readable labels; full source identities remain expandable.
  The saved-run pane defaults to the newest committed result for each exact
  normalized `strategy_run` series. “Show history / 顯示歷史版本” expands all
  immutable runs and marks latest versus historical records. The grouping key
  is a canonical execution-config hash that excludes declared presentation and
  documentation fields; it is never the display title or config filename.
  Missing, malformed or workflow-mismatched config snapshots remain isolated
  instead of being guessed into another series. Selecting history still pins
  the exact run and candidate; no result file is overwritten or deleted.
  A selected-parameter cart shows the run name, parameters and exact batch for
  every pending selection across runs/pages. It shares the picker's one draft,
  so individual, checked-bulk and clear-list removal immediately uncheck the
  original cards and update per-run counts. Wide screens show it alongside the
  two source panes; narrow screens use a list toggle with focus restoration.
  Removal only changes pending UI selections, never saved results or existing
  allocations. During a source compatibility check all selection mutations remain disabled.
  When source parameter metadata is unavailable, the cart keeps the candidate
  ID visible for disambiguation; it must not infer parameter values from it.
  Candidate parameters come from verified committed canonical `resolved_params`
  or matrix-summary `semantic_combo`, reconciled by exact candidate identity.
  A compact envelope without config must not hide the saved summary parameters.
  Conflicting, foreign or duplicate parameter evidence fails explicitly; missing
  metadata is distinct from an explicit fixed configuration (no parameter matrix).
  A verified saved single-backtest config with empty parameter domains is fixed;
  its saved indicator details can be displayed without decoding candidate IDs.
  A fixed source shows that meaning directly and does not render a meaningless
  candidate-search box. Search tokenizes case, spaces and punctuation, and includes
  strategy titles, IDs and `key = value` card wording.
  Reading these display values does not waive full source/ledger admission.
  Advanced controls collapse, and the allocation total/review bar stays visible.
  Equal allocation splits exactly 10,000 basis points, assigning the remainder
  to the first rows. None of these controls changes Rust financial calculations.
- Results show the common period, immutable source links, NAV, exposure,
  contribution, full-period/selected rolling correlations, source trade statistics
  and separately funded cash P&L. Click a source to open its original candidate.
- All nine result tables remain pageable at 10/20/50 rows and downloadable as
  full-precision Parquet. Charts have bounded display density; metrics never use
  the display sample. This is a dedicated composition view, not a reinstatement
  of the removed generic records panel on the original Backtests page.
- Source costs are already in NAV; outer rebalancing fees are separate. A
  100% allocation can still hold cash or have leveraged look-through exposure.
- The unconverted research index begins at 100. Initial-only weights drift;
  it does not model a shared-cash account or joint fills and does not change
  the underlying stock backtest's capital or whole-share policy.
- Currency labels remain explicit. The current mode is an unconverted research
  index, not equivalent to FX conversion or shared-margin/live cash simulation.
- Undefined metrics retain reasons. No composition benchmark is implied, so its
  benchmark metrics remain unavailable rather than using an arbitrary source.
- Old results missing the required asset ledgers/actual holdings must fail
  admission. Do not modify configs or fabricate data to force them through.

Source: `app/api/composition_routes.py`, `app/api/composition_queries.py`,
`plotter/web/src/pages/CompositionPage.tsx`, `CompositionResultView.tsx`.
Acceptance: `tests/test_composition_api.py`, `tests/test_composition_saved_pipeline.py`,
`plotter/web/e2e/composition.spec.ts`. Picker-only UI scenarios use mocked source
responses in `plotter/web/e2e/composition-picker.spec.ts`; these do not prove
financial correctness. The integration tests use isolated Rust-produced evidence;
they are not a claim that every historical user result has been accepted.

## WFA / Rolling Validation

Look first:

- Whether it is WFA optimization or rolling validation.
- IS/OOS window sizing. Check pre-window warmup separately for IS and OOS:
  complete, incomplete, and not recorded are distinct states.
- Unselected objectives and their recorded reasons, including no eligible
  candidate or an unavailable ranking objective; display does not change eligibility.
- Selected optimum per window.
- Average OOS metric, OOS positive window share, OOS/IS ratio, parameter stability.
- Portfolio allocation/contribution by window when available.

Can mislead:

- Diagnostic candidate rows are not official selected optimum rows.
- Legacy grid artifacts can be inspectable but should not become final pass/fail evidence.
- Fixed strategies validate windows without IS re-optimization.

Source:

- `GET /api/app/wfa/{run_id}/dashboard`
- `plotter/web/src/pages/WFAPage.tsx`

## Optional Statistical Analysis Output

Look first:

- Whether an optional statanalyser diagnostic artifact exists for this run.
- Whether the user explicitly requested factor diagnostics in addition to the normal backtest.

Can mislead:

- Do not claim IC, Rank IC, Fama-MacBeth, VIF, or full risk model support unless the current artifact and tests prove it.

Source:

- `GET /api/app/statanalyser/{run_id}`
- `statanalyser/`

There is currently no dedicated React route or page for this output. The API is not part of the required `dataloader -> Rust backtester -> mandatory result validator -> Rust metrics/PlotBundle -> plotter/web` chain. Its absence must be reported as `not applicable` unless the optional diagnostic workflow was requested.

## Backtests Presentation Boundary

- Use the existing dedicated charts, metrics, and portfolio/trade tables.
  The extra generic "Detailed Records / 詳細資料" panel was removed at the
  user's request. Do not reintroduce it or a raw-JSON table without a new request.
- Removing that UI panel does not delete result artifacts, section APIs,
  existing table pagination, or the page's one-click download feature.
- Portfolio-value intervals are not filled asset trades. Do not relabel their
  starting/ending NAV as executed asset prices or reconstruct trades in the browser.
- Missing visible data must be checked against the saved result tables, not
  hidden or replaced with zero. Initial and subsequent pages retain the same
  immutable candidate identity and verified row totals.
- `allocation_timeline` is an independent bounded, whole-history view of complete
  timestamp groups. It includes the first/last source event and never substitutes
  the first page of `holding_rows` for the complete allocation history. Sampling
  affects chart density only; full holdings, signals and changes remain pageable.
- Return-quality statistics with basis `portfolio_value_intervals` are labelled
  as portfolio intervals, not closed-asset trade performance. This distinction
  must survive future UI redesigns.
- Acceptance: `backtestDetailDelivery.test.ts` protects the UI boundary;
  `tests/test_detail_records_paging.py` protects the retained section APIs.

The Metrics Overview picker consumes `candidate_count` and optional `single_candidate_parameters` from `GET /api/app/metrics/runs`. The selected Overview or navigation header supplies candidate detail.
