# lo2cin4bt AI Manual Skill

> Canonical repo-local skill: `skills/lo2cin4bt/SKILL.md`.
> Use that skill first, then load only the required files under
> `skills/lo2cin4bt/references/`.

For a task, follow the named entrypoints and load relevant references rather
than scanning generated outputs, caches or unrelated private workspace data.
The current repository version is 3.0.0.

## Factor & ML Research

Open **Factor & ML Research** (`/factors`) and choose the offline BTC 24/7 or
US ETF demo. Both generate synthetic `pit_data.v1` observations and seal
`factor_table.v1` inputs locally. For a new study, paste a complete
[`ResearchRequest`](../../rust/lo2cin4bt_core/src/ml_alpha/README.md) in the
custom JSON editor. A demo's `research.json` illustrates the format.
Use paths relative to the app folder under `workspace/`. Check the PIT release
and availability times, session grid and factor order across symbols. Keep
one persistent `vault_dir` per study, including retries and parameter changes.
Once `holdout_receipt.json` exists, the reserved sample has been opened.

With the gateway running, read `GET /api/factor-research/overview`. To run a
requested demo, POST `{"preset":"btc"}` or `{"preset":"etfs"}` to
`/api/factor-research/run`. The same route accepts the custom JSON directly.
Poll `GET /api/app/batches/{batch_id}` until completion. Use `jobs[0].run_id`
as the exact study ID for `GET /api/factor-research/studies/{study_id}`.
Under `workspace/outputs/factor-research/{study_id}/`, inspect `study.json`
and `signal/signal_manifest.json` with its `alpha_signal.v1` Parquet file.
Copilot can read the saved evidence using `lo2cin4bt_list_factor_studies`
and `lo2cin4bt_get_factor_study` without launching a run.

- Start with training-only `factor_eval`. IC measures association with forward
  returns. ICIR divides mean IC by its dispersion across blocks or sessions.
  Inspect sample counts, quantiles, HRP clusters, VIF and stationarity.
  Granger measures predictive association. It cannot establish causality.
- Compare primary prediction IC, MSE and direction hit rate across development
  and frozen holdout. MDI reports tree split gain, MDA measures the score drop
  after shuffling a feature and SFI scores a one-feature refit. Higher negative
  mean squared error is better. Linear models have no MDI.
- PSR compares Sharpe with zero. DSR adjusts for trial count using estimated
  trial Sharpe dispersion. PBO checks how often an in-sample winner ranks
  poorly out of sample. FDR shows the primary test's adjusted p-value.
  These comparisons use gross development returns and can share correlated
  features. Treat them as diagnostics. A null estimate is unavailable.
- The continuous cash-weight curve includes warm-up, development and holdout
  after costs. Report the holdout separately. Synthetic data cannot establish
  investment performance.

## Windows portable research

Use the extracted folder as the working directory. Run one command at a time in PowerShell.
No GUI, HTTP listener or separate background process is required.

```powershell
.\lo2cin4bt.exe --research workspace/runs/qqq-study.json --through 2025-12-31
.\lo2cin4bt.exe --research workspace/wfa/qqq-study.json --through 2025-12-31
```

Create these files first. Use the next calendar day as the exclusive Yahoo daily
`data.end_date` (here `2026-01-01`). Check exit status, the committed package and
each row's actual session range before starting WFA. Read JSON from stdout only.
For legacy files containing case variants use PowerShell 7 `ConvertFrom-Json -AsHashtable`.
Use `windows`, `candidates` and `stitched_oos` to audit the selected training parameters,
the acceptance criteria and actual test coverage. The optional `--headless` mode serves
`GET /api/app/wfa/<run_id>/dashboard` for an existing result. See the
[portable guide](../../scripts/portable-ai/docs/ai/AI_MANUAL_SKILL.md.in) for the full procedure.

### Auditable Yahoo daily snapshots

For Yahoo daily stocks, set `basis_asof_policy` to `historical_cutoff` and
`basis_asof_date` to an inclusive `YYYY-MM-DD` under
`simulation.cash_quantity_capability.stock_price_basis_policy`.
Choose a completed date on or after the last scoring date. A later cutoff
can affect restored share prices through splits without extending the backtest.
Keep Yahoo's exclusive `data.end_date` separate. In the sealed manifest,
check `tables.stock_basis_action_evidence.stock_price_basis_policy` for
`basis_asof`, `basis_tail.score_end`, `basis_tail.retrieved_at_utc` and
the response hashes in `source_cache_units`. The cutoff limits today's
response and cannot prove what Yahoo published on the historical date.
See the [policy and audit fields](../backtest-config-and-contracts.md#pin-a-yahoo-daily-stock-cutoff).

### Periodic rebalancing with a matched cash control

Use the [native comparison request](../../rust/lo2cin4bt_core/src/composition/README.md#按交易日收市再平衡及零息現金對照)
for compatible saved daily strategies in one currency. Supply exact source
IDs, positive weights totaling 10,000 basis points and a common exchange
calendar. Each source needs NAV at every scheduled close, including early closes.

```powershell
.\engine_service_cli.exe periodic-comparison . workspace/compositions/paired.json outputs/paired-receipt.json
```

Both portfolios rebalance at the first session close of each new quarter
or year, or on the same explicit session dates. The control replaces
`cash_replacements` with zero-interest cash (NAV 1), retaining at least one
security and the same starting capital and target weights. Initial allocation
is free. Rebalance fees apply to securities only. Check `report.sessions`
and `receipt_sha256` in the new local file. This command leaves desktop
result history unchanged.

### Strategy Correlation Matrix

In **Strategy Allocation**, add at least two compatible saved candidates, set
positive weights totaling 100%, choose initial allocation or periodic rebalancing
and confirm the run. Open **Strategy Correlation Matrix** in the saved result.
With the app running, you can also use the composition's `run_id` to read
`correlation_matrix` from `GET /api/app/compositions/{run_id}`.

- Check `overlap_return_count` first. Few shared UTC daily returns make estimates
  noisy. Treat `null` as undefined, never zero.
- Compare Pearson (linear daily return correlation) with Spearman (return ranks).
  A large gap can signal outlier days. High drawdown correlation can reveal shared
  stress even when return correlation is low. Pair summaries always use Pearson
  correlations of daily returns.
- A Diversification Ratio above 1 means lower volatility at fixed target weights
  than the weighted average of individual volatilities. Effective N below the
  strategy count signals concentrated weights. Correlations can change with market
  conditions and cannot guarantee profits. See the [performance guide](../../skills/lo2cin4bt-performance-analysis/SKILL.md#strategy-correlation-matrix).

The research index starts at 100. Initial-only weights drift. The index does
not model a shared cash account or joint fills. Underlying backtest account
policies are unchanged. A checked example does not certify every default config.

For a matched-frequency zero-interest cash control, use the standalone
[`periodic-comparison` command](../../rust/lo2cin4bt_core/src/composition/README.md#按交易日收市再平衡及零息現金對照).
Choose at least two same-currency daily results with NAV at every required
exchange close. Specify which strategies the control replaces with cash
and retain at least one invested strategy. Both groups use the same target
weights and schedule. Cash transfers incur no rebalance fees. Read the
local receipt for both groups and their differences. The command does
not add a result to the desktop list.

## Current Public Contracts

User-facing runnable configs use:

- `strategy_run` for single backtests, parameter matrices and strategy examples.
- `wfa_run` for walk-forward analysis or rolling validation with an explicit
  `strategy_run_path`.

Teach only these current public schema names. Do not introduce version-suffixed
schema names in beginner or public-facing material.

## Strategy Building Blocks

Review a strategy in five stages. In the capability report, identify each
rule by its purpose and name the field or operation that implements it.

| Stage | ID family | What to verify |
| --- | --- | --- |
| Data 數據積木 | `BLK-DATA-*` | Provider, universe, session calendar and when each input was available |
| Factors 因子積木 | `BLK-FAC-*` | Calculations, signals, eligibility and rankings |
| Risk 風控積木 | `BLK-RISK-*` | Short permission, exposure limits and gates that can stop orders |
| Position sizing 倉位積木 | `BLK-SIZE-*` | Target weights, quantity increments and partial adjustments |
| Backtesting 回測積木 | `BLK-BT-*` | Rebalance schedule, fills, costs, slippage, benchmark and validation workflow |

Keep `BLK-*` IDs in the report. For technical mapping, look up the
canonical operation, `block_kind` and allowed usage sites in
[`op-registry-v1.json`](../../app/contracts/generated/op-registry-v1.json).
Use the schema for settings such as exposure limits.

When the desktop is running, consult
`GET /api/app/run-center/strategy-capabilities` or use Copilot's
`lo2cin4bt_strategy_capabilities` tool. Check the intended usage site and
account for each block. Copy only the relevant fields from a catalog
fragment, then validate the entire `strategy_run` in Run Center or through
`lo2cin4bt_validate_config`. The [catalog guide](../rust-fast-path-coverage.md#composable-strategy-building-blocks)
distinguishes config fields, the optional graph and saved-result diagnostics.

For strategy creation, load
`skills/lo2cin4bt/references/strategy-authoring-template.md` before
writing a runnable config. If a rule is ambiguous, return `needs_clarification`
and ask for the missing detail. If a defined rule lacks support, return
`unsupported_needs_new_building_block` and produce no runnable config.
For each gap, give `missing_drawer` (`DATA`, `FAC`, `RISK`, `SIZE` or `BT`),
a matching `missing_block_id` and the reason. For example, an unsupported
Optuna search in WFA would use `BT` and the proposed ID `BLK-BT-OPTUNA`.

When the strategy is supported, the AI must apply
`skills/lo2cin4bt/references/strategy-identity-and-summary.md`. It writes the
short human strategy concept into `platform.display_label`, encodes all actual
behavior in structured executable fields, and previews both the result selector
and Strategy Logic panel from the config before calling it runnable. Completed
run pages deterministically read the saved strategy snapshot; they do not ask
AI to reinterpret the user's original sentence.

### Cross-asset factors

Use `BLK-FAC-CROSS-ASSET-RATIO` and `BLK-FAC-CROSS-ASSET-SPREAD` in the
factor review. This daily `strategy_run` fragment uses `selection_timing_portfolio`
with `cash_quantity_execution.v4`. Include all three symbols in
`simulation.instrument_terms`. Only SPY is traded. XLY and XLP supply the
signal directly from the same market data, without an external feature CSV.

```json
{
  "universe": {"symbols": ["SPY", "XLY", "XLP"]},
  "computed_fields": [
    {"name": "xly_xlp_ratio", "op": "cross_asset.ratio", "numerator_symbol": "XLY", "denominator_symbol": "XLP", "field": "close"},
    {"name": "xly_xlp_spread", "op": "cross_asset.spread", "left_symbol": "XLY", "right_symbol": "XLP"}
  ],
  "signals": {
    "entry": {"field": "xly_xlp_ratio", "op": "ge", "value": 1.8},
    "exit": {"field": "xly_xlp_ratio", "op": "lt", "value": 1.8}
  },
  "selection": {},
  "allocation": {"method": "position_state", "symbol": "SPY", "target_weight": 1.0},
  "rebalance": {},
  "fill_model": {
    "timing": "timeline",
    "actions": [
      {"signal": "entry", "action": "enter", "offset_bars": 1, "price": "open"},
      {"signal": "exit", "action": "exit", "offset_bars": 1, "price": "open"}
    ]
  }
}
```

The two operations compute XLY / XLP and XLY − XLP for each bar. Both
inputs must belong to `universe.symbols`. The selected `field` defaults to
`close` and can also be `open`, `high`, `low` or `volume`. A nonpositive
denominator or a non-finite input yields a missing ratio. Each symbol gets
the same value once both observations are available. Here a close ratio of
1.8 or higher targets 100% SPY and a lower ratio targets 100% cash.
Both actions fill at the next session open.

For a moving threshold, append
`{"name":"ratio_sma","op":"indicator.sma","source":"xly_xlp_ratio","period":20}`
and replace `"value": 1.8` in both comparisons with `"right_field": "ratio_sma"`.
For a rolling z-score use `indicator.zscore` with the same source and period.

## Current Execution Model

New strategy timing should be explained as:

```text
lo2cin4bt.exe (Rust/Tauri gateway) + TypeScript/React interface
-> strategy_run or wfa_run from Run Center
-> engine_service_cli.exe (sibling Rust service)
-> schema + Strategy Building Block support validation
-> normalized Machine IR and EngineRequest
-> native market data and formula evaluation
-> shared Rust simulation and accounting
-> CanonicalResultBundle
-> mandatory Rust result validator
-> Rust metricstracker and PlotBundle
-> app-managed payloads
-> frontend result pages on port 2424
```

The current mental model is simple:

1. The strategy decides what it wants to hold.
2. Timeline actions decide when and at what price the trade happens.
3. Every supported profile compiles into the same EngineRequest and enters the
   persistent shared Rust engine; profiles describe intent, not separate runtime
   families.
4. The Rust engine writes one CanonicalResultBundle containing the applicable
   equity, trades, holdings, rebalance, risk, and audit evidence.
5. The mandatory Rust validator checks the bundle before Rust metricstracker and
   PlotBundle generation.
6. Rust handles config validation, scheduling, market data, publishing and
   result reads. The desktop calls the sibling Rust service. Unsupported
   requests must report the native diagnostic.
7. For custom indicators, use a `computed_fields` item with `type: "formula"`
   and exactly one of `expression` or `definition`. The latter names a JSON
   file in `workspace/indicators/custom/`. See [formula examples](../../Troubleshooting.md#formula-indicators).

## Time And Data Contract

For [Yahoo daily stock restoration](../backtest-config-and-contracts.md#pin-a-yahoo-daily-stock-cutoff),
use `basis_asof_policy: historical_cutoff` with an inclusive `basis_asof_date`.
Verify the last scoring date, the basis cutoff and `retrieved_at_utc` separately
in the sealed evidence. A cutoff limits which observations and actions enter
validation. It cannot prove what Yahoo published on that date.

- Runnable configs express timestamp and bar semantics through typed
  `data.bar_time` plus execution/decision stream bindings. Do not teach the
  retired flat `frequency`, `interval`, or `timezone` fields. The optional
  `data.calendar`, `data.asset_calendars`, and `data.calendar_overrides`
  control how `indicator.calendar_return` recognizes the final month's
  last trading day. Execution sessions continue to use `data.bar_time`. Monitor matrix runs through Run Center
  using the reported stage and progress. Cancellation applies to the running batch.
- Direct daily input remains daily input. A declared higher-timeframe decision
  stream is derived by the shared Rust runtime from the execution stream.
- `yfinance` supports daily requests only. Intraday provider requests must
  match the declared Binance, Coinbase, FUTU, or IBKR capabilities. FUTU and
  IBKR use native Rust TCP clients. They require an authorized Futu OpenD or
  IBKR TWS / IB Gateway session and permission to read historical market data.
- Missing, duplicated, or out-of-order rows fail the run with structured
  failure evidence. The loader does not invent, reorder, backfill, or silently
  switch provider data.

Calendar lower bounds are validated before provider access. For an external
feature whose calendar is `XNYS`, `source.window.start` and the execution
start may not precede `2006-09-11`; return
`calendar_window_start_before_first_session` instead of clamping or
backfilling. Preserve declared warm-up, availability, session alignment,
carry, and fill timing.

For a daily external feature that requires the immediately preceding source
session, use alignment version `asof_available.v1` with
`session_relation: previous_source_session` and `carry_policy: forbidden`.
Supply an independent source calendar with a preceding session and a schedule
that covers the execution dates. The sealed engine selects only that source
session and checks the order cutoff. A missing or late row fails instead of
carrying an older row. `availability.max_age` remains part of the availability
identity but does not gate this mode. Calendars inferred from the feature's
observed rows are ineligible. Existing latest-available alignment still uses
its declared maximum age.

Register a calendar in [calendar_registry.json](../../runtime_contracts/calendar_registry.json).
Record its source, IANA timezone, resolver, allowed versions, and whether it is
independent and eligible for execution. The last version in the list is used for
new preparations. Keep historical versions in the list for sealed replay.
For a file-backed schedule, use the `session_csv` resolver. Put the source
file under `workspace/datasets/` and register its relative `path`, SHA-256,
`coverage_start`, and `coverage_end_exclusive`. The CSV has exactly
`session_label,open_timestamp,close_timestamp`, in ascending session-label
order, with timezone-aware timestamps. The coverage dates describe the period
in which an unlisted day is known to be closed. For previous-source selection
the resolved schedule needs a session on or after the final execution label
to establish the upper boundary. Only set `independent` when the schedule
comes from evidence independent of the feature observations.

### Requested, effective, and history windows

Keep three meanings separate:

- `requested` is the score/window requested by the config.
- `effective` is the Rust-enforced score window with
  `effective_scoring_context.v1` provenance.
- `history` / `history_start` is causal seed/readiness input, not a second
  score window.

For `cold_start`, keep the requested/effective scoring grid and retain flat
NAV waiting rows while a required indicator is unavailable; do not move the
effective start to the first trade. For `prehistory`, permitted earlier data
may establish readiness, but it must not create pre-score fills, NAV, or
financial statistics. Shared required raw coverage is not
`indicator-ready`; comparison-only references must not narrow the strategy
window. `asof_available.v1` with `carry_policy = bounded_by_max_age` may
carry only within the causal cutoff and max age, preserving source identity/time;
it must never invent an execution price or publication evidence.

Rust bounded-as-of and explicit evaluation policy are bounded capabilities.
On the supported sealed-v3 as-of route, Rust backtest and matrix readers
validate and retain `effective_scoring_context.v1`; WFA validates the supported
IS comparison set and selected OOS result separately. This is not full
strategy-family or end-to-end UI support. WFA rejects mixed supported and legacy
comparison sets and supported sets that would split across batches; cash WFA
as-of effective context is not supported. Missing score-grid observations and
`projection_admission.strict_coverage_status = unverified_expectations` remain
unverified. Unknown publication expectations cannot be upgraded to strict
certification or rejected only because they are unknown.

See the [desktop gateway](../../desktop/src-tauri/src/gateway.rs) and
[engine service](../../rust/lo2cin4bt_core/src/bin/engine_service_cli.rs)
for the local process boundary.

## Shared Rust Compute Boundary

Teach the compute boundary this way:

- Single-asset, selection/timing, allocation, rotation, calendar-event, pair,
  and multi-leg profiles are authoring shapes for one shared Rust runtime.
- WFA explicitly reruns the referenced strategy config over isolated train/test
  windows; it does not introduce another strategy engine.
- In each WFA window, rank eligible candidates using only the in-sample (IS)
  objective, freeze the selected parameters, and evaluate them out of sample
  (OOS). A single candidate is fixed-parameter validation; rolling validation
  tests a fixed policy without parameter ranking. Each window starts its own
  configured account; IS holdings are not carried into OOS. Warmup history is
  available for signals but is excluded from scoring.
- Rust owns metric calculations, result validation and chart projection.
  WFA supports native grid search and fixed-rule rolling validation.
- Public teaching describes one validated route from EngineRequest to
  CanonicalResultBundle, metrics, PlotBundle, and app payloads.

Use `validation_report`, artifact manifests, and generated payloads as evidence
for the route a run actually used. Do not infer the route from a screenshot.


## Metric Assumptions

Strategy configs may set:

- `metricstracker.time_unit`
- `metricstracker.risk_free_rate`

Traditional daily assets default to 252 annualization days. Crypto defaults to
365. The default annual risk-free rate is 0.04 unless the config overrides it.
Sharpe, Sortino, CAGR, Calmar, and annualized volatility should be explained
under those assumptions. For intraday strategies, the displayed intraday equity
and trades keep their bar timestamps, while headline annualized metrics use one
validated equity close per market session. `intraday_max_drawdown` separately
measures the largest peak-to-trough decline inside sessions.

## Candidate And Artifact Contract

- Canonical candidate identity is
  `base_strategy_id:workflow_id:parameter_suffix`; parameterless runs use
  `fixed`.
- `run_id` and `request_id` identify an execution. They must not be used as a
  substitute for candidate identity.
- Ranking rows, selected objectives, retained artifacts, WFA windows, and
  dashboard payloads must match the canonical candidate identity exactly.
  Missing or mismatched evidence is a contract error; never display a nearby or
  first-available result.
- Parameter Matrix and WFA execute candidate sets in bounded batches. WFA
  records the search count, selected parameter sets, and per-window evidence.
  Materialization depends on the admitted route: cash WFA training currently
  uses full artifacts, while supported perpetual training can use summaries.
  Explain missing historical evidence as unrecorded, not as a zero count.

## Launch and verification

Use the [Windows portable ZIP](../INSTALL.md#windows-portable-zip-path-a).
Extract it to a writable folder, run `.\lo2cin4bt.exe` and check
`Invoke-RestMethod http://127.0.0.1:2424/api/app/health`. Expect version
`3.0.0`, status `ok` and runtime `rust`. Verify that Run Center lists
11 bundled strategies and 11 WFA wrappers before diagnosing a missing custom file.

For a source checkout, use [Rust 1.96.0 and Node.js](../INSTALL.md#building-from-source-path-b).
Follow [the CI checks](../QUALITY_GATES.md) and run
`.\scripts\verify_windows_portable.ps1` against a packaged archive.
Desktop screenshots use Edge CDP or Chrome. See [troubleshooting](../../Troubleshooting.md)
for browser overrides and live Copilot model discovery.

## Result Page Semantics

`Metrics Overview`, `Backtests`, `Parameter Matrix`, and `WFA` are result
pages. They show completed app-managed runs from `outputs/app/`, not every config
that exists in `workspace/runs/` or `workspace/wfa/`.

If Run Center can see configs but result pages are empty, the correct first
explanation is: no current completed run result has been generated yet.

## Fresh Clone Workspace

The public repository does not track local runnable workspace configs or
outputs. A fresh clone may have empty `workspace/runs/` and `workspace/wfa/`.
Run Center reads bundled strategies and WFA wrappers directly from `backtester/contracts/strategy/examples/`. Use workspace folders for custom configurations.

## Safety Boundary

lo2cin4bt is for local research, education, and software operation only.
Agents must not place trades, move funds, enable live trading, change broker or
exchange accounts, or present results as investment advice.

## Evidence Rules

- Inspect actual config JSON, normalized snapshots, artifacts, tests, and
  payload JSON before making claims.
- Treat older artifacts that lack current validation fields as stale.
- Open fills require explicit open market data. Never say the engine silently
  uses close prices as open prices.
- Unsupported strategy logic must be reported as
  `unsupported_needs_new_building_block` until code, tests, and documentation
  exist.

## Current Runtime Map

See the [runtime checkpoints](../../skills/lo2cin4bt/references/runtime-architecture.md#current-runtime-checkpoints) and [payload map](../../skills/lo2cin4bt/references/payload-contract-map.md) for the 11 built-in strategies and 11 WFA wrappers, native account admission, archived instrument rules, frozen WFA submission, native benchmark, and result selector.
