# lo2cin4bt AI Manual Skill

> Canonical repo-local Codex skill: `skills/lo2cin4bt/SKILL.md`.
> Use that skill first, then load only the required files under
> `skills/lo2cin4bt/references/`.

For a task, follow the named entrypoints and load relevant references rather
than scanning generated outputs, caches or unrelated private workspace data.
The current 2.3.0 repository version is a draft, not a release claim.

Saved strategy composition is a separate research-index workflow: select
compatible committed candidates, allocate, confirm, run and reopen the saved
result. Initial-only weights drift. The index starts at 100 and does not model
a shared cash account or joint fills; underlying backtest account policies are
unchanged. A checked example does not certify every default config.

## Current Public Contracts

User-facing runnable configs use:

- `strategy_run` for backtests, parameter matrices, rolling validation, and
  strategy examples.
- `wfa_run` for walk-forward analysis configs that reference an explicit
  `strategy_run_path`.

Teach only these current public schema names. Do not introduce version-suffixed
schema names in beginner or public-facing material.

## Strategy Building Blocks

For strategy creation, load
`skills/lo2cin4bt/references/strategy-authoring-template.md` before
writing a runnable config. The AI must first decide whether current Strategy
Building Blocks cover the idea. If they do not, report
`unsupported_needs_new_building_block` and stop before producing a runnable
config.

When the strategy is supported, the AI must apply
`skills/lo2cin4bt/references/strategy-identity-and-summary.md`. It writes the
short human strategy concept into `platform.display_label`, encodes all actual
behavior in structured executable fields, and previews both the result selector
and Strategy Logic panel from the config before calling it runnable. Completed
run pages deterministically read the saved strategy snapshot; they do not ask
AI to reinterpret the user's original sentence.

## Current Execution Model

New strategy timing should be explained as:

```text
Strategy Config DSL
-> schema + Strategy Building Block support validation
-> normalized Machine IR and EngineRequest
-> persistent shared Rust engine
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
6. Python remains the orchestration, config/schema validation, data-loading, and
   app-service layer. It is not a fallback strategy or metrics calculator.

## Time And Data Contract

- Runnable configs express timestamp and bar semantics through typed
  `data.bar_time` plus execution/decision stream bindings. Do not teach the
  retired flat `frequency`, `interval`, or `timezone` fields. The optional
  `data.calendar`, `data.asset_calendars`, and `data.calendar_overrides`
  control how `indicator.calendar_return` recognizes the final month's
  last trading day. Execution sessions continue to use `data.bar_time`. For matrix
  execution, `admission_budget_seconds` is an informational estimate. On the
  cash matrix route, an explicitly configured `rust_timeout_seconds` sets a
  deadline for each engine request; without it, that overall deadline is absent.
  Manual cancel, idle-heartbeat/stall fail-closed detection, crash recovery, and
  bounded logs and retention remain required. Run Center shows elapsed time,
  stage, latest progress/heartbeat, and estimate/budget when available, with
  neutral copy such as “運行較久但仍正常”.
- Direct daily input remains daily input. A declared higher-timeframe decision
  stream is derived by the shared Rust runtime from the execution stream; it is
  not a second Python aggregation route.
- `yfinance` supports daily requests only. Intraday provider requests must
  match the declared Binance, Coinbase, FUTU, or IBKR capabilities. FUTU and
  IBKR still require a working user gateway and data permission.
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
On the supported sealed-v3 as-of route, Python ordinary and matrix consumers
validate and retain `effective_scoring_context.v1`; WFA validates the supported
IS comparison set and selected OOS result separately. This is not full
strategy-family or end-to-end UI support. WFA rejects mixed supported and legacy
comparison sets and supported sets that would split across batches; cash WFA
as-of effective context is not supported. Missing score-grid observations and
`projection_admission.strict_coverage_status = unverified_expectations` remain
unverified. Unknown publication expectations cannot be upgraded to strict
certification or rejected only because they are unknown.

Teach the boundary explicitly:

- Supported production integration is subprocess/CLI based through
  `runtime_transport/rust_core_bridge.py`.
- Do not describe the current runtime as a PyO3 or maturin extension wheel.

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
- Metricstracker core math and result validation are Rust-backed. Python must
  not be described as a canonical strategy or performance fallback.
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

## Python Dependency Route

Use `uv sync --locked` for installation and
`uv run --locked --exact ...` for Python commands. Do not teach pip,
requirements-file, Poetry, direct virtual-environment activation, or unlocked
fallback routes.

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
