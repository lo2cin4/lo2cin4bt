# Runtime Flow

The v2.4.0 desktop uses a Rust/Tauri gateway and a shared Rust engine. The
Windows x64 portable bundle executes and publishes all 11 bundled strategies
and all 11 bundled WFA wrappers with zero Python processes. The same Rust core
performs simulation, risk, validation, metrics, and chart projection for the
source-based browser app.

## Desktop Startup

```mermaid
flowchart TD
  A["Double-click lo2cin4bt.exe"] --> B["locate_repo_root() resolves the portable bundle"]
  B --> C["Start the in-process Rust gateway and serve the bundled frontend"]
  C --> D["Prewarm the sibling engine_service_cli.exe"]
  C --> E["Open the Tauri window in WebView2"]
  C --> F["Keep the Python worker idle at startup"]
  C --> G["One-click screenshots use Rust and Edge CDP, with Chrome fallback"]
  F --> H["A request requires Python"]
  H --> I["Start the optional worker from the source environment"]
```

[Desktop startup](../desktop/src-tauri/src/main.rs) checks a valid
`LO2CIN4BT_REPO_ROOT` override first. By default, `locate_repo_root()` looks
for `plotter/web/dist/index.html` alongside the executable before searching
parent directories. The gateway binds to loopback, using port `2424` by
default. The scheduler prewarms the compiler through the sibling Rust
executable while the desktop opens the frontend.

The [worker supervisor](../desktop/src-tauri/src/worker.rs) starts Python
on demand when a request requires it. A full source environment is needed for
Futu OpenD or IBKR, custom Python indicators, `StatAnalyser`, and custom Optuna
or robust-clustering WFA. One-click report capture follows the
[native screenshot path](../desktop/src-tauri/src/screenshots/) and uses zero
Python, Node.js, or Playwright. WebView2 renders the desktop, while the
screenshot capture uses the installed Edge or Chrome browser.

## Saved strategy composition

In `/compositions`, select compatible committed candidates, allocate weights,
review and submit. The existing queue verifies sources and publishes a separate
saved result that can be reopened with its curve and metrics. Initial-only
weights drift after allocation; periodic rebalancing is a separate option.
The result starts at 100 as an unconverted research index. It is not a shared
cash account, a simulation of joint fills or a 1,000,000-unit account. This does
not change the account or whole-share policy of an underlying stock backtest.
An accepted example does not establish that all current configs have passed.

For periodic inter-strategy rebalancing, `rebalance_fee_bps` is one user-entered
total rate for commission plus estimated slippage. For example, 0.10% commission
plus 0.05% estimated slippage is entered as 0.15% (15 bps). The rate applies
once to the sum of absolute purchases and redemptions. Zero does not trigger an
automatic estimate. Source NAV already includes source costs; attribution
reports them without debiting them again. Initial-only allocation has no outer
rebalance cost, and the model assumes no opening or terminal allocation cost.
Saved scalar values do not provide a historical commission/slippage breakdown.

## Run Center Run Button Flow

```mermaid
flowchart TD
  A["User clicks Run in Run Center"] --> B["Resolve selected strategy_run or wfa_run config"]
  B --> C["Validate and normalize the config at the Rust gateway"]
  C --> D["Create app job record and stage tracker"]
  D --> E["Load and align market data through native ingress"]
  E --> F["Compile NormalizedStrategyPlan and EngineRequest"]
  F --> G["Execute through the persistent Rust engine service"]
  G --> H["Produce CanonicalResultBundle"]
  H --> I["Run mandatory Rust result validation"]
  I --> J["Produce Rust metrics and PlotBundle"]
  J --> K["Freeze managed artifacts, manifests, and shared chart-series indexes"]
  K --> L["Update latest run registries and frontend payload indexes"]
```

## Ten Steps

1. The app receives a run request from Run Center.
2. The gateway resolves the config file from `workspace/runs`,
   `workspace/wfa`, or the bundled catalogue.
3. The config is validated and normalized into the current `strategy_run` or
   `wfa_run` contract.
4. A job record is created so the UI can show progress stages.
5. Native market-data ingress loads and aligns the input for the admitted
   example and prepares it for the engine.
6. Strategy semantics are compiled into `NormalizedStrategyPlan` and
   `EngineRequest`; profiles describe authoring shape, not engine selection.
7. The persistent Rust engine service executes supported operations, signals,
   target weights, fills, holdings, costs, risk actions, and equity accounting.
8. Every candidate returns a `CanonicalResultBundle` and must pass the Rust
   result validator before downstream use.
9. Rust metricstracker and plot projection produce canonical metrics and
   `PlotBundle`. Native publication saves the app-managed result and its
   manifests and indexes.
10. Registry-first frontend payload indexes expose Metrics Overview,
    Backtests, Parameter Matrix, WFA, and related views without recomputing
    result truth in the UI.

## Supported Shapes Inside One Engine

| Strategy shape | Shared-engine implementation |
| --- | --- |
| Single-asset signal with next-open execution | Signal and indicator operations are precomputed in Rust, followed by sequential Rust simulation and accounting. |
| Monthly Nth-weekday same-session event | Rust calendar trigger and same-session simulation. |
| Multi-asset reset timer | Rust signal, timeline actions, timed restore, and sequential portfolio accounting. |
| Calendar baseline/event overlay | Rust calendar trigger, target-weight actions, and sequential portfolio accounting. |
| Multi-asset daily rank / top-N selection | Rust feature calculation, eligibility, ranking, allocation, and sequential accounting. |
| Fixed allocation rebalance | Rust schedule, target weights, fills, costs, and accounting. |
| Parameter Matrix / WFA | The control plane expands candidates or windows, while every candidate still enters the same EngineRequest service and result contract. |

Grouped batch kernels reduce repeated work for compatible candidates, but they
are internal optimizations. They are not public strategy-family paths.

## Loader Boundary

The desktop sends bundled examples through the core's
[native market-data ingress](../rust/lo2cin4bt_core/src/desktop_runner/market_data_ingress.rs).
The Python browser app and worker use
[the Python market-data loader](../dataloader/market_data_loader.py).
Single-asset strategies use one-symbol `strategy_run` configs.

## Rust Boundary

The desktop and Python source environments use a process boundary with the
same Rust core.

- In the desktop app, the Rust gateway owns admission, scheduling,
  publication, and native result reads for supported requests. The desktop
  scope is summarized in [Rust Fast Path Coverage](rust-fast-path-coverage.md).
- The source-based browser app starts with `main.py`. Its
  [Python AppRuntimeService](../app/runtime/runtime.py) handles config
  discovery, job stages, data loading, artifacts, registries, and lineage.
- Rust owns supported indicators and computed fields, signals, calendar
  triggers, ranking, target weights, sequential simulation/accounting, risk
  actions, canonical result validation, metrics, and PlotBundle projection.
- On the Python path, `runtime_transport/rust_core_bridge.py` manages the
  repo-pinned persistent `engine_service_cli` process and exchanges
  JSON- and Parquet-backed contracts with it.
- `runtime_transport/engine_service_client.py` owns only process lifecycle,
  readiness, request deadlines, cancellation, and bounded stderr capture.
- `runtime_contracts/` owns provider authority and timeframe contracts without
  importing the loader, backtester, metrics, or app layers. Product packages
  may depend on these neutral contracts, never the reverse.
- Rust classifies every request into exactly one executable route before any
  backtest work. Ambiguous route markers fail closed; there is no priority
  fallback between strategy implementations.

## App-Managed Output Boundary

The browser pages are registry-first. Metrics Overview, Backtests,
Parameter Matrix, and WFA read app-managed runs from `outputs/app/latest_runs.json`,
`outputs/app/run_registry/`, artifact manifests, snapshots, and chart payloads.

Backtest, metrics, portfolio, and statistical artifacts are written under the
owning run in `outputs/app/run_snapshots/<run_id>/managed_artifacts/`. Repeated
chart series are stored once as content-addressed objects and referenced by
small payload indexes. Standalone tools must receive an explicit caller-owned
output directory; they must not recreate module-specific folders under
`outputs/`. WFA and rolling-validation artifacts are registered under the same
app-managed run boundary.
