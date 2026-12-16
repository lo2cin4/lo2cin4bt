# Runtime flow · 執行流程

Both the v3.0.0 portable ZIP and a source build run the same Rust/Tauri
gateway and Rust engine. The TypeScript/React interface runs in WebView2.
No Python worker or Python fallback exists.

免安裝版與原始碼建置版共用純 Rust 桌面閘道和回測引擎。桌面視窗以 WebView2 顯示介面。需要截圖時，閘道另行啟動 Edge 或 Chrome。

## Desktop startup and execution

```mermaid
flowchart TD
  A["lo2cin4bt.exe · Rust/Tauri gateway"] --> B["WebView2 · React UI on loopback"]
  A --> C["Sibling engine_service_cli.exe · Rust"]
  B --> D["Run Center · strategy_run or wfa_run"]
  D --> E["Rust scheduler · validate and queue"]
  E --> C
  C --> F["Native market data · Yahoo Finance, Binance, Coinbase, CSV, Parquet"]
  C --> G["Native read-only TCP · Futu OpenD, IBKR TWS or IB Gateway"]
  F --> H["Validate and seal market data"]
  G --> H
  H --> I["Computed fields and Formula Indicator DSL"]
  I --> J["Signals, weights, fills, costs and accounts"]
  J --> K["Validate results, compute metrics and publish"]
  K --> L["Gateway reads saved results for React"]
  L --> M["On request · Rust screenshot capture over Edge CDP or Chrome"]
```

[Startup](../desktop/src-tauri/src/main.rs) checks `LO2CIN4BT_REPO_ROOT`,
then looks for `plotter/web/dist/index.html` beside the executable before
searching parent directories. The gateway binds to loopback, normally
`127.0.0.1:2424`. The scheduler prewarms the
[engine service](../desktop/src-tauri/src/strategy_compiler.rs) while the
desktop opens. In the ZIP, keep both executables together.

[AI Copilot](../desktop/src-tauri/src/copilot.rs) queries the selected model
provider and protects saved keys with DPAPI on Windows. For a requested
[report capture](../desktop/src-tauri/src/screenshots/), Rust drives an
installed browser via CDP. `LO2CIN4BT_BROWSER_EXE` takes precedence over
normal browser discovery. The [standalone development utility](../scripts/README.md#standalone-capture-helper)
is separate from this flow.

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

For two or more compatible sources, open the
[Strategy Correlation Matrix](rust-fast-path-coverage.md#strategy-correlation-matrix)
in the saved result. The engine computes daily correlations and diversification
diagnostics from aligned source histories. Older results can lack this matrix.

## Run Center

1. The [catalogue](../desktop/src-tauri/src/catalog.rs) reads the 11 strategies
   and 11 WFA wrappers from [bundled examples](../backtester/contracts/strategy/examples/).
   Custom files belong directly in `workspace/runs/` and `workspace/wfa/`.
2. The [scheduler](../desktop/src-tauri/src/scheduler.rs) checks the submitted
   config and queues the job. WFA references its strategy by `strategy_run_path`.
   The [Rust compiler](../rust/lo2cin4bt_core/src/strategy_compiler/) resolves
   formula definitions and checks parameters before simulation.
3. [Market-data ingress](../rust/lo2cin4bt_core/src/desktop_runner/market_data_ingress.rs)
   loads the declared provider or file. The core validates timing, sessions,
   eligibility and coverage, then seals the accepted inputs. Broker connections
   are read-only and require a local gateway and data permissions.
4. The engine evaluates [formulas](../rust/lo2cin4bt_core/src/formula_indicator.rs)
   over the execution or decision OHLCV frame. It precomputes signals and
   targets, then processes fills, holdings, costs, risk and accounts in time order.
5. Every candidate must pass Rust result validation. The native publisher
   saves the applicable result bundle, metrics, charts and run evidence.
   The [read services](../desktop/src-tauri/src/read_side/) return verified
   data for the selected run and candidate.

執行中心直接讀取內建範例及工作區設定。Rust 先檢查設定與公式參數，再載入並封存行情，計算指標與訊號，按時間順序模擬成交和記帳。結果通過驗證後才會發布，使用者可從「績效總覽」選取候選結果。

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

## Native research services

- [WFA](../desktop/src-tauri/src/scheduler/wfa.rs) uses rolling or anchored grid
  windows for parameter search. Selection uses training data, then the frozen
  choice is tested out of sample. Fixed-rule rolling validation does no ranking.
- [Selected replay](../desktop/src-tauri/src/scheduler/replay.rs) uses saved
  inputs to reconstruct full detail for an eligible summary candidate.
- [Benchmark Catalog and certified import](../desktop/src-tauri/src/benchmark_catalog.rs)
  use the gateway. A market-price reference and an independently verified
  account benchmark answer different questions.

詳見[原生功能、資料來源及公式指標](rust-fast-path-coverage.md)。

## Admission and capability discovery

Run Center preflight, Copilot validation, queue admission and native execution
share the desktop compiler decision. New runs require an explicit native cash,
margin, perpetual or supported portfolio weight contract. Opening an existing
file never grants permission to submit a historical account. Historical reads
cannot authorize execution. The portable verifier runs its synthetic historical
fixtures under explicit compatibility verification, scoped to the verifier's
workspace and exact strategy bytes. An edit invalidates that scope.

`GET /api/app/run-center/strategy-capabilities` and the Copilot tool
`lo2cin4bt_strategy_capabilities` return `strategy_capabilities.v1` from
the engine. **Run Center → Strategy building blocks** exposes the same
[catalog](rust-fast-path-coverage.md#composable-strategy-building-blocks).
Search it for supported inputs, strategy settings and output diagnostics.
Copilot can request an individual block by `id` and use
`lo2cin4bt_validate_config` on the complete strategy. Preflight checks the
requested route, account and required evidence before acquisition. Concrete
candidates and their sealed inputs still undergo execution checks.

## App-Managed Output Boundary

The desktop pages use the run registry. Metrics Overview, Backtests,
Parameter Matrix, and WFA read app-managed runs from
`outputs/app/run_registry/`, artifact manifests, snapshots, and chart payloads.

Run snapshots live under `outputs/app/run_snapshots/<run_id>/`, including
`managed_artifacts/` where applicable. Repeated
chart series are stored once as content-addressed objects and referenced by
small payload indexes. Standalone tools must receive an explicit caller-owned
output directory; they must not recreate module-specific folders under
`outputs/`. WFA and rolling-validation artifacts are registered under the same
app-managed run boundary.
