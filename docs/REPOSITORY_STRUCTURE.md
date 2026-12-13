# Repository structure · 程式庫結構

The v2.4.0 checkout contains Rust source, the TypeScript/React frontend,
contracts, fixtures, documentation and build tools. It tracks zero Python
source files. This map covers the tracked tree. Local outputs and build
caches vary by machine.

以下為版本控制中的主要目錄。免安裝版只包含執行所需的成品及資源。個人設定、回測結果與建置快取另行保存。

```text
.github/workflows/ci.yml             Rust and frontend checks
.cargo/config.toml                   Default external target directory
rust-toolchain.toml                  Rust 1.96.0
rust/lo2cin4bt_core/
  src/bin/engine_service_cli.rs      Native engine entry point
  src/strategy_compiler/             Config and formula normalization
  src/formula_indicator.rs           Formula parser and evaluator
  src/desktop_runner/                Ingress, backtests, WFA, replay, publication
  src/engine_runtime/                Simulation and accounting
  tests/                             Rust integration tests
desktop/
  splash/                            Tauri startup view
  src-tauri/src/                     Rust gateway, scheduler and result readers
  src-tauri/examples/verify_portable/ Clean-extraction verification
plotter/web/                         React, TypeScript, Vite, tests and e2e
app/contracts/                       App payload schemas and examples
backtester/contracts/                Strategy and execution contracts
  strategy/examples/                 11 strategies and 11 WFA wrappers
dataloader/contracts/                Archived Binance instrument specifications
runtime_contracts/                   Calendar registry
workspace/indicators/custom/         Tracked formula example
tests/                               Fixtures, Rust oracle and Node tests
verification/                        Reference datasets and benchmark thresholds
scripts/                             Packaging, verification and capture tools
docs/                                Guides and reference material
agents/                              Assistant role documentation
skills/                              Project operating guides
assets/readme/                       Reviewed images and provider logos
```

## Source and packaged files

- [Desktop](../desktop/src-tauri/src/main.rs) serves the built
  [frontend](../plotter/web/) on loopback. It opens the UI in WebView2.
  [Browser discovery and CDP](../desktop/src-tauri/src/screenshots/)
  handle one-click screenshots.
- The [Rust engine](../rust/lo2cin4bt_core/src/bin/engine_service_cli.rs)
  runs beside `lo2cin4bt.exe`. [Native ingress](../rust/lo2cin4bt_core/src/desktop_runner/market_data_ingress/)
  includes Futu OpenD and IBKR adapters. [Formulas](../rust/lo2cin4bt_core/src/formula_indicator.rs)
  can reference [dual_threshold.json](../workspace/indicators/custom/dual_threshold.json).
- Each Rust crate has its own `Cargo.toml` and `Cargo.lock`. The frontend uses
  `plotter/web/package.json` and `plotter/web/package-lock.json`.
  See [source setup](INSTALL.md#building-from-source-path-b).
- [Run Center](../desktop/src-tauri/src/scheduler.rs) schedules the
  [bundled examples](../backtester/contracts/strategy/examples/) and custom runs.
  The native core owns [metrics](../rust/lo2cin4bt_core/src/metrics.rs) and
  [walk-forward analysis](../rust/lo2cin4bt_core/src/desktop_runner/wfa.rs).
  The legacy statistical analyser was retired in v2.4.0.
  The legacy extension manifest in the workspace is metadata. The active
  custom indicator format is a JSON formula.
- [Build](../scripts/build_windows_portable.ps1) and
  [verification](../scripts/verify_windows_portable.ps1) are PowerShell tools.
  [The Node capture utility](../scripts/capture_screenshot_bundle.mjs) is for
  development. See [scripts](../scripts/README.md) and [CI](../.github/workflows/ci.yml).

## Local files · 本機檔案

Run Center reads the [catalogue](../backtester/contracts/strategy/examples/)
directly. Keep custom configs in `workspace/runs/` and `workspace/wfa/`,
private data in `workspace/datasets/` and personal formulas in
`workspace/indicators/custom/`. The packager includes tracked formula JSON.

執行中心直接讀取內建範例。請將自訂設定與資料保留在工作區。封裝會納入 Git 追蹤的公式 JSON，請勿加入私人資料。

Keep `outputs/`, `logs/`, `records/`, `plotter/web/dist/`,
`plotter/web/node_modules/` and generated verification evidence out of Git.
The packager uses `../.cache/rust-target/`, `../.cache/tauri-target/` and
`../.cache/release/` outside the checkout. The verifier creates a fresh
`../.cache/e2e-*/` folder for each run.
