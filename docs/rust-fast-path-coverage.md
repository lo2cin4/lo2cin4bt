# Rust Fast Path Coverage

This inventory covers the v2.4.0 Rust/Tauri desktop, including native
execution and publication from the Windows x64 portable bundle.

## Covered Now

| Desktop surface | Native Rust coverage |
| --- | --- |
| Public HTTP API | 71 / 71 routes (100%) have native gateway coverage for supported requests. |
| Bundled `strategy_run` examples | 11 / 11 execute and publish entirely in Rust, including Parameter Matrix examples. |
| Bundled `wfa_run` wrappers | 11 / 11 execute and publish entirely in Rust, including grid search and fixed-rule rolling validation. |
| Saved results | Compositions, selected-candidate replay for eligible results, and Backtest, Parameter Matrix, WFA, and Composition reads. |
| Benchmarks | Benchmark Catalog and certified import. |
| AI Copilot | BYOK, live model discovery, and local Windows DPAPI key encryption. |
| One-click report screenshots | Rust drives Microsoft Edge over Chrome DevTools Protocol (CDP), with Chrome available when Edge is absent. Capture uses zero Python, Node.js, or Playwright. |

The [bundled catalogue](../backtester/contracts/strategy/examples/) covers
Yahoo Finance US ETFs and stocks and the cross-market KOSPI-to-SNDK strategy,
Binance `BTCUSDT` perpetuals, and Coinbase `BTC-USD` cash. Each bundled
strategy has a corresponding WFA wrapper.

## Shared Engine Coverage

| Strategy family | Shared Rust execution |
| --- | --- |
| Single-asset signals and calendar events | Signal precomputation, calendar triggers, and timeline accounting. |
| Multi-asset ranking, rotation, spreads, and overlays | Eligibility, ranking, target weights, and shared timeline accounting as specified by the config. |
| Fixed allocation | Scheduled target weights, fills, costs, and accounting. |

Supported runs use the same engine contract from execution through result
validation, metrics, and chart projection. See [Runtime Flow](runtime-flow.md).

## Optional Python Workflows

The desktop launches with zero Python child processes. The optional worker
starts on demand for requests that need Python, including these workflows.

- Futu OpenD and IBKR broker market-data SDK adapters.
- Custom Python indicator plugins in `indicators/extensions/*.py`.
- Running the `StatAnalyser` statistical workflow. Supported saved summaries
  can be read natively.
- Custom WFA configurations that use Optuna or robust clustering.

Python CLI, MCP, and developer tests use the optional source environment.
Custom configs and older result artifacts are subject to capability and
artifact admission checks. See the [optional Python setup](INSTALL.md#optional-python-and-browser-app-path-b).
