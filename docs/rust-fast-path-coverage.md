# Native Rust coverage · 原生 Rust 覆蓋範圍

In v2.4.0 the engine and desktop gateway are 100% Rust. TypeScript and React
provide the UI. The repository has zero tracked Python files. There is no
Python runtime, worker or fallback. Unsupported requests return an error.

v2.4.0 的引擎與桌面閘道均以純 Rust 實作，前端使用 TypeScript 與 React。程式庫不含 Python 原始檔。無法執行的要求會直接回報錯誤。

## Desktop and engine

| Surface | Native support in v2.4.0 |
| --- | --- |
| [Desktop gateway](../desktop/src-tauri/src/gateway.rs) | 71/71 public HTTP API routes for supported requests, including local job scheduling and result reads. |
| [Bundled catalogue](../backtester/contracts/strategy/examples/) | 11/11 `strategy_run` examples and 11/11 `wfa_run` wrappers execute and publish in Rust. |
| [Backtest](../rust/lo2cin4bt_core/src/desktop_runner/backtest.rs) | Single runs and parameter matrices share signal, ranking, allocation, calendar, accounting, validation, metric and chart logic. |
| [WFA](../rust/lo2cin4bt_core/src/desktop_runner/wfa.rs) | Grid selection in training windows with paired out-of-sample testing, or fixed-rule rolling validation. |
| [Compositions](../desktop/src-tauri/src/scheduler/composition.rs) and [selected replay](../rust/lo2cin4bt_core/src/desktop_runner/selected_replay.rs) | Combine compatible saved candidates or replay an eligible summary from its sealed inputs. |
| [Benchmark Catalog](../desktop/src-tauri/src/benchmark_catalog.rs) | Native catalogue queries and [certified import](../desktop/src-tauri/src/benchmark_catalog/import.rs). |
| [AI Copilot](../desktop/src-tauri/src/copilot.rs) | Bring your own key, discover models from the selected endpoint and save keys locally with Windows DPAPI encryption. |
| [Screenshots](../desktop/src-tauri/src/screenshots/) | Rust controls Edge over CDP, with Chrome fallback and `LO2CIN4BT_BROWSER_EXE` override. |

## Market data

[Native ingress](../rust/lo2cin4bt_core/src/desktop_runner/market_data_ingress.rs)
accepts CSV, Parquet, Yahoo Finance (`yfinance`), Binance, Coinbase and two
read-only TCP adapters. The broker connections need a running local gateway
and the required data permissions. No broker SDK is needed.

- [Futu OpenD](../rust/lo2cin4bt_core/src/desktop_runner/market_data_ingress/futu.rs)
  uses a 44-byte little-endian header, a SHA-1 body checksum and Protobuf
  messages for `InitConnect` and `Qot_RequestHistoryKL`.
- [IBKR TWS / IB Gateway](../rust/lo2cin4bt_core/src/desktop_runner/market_data_ingress/ibkr.rs)
  negotiates `v100..176`, sends `START_API` and requests historical bars with
  `REQ_HISTORICAL_DATA`.

券商連線僅供讀取歷史行情。請先確認本機閘道、連接埠及資料權限，詳見[疑難排解](../Troubleshooting.md#broker-connections)。

## Formula Indicator DSL

The [compiler](../rust/lo2cin4bt_core/src/strategy_compiler/formula.rs)
resolves an inline `expression` or a named `definition` in a `computed_fields`
entry of `type` `formula`. For example, `"definition": "dual_threshold"` reads
[dual_threshold.json](../workspace/indicators/custom/dual_threshold.json).
The compiler records the expression and numeric parameters as
`indicator.formula`. Candidate bindings override defaults during a sweep.

The [Rust evaluator](../rust/lo2cin4bt_core/src/formula_indicator.rs)
combines arithmetic, comparisons and logical operators with functions such as
`sma`, `ema`, `wma`, `rsi`, `atr`, `std`, `zscore`, `roc`, `mom`, `rolling_max`,
`rolling_min`, `rolling_sum`, `shift`, `cross_above`, `cross_below` and `if`.
For example, `if(close > sma(close, 20), atr(14), 0)` combines a trend test
with a volatility measure. Keep trading decisions in the strategy rules.

公式可直接寫在計算欄位，或引用 `workspace/indicators/custom/*.json`。編譯時會檢查參數和視窗，執行時由 Rust 計算。詳見[兩種寫法與常見錯誤](../Troubleshooting.md#formula-indicators)。

## Migration limits

Legacy `StatAnalyser`, custom Python indicator plugins, Optuna and
robust-clustering WFA have been retired. A Rust statistical analyser is planned
for a future release. Express supported indicators as formulas and choose a
supported WFA workflow explicitly. An unsupported optimizer cannot silently
switch to a grid search.

舊版統計分析、指標外掛、Optuna 與穩健分群 WFA 已退役。請明確選擇網格搜尋或固定規則滾動驗證。內建範例全部通過，個別自訂設定仍須符合執行條件。

See [runtime flow](runtime-flow.md) and [release checks](QUALITY_GATES.md).
