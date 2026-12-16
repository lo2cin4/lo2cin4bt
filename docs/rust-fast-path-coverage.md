# Native Rust coverage · 原生 Rust 覆蓋範圍

In v2.5.1 the engine and desktop gateway are 100% pure Rust. The
[Windows x64 ZIP](INSTALL.md#windows-portable-zip-path-a) includes the
compiled TypeScript/React UI. The app runs without Python or Node.js.
Unsupported requests return an error.

v2.5.1 的引擎與桌面閘道均以純 Rust 實作。Windows x64 免安裝版內含編譯好的 TypeScript 與 React 介面，毋須安裝 Python 或 Node.js。無法執行的要求會直接回報錯誤。

## Desktop and engine

| Surface | Native support in v2.5.1 |
| --- | --- |
| [Desktop gateway](../desktop/src-tauri/src/gateway.rs) | Local HTTP API, capability discovery, job scheduling and result reads. |
| [Bundled catalogue](../backtester/contracts/strategy/examples/) | Run Center reads 11 `strategy_run` examples and 11 `wfa_run` wrappers. Each run requires access to its declared data sources. |
| [Backtest](../rust/lo2cin4bt_core/src/desktop_runner/backtest.rs) | Single runs and parameter matrices share signal, ranking, allocation, calendar, accounting, validation, metric and chart logic. |
| [WFA](../rust/lo2cin4bt_core/src/desktop_runner/wfa.rs) | Grid selection in training windows with paired out-of-sample testing, or fixed-rule rolling validation. |
| [Compositions](../desktop/src-tauri/src/scheduler/composition.rs) and [selected replay](../rust/lo2cin4bt_core/src/desktop_runner/selected_replay.rs) | Combine compatible saved candidates or replay an eligible summary from its sealed inputs. |
| [Benchmark Catalog](../desktop/src-tauri/src/benchmark_catalog.rs) | Native catalogue queries and [certified import](../desktop/src-tauri/src/benchmark_catalog/import.rs). |
| [AI Copilot](../desktop/src-tauri/src/copilot.rs) | Bring your own key, discover models from the selected endpoint and save keys locally with Windows DPAPI encryption. |
| [Screenshots](../desktop/src-tauri/src/screenshots/) | Rust controls Edge over CDP, with Chrome fallback and `LO2CIN4BT_BROWSER_EXE` override. |

## Composable strategy building blocks

**Run Center → Strategy building blocks** and the AI Copilot tool
`lo2cin4bt_strategy_capabilities` use the same Rust catalog as
`GET /api/app/run-center/strategy-capabilities`. Search the
[79 registered operations](../app/contracts/generated/op-registry-v1.json)
and related capabilities, then put each fragment in its designated
`strategy_run` section. Check the complete strategy in the custom editor or
with `lo2cin4bt_validate_config`. The [native preflight](../rust/lo2cin4bt_core/src/preflight/)
checks the account, workflow, timing and permitted use of each operation.
Execution also checks the data and its availability.

Use five stages to describe a strategy. The [technical mapping](../skills/lo2cin4bt/references/strategy-config-fields.md#five-stages-of-strategy-building-blocks)
connects each stage to config fields and the registry's `block_kind` values.
Keep the original JSON and operation names. The prefixes are for authoring
reports only.

| Stage | ID pattern | Examples and limits |
| --- | --- | --- |
| Data 數據積木 | `BLK-DATA-*` | [`panel_pit.v1`](backtest-config-and-contracts.md#point-in-time-panels-and-historical-universe-constituents) checks revision timing and Historical Universe Constituents from supplied data. The [B3 calendar](backtest-config-and-contracts.md#b3-regular-cash-equities) covers regular equity sessions for 2016–2026 in `America/Sao_Paulo` under `XBSP`. |
| Factors 因子積木 | `BLK-FAC-*` | [Stateful entry and exit](backtest-config-and-contracts.md#single-asset-cash-signals-at-the-next-open) can use completed weekly signals on daily sessions and count holding time from the actual fill. On [daily portfolio weights](backtest-config-and-contracts.md#daily-portfolio-weight-accounts), `FirstBreakout` observes a reference close or named formula and `FixedExpiry` schedules entry and exit. |
| Risk 風控積木 | `BLK-RISK-*` | Check short permission, exposure limits and the action on a drawdown breach under [`risk`](../skills/lo2cin4bt/references/strategy-config-fields.md#risk-gates). Confirm that the selected account and workflow admit the rule. |
| Position sizing 倉位積木 | `BLK-SIZE-*` | [Daily cross-sectional portfolios](backtest-config-and-contracts.md#scheduled-cross-sectional-portfolios) support two-sided ranks, reference-subset breakpoints, overlapping rankings, market-cap and score weights, capped inverse volatility, long-only Ledoit–Wolf maximum-Sharpe sizing and forced quarter-start rebalancing. Check the sizing audit for fallback or cap adjustments. |
| Backtesting 回測積木 | `BLK-BT-*` | [Overlapping directional tranches](backtest-config-and-contracts.md#independent-event-lots) use a daily stock margin account. [Liquidity price impact and partial rebalancing](backtest-config-and-contracts.md#liquidity-costs-and-gradual-rebalancing) use prior completed trading sessions and actual holdings respectively. A compatible ACT/360 yield proxy supplies synthetic prices. |

For a confirmed gap, report `unsupported_needs_new_building_block` with
`missing_drawer` (prefix without `-*`), `missing_block_id` (proposed ID with
that prefix) and the missing behavior. Follow the [unsupported example](../skills/lo2cin4bt/references/strategy-authoring-template.md#safe-unsupported-flow)
and stop before writing a runnable config. Saved-result diagnostics such as
the correlation matrix cannot be used as strategy operations.

The optional [`strategy_blocks` v1 graph](../rust/lo2cin4bt_core/src/strategy_compiler/blocks.rs)
accepts only `bar.close`, `indicator.sma`, `indicator.volatility`,
`crosses_above` and `crosses_below`. Use the normal `computed_fields` and
`signals` sections for formula-based rules. A graph cannot coexist with those
sections in the same config.

「執行中心 → 策略積木」與 AI Copilot 共用同一份目錄。依照積木指定的欄位組合設定後，先檢查完整策略。進出場、橫截面選股、資金配置、基本面資料、事件分批持倉、流動性衝擊與部分再平衡各有適用條件。交易所日曆只提供交易時段，歷史成分股與當時已知的基本面資料須由使用者提供。

## Strategy Correlation Matrix

Combine at least two compatible saved candidates in **Strategy Allocation**.
Rust computes [daily correlations and diversification diagnostics](../rust/lo2cin4bt_core/src/composition/README.md#策略相關性矩陣)
from aligned UTC observations. The heatmap compares Pearson and Spearman
return correlations and Pearson drawdown correlations. A dash marks an
undefined value, including a constant series or too few observations.
The diversification ratio uses target weights. Effective strategy count
measures weight concentration. Joint loss and joint drawdown frequencies
use aligned valuation intervals, which can differ from daily samples.

在「策略資金組合」選擇至少兩個相容的已儲存策略，執行後可查看「策略相關性矩陣」。每日回報與回撤按 UTC 對齊，樣本不足或變異數為零時顯示「—」。分散比率使用目標權重，有效策略數反映權重集中程度。同時虧損與同時回撤的比例則按共同估值區間計算。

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

舊版統計分析、指標外掛、Optuna 與穩健分群 WFA 已退役。請明確選擇網格搜尋或固定規則滾動驗證。每份自訂設定仍須符合執行條件。

See [runtime flow](runtime-flow.md) and [release checks](QUALITY_GATES.md).
