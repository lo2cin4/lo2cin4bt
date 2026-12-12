# 🚀 lo2cin4bt

[繁體中文](README.md)

![version v2.4.0](https://img.shields.io/badge/version-v2.4.0-blue)

![lo2cin4bt neon platform preview](assets/readme/lo2cin4btneon.jpg)

**v2.4.0 zero-install Windows x64 desktop app.** Download `lo2cin4bt-v2.4.0-windows-x64.zip`, extract it, and double-click `lo2cin4bt.exe`. [Three-step quick start](#-three-step-quick-start)

## 🧭 What Is lo2cin4bt

lo2cin4bt is a quantitative strategy backtesting framework built by lo2cin4 using AI. Describe a strategy to AI, then create a local backtest and inspect the results.

The v2.4.0 engine and desktop gateway are 100% Rust. The interface uses TypeScript and React. The repository contains no Python source files. You can build and run the app without Python. Use Run Center to try the built-in examples or run your own configs and data. See the [changelog](docs/CHANGELOG.md#240).

lo2cin4bt does not provide investment advice.

[![A 30-second tour of lo2cin4bt, from describing a strategy with AI to reviewing backtests and combining strategies](assets/readme/lo2cin4bt-v2.4.0.webp)](https://raw.githubusercontent.com/lo2cin4/lo2cin4bt/main/assets/readme/lo2cin4bt-v2.4.0.mp4)

[▶ Watch the 30-second demo with sound (Traditional Chinese, 1080p)](https://raw.githubusercontent.com/lo2cin4/lo2cin4bt/main/assets/readme/lo2cin4bt-v2.4.0.mp4)

## ✨ Why Choose lo2cin4bt

- **Open source**: users can inspect how the framework handles data, signals, and backtest results.
- **Runs locally**: data and strategy research stay on your own machine.
- **Beginner-friendly workflow**: describe the idea to AI, let it create workspace files, then review the result in the desktop app.
- **Backtesting and visualization together**: single backtests, parameter matrices, WFA, and result pages are part of one local workflow.
- **One shared Rust execution route**: one Rust engine vectorizes indicator, signal, and target-weight precomputation, then performs fills, holdings, costs, risk, and equity accounting in time order. These are internal stages of one engine, not separate backtest routes. Rust also computes the performance metrics.
- **Flexible data and assets**: local files and market-data sources can be used when their format and availability are clearly defined.
- **AI with clear boundaries**: AI creates docs and configs that match user requirements and code constraints; it does not invent engine behavior.
- **Traceable results**: each result should trace back to its config, data source, cost, slippage, benchmark, and generated artifacts.
- **Configurable performance assumptions**: strategy configs can set annualization days and risk-free rate, so Sharpe, CAGR, and related metrics do not rely only on fixed defaults.
- **Practical safety checks**: workspace checks, config validation, fixed-example regression tests, frontend/backend display checks, and quant review help catch common mistakes.

Configs can opt into a buy-and-hold benchmark account; some bundled examples explicitly enable it. After the primary result, the app attempts to create a configured supported benchmark. Recovery for saved results requires sufficient sealed sources and does not rerun the primary strategy. A market-price reference is separate from an account benchmark. See [benchmark configuration](docs/backtest-config-and-contracts.md#native-benchmark-account-opt-in).

Strategy composition uses saved strategy NAVs to study allocations. The page selects compatible saved strategies, allocates weights, submits the job, and reopens its saved result and curve. Initial-only weights drift after allocation. Its starting value of 100 is an unconverted research index, not a shared-cash or jointly executed account; each underlying stock backtest retains its own capital and whole-share policy.

## ⚡ Three-Step Quick Start

1. Download `lo2cin4bt-v2.4.0-windows-x64.zip` from [GitHub Releases](https://github.com/lo2cin4/lo2cin4bt/releases). The 26.10 MiB ZIP extracts to 153 files totaling 65.16 MiB.
2. Extract the entire ZIP to a writable folder. Keep `engine_service_cli.exe` beside the launcher and **double-click `lo2cin4bt.exe`**.
3. Open Run Center, select the QQQ Daily SMA Cross example from **Built-in**, and click **Run Backtest Batch**.

The ZIP contains no Python or Node.js runtime. You need no developer tools to run it. The desktop window uses the Windows WebView2 Runtime. One-click report screenshots use Rust to drive Microsoft Edge through the Chrome DevTools Protocol (CDP), with Chrome available when Edge is missing. Set `LO2CIN4BT_BROWSER_EXE` to [choose a browser](Troubleshooting.md#one-click-screenshots).

## ✅ What Beginners Should Be Able To Do

- Start lo2cin4bt successfully.
- Try the 11 built-in strategy examples and 11 built-in WFA examples in Run Center.
- Review results, charts, metrics, holdings, and trade records.
- Press `Ctrl+L` to open AI Copilot and discover available models, or ask an AI assistant to help interpret a saved result.

## 🛡️ What Beginners Should Not Need Or Encounter

- You should not need to edit core code outside `workspace/` for normal use.
- AI agents should not create a strategy with obvious look-ahead bias without warning you.
- Unsupported strategy logic should not be disguised as a runnable config.
- The software should not guide you into real orders, live trading, fund movement, or broker account setting changes.
- Built-in backtests require no API key or broker password. For AI Copilot, enter your provider key in its API settings.

## 📁 Beginner-Safe Workspace

When researching strategies, treat `workspace/` as the safe working area. Local input data, runnable strategy configs, WFA configs, custom indicators, and AI notes should start there.

- Data files: `workspace/datasets/`
- Runnable backtest configs: `workspace/runs/`
- WFA configs: `workspace/wfa/`
- External data contracts: `workspace/features/`
- Formula indicators in `workspace/indicators/custom/`, including [dual_threshold.json](workspace/indicators/custom/dual_threshold.json)
- AI notes or review records: `workspace/reports/agents/`

Run Center reads built-ins directly. Give each custom `wfa_run` an explicit `strategy_run_path` relative to the project root. In `computed_fields` you can write an inline expression or reference a reusable JSON definition. See [formula syntax](Troubleshooting.md#formula-indicators).

If a strategy uses external data, such as IPO dates, earnings releases, index membership, sentiment data, or your own CSV files, AI must state when that data would have been known in real life. This prevents the backtest from accidentally looking into the future. For example, data published after the market close cannot be used for a same-day market-open trade. These data contracts usually live in `workspace/features/` and should pass the workspace checks. Data marked as revised history is research/demo data or requires further review; it is not proof of point-in-time, bias-free availability.

## 🔄 Local Backtest Flow

1. In Run Center, select a built-in `strategy_run` or `wfa_run` example or a custom config from your workspace.
2. Start the backtest, Parameter Matrix, or Walk-Forward Analysis (WFA) and follow its progress in Run Center.
3. Open Metrics Overview when the run finishes. Use Backtests, Parameter Matrix, or WFA to inspect the selected result.

To use an AI assistant for config checks or result interpretation, see [AI Assistant Setup](docs/INSTALL.md#ai-assistant-setup).

## 🧰 Install

- **Windows x64 desktop**. Extract the ZIP and double-click `lo2cin4bt.exe` as shown above.
- **Build from source** on Windows x64 with Rust 1.96.0, MSVC, Node.js 24 and npm. Follow the [source build](docs/INSTALL.md#building-from-source-path-b) and [packaging and verification steps](scripts/README.md).

For launch, screenshot, or AI Copilot setup issues, see [Troubleshooting](Troubleshooting.md).

## ⚙️ Pure Rust Core and Desktop Gateway

- **Native execution and publication**. The Rust/Tauri desktop gateway provides native coverage for 71 / 71 (100%) public HTTP API routes for supported workflows. All 11 / 11 bundled strategies and 11 / 11 bundled WFA wrappers execute and publish end to end in Rust. The examples cover Yahoo Finance US ETFs and stocks, the KOSPI-to-SNDK cross-market strategy, Binance `BTCUSDT` perpetuals, and Coinbase `BTC-USD` cash.
- **Results and reports**. The Rust desktop handles Compositions, selected-candidate replay, Benchmark Catalog and certified import, and Backtest, Parameter Matrix, WFA, and Composition result reads. Rust also validates results, computes performance metrics, and prepares chart data.
- **Desktop shell and AI Copilot**. The frameless dark window has a clickable lo2cin4bt menu. `Ctrl+B` toggles the left navigation and `Ctrl+L` toggles the right AI Copilot panel. Pages reset to the top on navigation, and all 76 built-in example notes are available in Traditional Chinese. AI Copilot supports bring-your-own-key (BYOK) and live model discovery for OpenAI, Anthropic, Google Gemini, OpenRouter, DeepSeek, Ollama, and custom OpenAI-compatible endpoints. Saved keys are encrypted locally on Windows with DPAPI.
- **Native market data and formulas**. Rust connects directly to Futu OpenD and IBKR TWS or IB Gateway over TCP for read-only historical data. Combine functions such as `sma`, `rsi` and `cross_above` in a formula without installing plugins.

The [release checks](docs/CHANGELOG.md#240) recorded 1,733 passing tests and a clean-directory verification with 10 Edge PNGs.

See [Rust coverage](docs/rust-fast-path-coverage.md) and [Runtime Flow](docs/runtime-flow.md).

## 📈 QQQ Daily SMA Cross Demo

Run Center reads built-in strategies directly from `backtester/contracts/strategy/examples/`. Save custom settings under `workspace/runs/`.

This example uses daily QQQ data. It enters when the short moving average crosses above the long moving average and exits when it crosses below. Beginner-safe assumptions include:

- Short MA from `20` to `50` in steps of `10`
- Long MA from `120` to `240` in steps of `30`; the built-in config selects `20` combinations
- Workflow: Parameter Matrix
- Cost and slippage explicitly declared in `fill_model`
- No live trading

## ⚖️ Fixed Allocation Demo

```text
backtester/contracts/strategy/examples/strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json
```

Select this example under Built-in in Run Center.

## 🖥️ Platform Screenshots And Walkthrough

### 🏠 Overview

![lo2cin4bt overview](assets/readme/en/01-overview.png)

### ▶️ Run Center

![lo2cin4bt run center](assets/readme/en/02-run-center-first-run.png)

### 📈 Backtest Detail And Benchmark Comparison

![lo2cin4bt backtest detail and benchmark comparison](assets/readme/en/04-backtest-detail.png)

### 🧺 Strategy Allocation

![lo2cin4bt strategy allocation](assets/readme/en/06-compositions.png)

## 🧩 Supported Strategies and Research Workflows

The repository includes 11 selectable built-in backtest examples and 11 corresponding WFA configurations. They are not eleven separate engine routes. Each example combines reusable strategy building blocks and runs through the same Rust core.

| Public example | Strategy capability demonstrated |
| --- | --- |
| QQQ Daily SMA Cross | Single-asset signals and timing |
| BTCUSDT 1-Minute SMA Matrix | 110 SMA parameter combinations for a USDT-settled perpetual contract |
| BTCUSDT 1-Minute Drop/Hold Matrix | 1% drop and a 1- or 20-bar hold, two candidates, with a WFA config |
| KOSPI→SNDK Cross-Market Direction | Source-market timing, official sessions, no carry, and same-day signed targets |
| Coinbase BTC-USD Monthly Nth Weekday Event | Calendar and trading-session events |
| QQQ, TLT, GLD Monthly Hedge Overlay | Multi-leg events and hedge allocation |
| SPY, QQQ Monthly Pair Spread | Pair and relative-value trading |
| VOO, QQQ, IWM, GLD Selection Timing | Multi-asset filtering, ranking, and top-N selection |
| US Sector ETF Monthly 12-1 Rotation | Cross-sectional long-short ranking and momentum rotation |
| VOO, GLD Momentum and SMA Filter | Multi-asset rotation and regime filtering |
| VTI, AVUV, VXUS, SGOL, DBMF Annual Allocation | Fixed weights and scheduled rebalancing |

Parameter Matrix, Walk-Forward Analysis (WFA), and rolling validation are research workflows that can be applied to strategies; they are not separate strategy families. Custom computed fields and formula indicators add new strategy capabilities.

### 🧱 Reusable Strategy Building Blocks

AI translates a strategy idea into data sources, computed fields, signals, asset filters and rankings, allocation, rebalancing, fill modeling, trading costs, risk controls, and parameter domains within one strategy config. The Rust core currently provides 31 reusable computed-field operations:

| Building-block group | Example capabilities |
| --- | --- |
| Indicators | SMA, EMA, momentum, calendar return, volatility, RSI, MACD, ATR, Bollinger Bands, rolling z-score, rolling percentile |
| Math | Add, subtract, multiply, divide, negate, absolute value, clip |
| Data transforms | Lag, fill missing values, conditional selection |
| Rolling windows | Minimum, maximum, sum, median, correlation |
| Cross-sectional comparison | Rank, percentile, z-score, winsorize |

See the [computed-field building-block reference](skills/lo2cin4bt/references/computed-field-building-blocks.md) for canonical operation names, parameters, and composition examples.

If a strategy needs behavior the engine does not support yet, AI should stop and explain the missing capability instead of using synthetic price series or filename inference to pretend support exists.

## 🗄️ Connected Data Sources

| Logo | Source | Data | Status | Entry / Notes |
| --- | --- | --- | --- | --- |
| <img src="assets/readme/logos/yfinance.svg" alt="Yahoo Finance" height="26"> | `yfinance` | ETF, stocks, beginner examples | Available | No account required for market data. |
| <img src="assets/readme/logos/binance.svg" alt="Binance" height="26"> | `binance` | Crypto spot and perpetual klines / OHLCV, such as BTCUSDT | Available | No account is required for market data. |
| <img src="assets/readme/logos/coinbase.svg" alt="Coinbase" height="26"> | `coinbase` | Coinbase product format, such as `BTC-USD` | Available | No account required for market data. |
| <img src="assets/readme/logos/files.svg" alt="Local files" height="26"> | Local files | CSV, Parquet, research datasets | Available | Put private datasets under `workspace/datasets/`. |
| <img src="assets/readme/logos/futu-display.svg" alt="FUTU" height="26"> | `futu` | Advanced HK / US market data | Native Rust | Run Futu OpenD and check its port and market-data permissions. |
| <img src="assets/readme/logos/ibkr-icon.png" alt="IBKR" height="30"> | `ibkr` | Historical market data | Native Rust | Run TWS or IB Gateway and check the API port and market-data permissions. |

lo2cin4bt currently does not support order placement.

Broker or exchange accounts, when used, are for read-only market data only.

## 🛠️ Development Status

lo2cin4bt aims to keep strategy ideas inside a documented, checkable research workflow instead of letting AI create one-off scripts that cannot be reviewed. The current development focus is user-facing research capability:

- Improve the saved-strategy composition performance view.
- Clearer teaching and display around per-strategy annualization days and risk-free-rate assumptions.
- Stronger parameter-matrix, WFA, and stress-test workflows.
- Clearer ways to share strategy configs and completed result bundles.
- Easier workspace flows for custom data, custom indicators, and custom strategies.

## 🎯 Future Goals

- Maintain Golden regression coverage across all 11 built-in example strategies, and continue checking WFA, Rust metrics, and plot payloads.
- Raise core module coverage.
- Improve first-time installation and startup checks.
- Simplify custom indicator onboarding.
- Keep frontend display aligned with backend payload truth.
- Add more QuantReview-approved strategy building blocks.

## 📚 Docs

This repository maintains the backtest engine, application, and technical references for agents. Human tutorials will be maintained separately on the website.

- [Docs index](docs/README.md)
- [Install](docs/INSTALL.md)
- [Runtime Flow](docs/runtime-flow.md)
- [Bilingual changelog](docs/CHANGELOG.md)
- [Backtest Testing](docs/BACKTEST_TESTING.md)
- [Quality Gates](docs/QUALITY_GATES.md)
- [Repository Structure](docs/REPOSITORY_STRUCTURE.md)
- [Strategy Building Blocks](backtester/contracts/ops/README.md)
- [Security Policy](SECURITY.md)
- [Contributing](docs/CONTRIBUTING.md)
- [Troubleshooting](Troubleshooting.md)

## 🤖 AI Docs

- [`skills/lo2cin4bt/SKILL.md`](skills/lo2cin4bt/SKILL.md)
- [`docs/ai/AI_MANUAL_SKILL.md`](docs/ai/AI_MANUAL_SKILL.md)
- [`skills/lo2cin4bt/agents/openai.yaml`](skills/lo2cin4bt/agents/openai.yaml)

## 📄 License

This project uses the Creative Commons Attribution-NonCommercial 4.0 International (CC BY-NC 4.0) license and does not permit commercial use. See [`LICENSE`](LICENSE) for the full terms. Backtest results are research evidence only, not investment advice or performance promises.

## 💬 Contact / Business

For collaboration, teaching, research workflow design, or business inquiries, contact lo2cin4 through [Telegram](https://t.me/lo2cin4group) or [Discord](https://discord.gg/sSnZuq3DNu).
