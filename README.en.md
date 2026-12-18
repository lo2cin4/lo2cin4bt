<p align="center">
  <img src="assets/readme/lo2cin4btneon.jpg" alt="lo2cin4bt" width="360">
</p>

> Use lo2cin4bt to study a BTCUSDT daily moving average crossover. Check the data source, account and costs first, then compare drawdowns across different pairs of moving averages.

https://github.com/user-attachments/assets/c11c05e6-5cdc-4204-9908-48a0e44e5689

[Download the portable Windows x64 ZIP · v3.0.0](https://github.com/lo2cin4/lo2cin4bt/releases/download/v3.0.0/lo2cin4bt-v3.0.0-windows-x64.zip) · [Quick start](#quick-start) · [繁體中文](README.md)

# lo2cin4bt

**AI-assisted quantitative research and backtesting**

lo2cin4bt runs backtests locally with a Rust engine. Describe a trading strategy to AI, compare parameters on your desktop, test the strategy on later data and combine strategies into a portfolio.

**The v3.0.0 research engine and desktop gateway are 100% pure Rust.** The Windows x64 and macOS ZIPs include the compiled React interface. Neither Python nor Node.js is required.

## Factor & ML Research

Open **Factor & ML Research** in the sidebar and choose BTC 24/7 or US ETFs (QQQ, SPY, TLT, GLD). Both one-click demos run offline on synthetic data so you can explore the workflow.

- **Check the data and factors.** The point-in-time (PIT) pipeline uses revisions available at each decision. The Factor Store seals `factor_table.v1` as ZSTD-compressed Parquet. Use IC, ICIR, quantile returns and clustering to assess predictive association, stability and overlap.
- **Compare predictions.** Fit GBDT, Ridge or Lasso and optionally add Logistic or binary GBDT for Meta-Labeling. The core provides Purged K-fold and CPCV diagnostics. Desktop studies train forward in time and report out-of-sample development and one-shot holdout results separately.
- **Review the evidence.** Compare MDI, MDA and SFI feature importance with PSR, DSR, PBO and FDR diagnostics. Open a saved study to inspect its `alpha_signal.v1` signal and continuous cash-weight backtest after costs. Press **Ctrl+L** to ask AI Copilot about the results.

Paste your own `ResearchRequest` JSON on the same page. The [research guide](docs/ai/AI_MANUAL_SKILL.md#factor--ml-research) explains paths, holdout limits and how to interpret the metrics.

## Composable strategy building blocks

**Run Center → Strategy building blocks** and AI Copilot share a searchable catalog of 96 entries, including 81 operations. Copy JSON fragments into a custom strategy and check that the data, account and fill timing work together before running a backtest.

- **Stateful entry and exit** — Set a target fraction of equity and count minimum holding time from the entry fill. Test entry rules when flat and exit rules when invested. Use completed weekly signals with daily fills or extend a holding period without adding to the position.
- **Cross-sectional selection and sizing** — Select both tails of a ranking or combine two rankings. Size positions by market cap, score, capped inverse volatility or a maximum-Sharpe portfolio using Ledoit–Wolf covariance estimation.
- **Fundamentals and calendars** — Supply point-in-time fundamentals and Historical Universe Constituents with `panel_pit.v1`. Use the `XBSP` exchange calendar for Brazilian B3 equities.
- **Fills and costs** — Model overlapping long or short event tranches, estimate the price impact of limited liquidity or close part of the gap to target weights each month.

See [strategy settings and compatibility](docs/backtest-config-and-contracts.md) or try [a formula breakout with fixed expiry](docs/backtest-config-and-contracts.md#formula-breakout-with-fixed-expiry).

## Research strategies with AI

### Use your existing IDE subscription

If your IDE's AI assistant can read and edit project files, you can use your existing subscription to develop strategies without setting up an API key in lo2cin4bt.

Extract the entire ZIP. In your IDE, choose **Open Folder** and select the folder containing `AGENTS.md` and `lo2cin4bt` (`lo2cin4bt.exe` on Windows).

Ask your assistant to read `AGENTS.md` and the AI manual at `docs/ai/AI_MANUAL_SKILL.md`, check the extracted files and launch the app. Four bundled skills guide it through the research workflow, strategy design, backtesting and performance analysis.

**Example prompt · QQQ moving average crossover**

> Read AGENTS.md first. Create a new configuration based on the built-in QQQ daily moving average crossover example. Use 20, 30, 40 and 50 days for the short average and 120, 150, 180, 210 and 240 days for the long average. Test all 20 pairs using the original fees and slippage. Compare returns and maximum drawdown against buying and holding QQQ.

If your assistant can run local commands, it can run backtests and walk-forward analysis directly without opening the desktop app. You can also have it save the strategy in `workspace/runs/` and select it in **Run Center**.

### Use AI Copilot in the desktop app

Press **`Ctrl+L`**, choose a provider and model, and enter an API key if required. Ask Copilot to help interpret your results. Your provider's API usage terms apply separately from your IDE subscription. Keep passwords and keys out of chat.

## Features

### Backtesting and performance analysis

Simulate trades with fees and slippage. Compare the strategy's equity curve with a buy-and-hold benchmark, inspect annualized returns, Sharpe ratio and maximum drawdown, and review individual trades.

![Backtest results and buy-and-hold benchmark](assets/readme/en/04-backtest-detail.png)

### Parameter Matrix

Test many parameter combinations in one run. In this QQQ example, columns show the long moving average in days and rows show the short one. Each cell is a pair, colored by its Sharpe ratio.

![Sharpe ratio heatmap for 20 QQQ moving average pairs in the Traditional Chinese interface](assets/readme/parameter-matrix.png)

### Walk-forward analysis (WFA)

Select parameters on one period of historical data and test them on the next, unseen period. Repeat across successive windows to see how the strategy performs under different market conditions.

![Five QQQ walk-forward windows with training periods in gray and test periods in gold](assets/readme/en/07-wfa-dashboard.png)

### Strategy Allocation

Combine saved strategies, assign portfolio weights and choose when to rebalance. Compare the portfolio's risk and return with each strategy on its own.

The v2.5.1 [periodic comparison command](docs/ai/AI_MANUAL_SKILL.md#periodic-rebalancing-with-a-matched-cash-control) replaces selected strategies with zero-interest cash in a control portfolio. Both portfolios use the same target weights and exchange closes, quarterly, yearly or on specified dates. Cash transfers are fee-exempt.

#### Strategy Correlation Matrix

Combine at least two compatible strategies, then switch between **three interactive heatmaps** in the result. Hover over a cell to see both strategy names and their correlation.

| Heatmap | What it measures |
| --- | --- |
| **Daily Return Pearson** | The strength and direction of the linear relationship between daily returns |
| **Daily Return Spearman** | How similarly the strategies rank the same days from lowest to highest return |
| **Daily Drawdown co-movement** | Whether drawdowns deepen and recover together, measured by Pearson correlation of daily drawdown levels |

The **pairwise summary** shows the overlapping sample count (daily returns shared by all strategies) and the minimum, maximum and average correlation across valid pairs. It always uses daily return Pearson correlations, whichever heatmap you select.

- **Diversification Ratio** `(Σ w_i σ_i) / σ_p` is the weighted average of the strategies’ daily volatilities divided by the portfolio’s daily volatility at fixed target weights.
- **Effective Number of Strategies** `1 / Σ w_i^2` measures how concentrated the target weights are. Four strategies at 25% each give a count of 4. More concentrated weights give a lower count.

![Strategy Correlation Matrix heatmap showing pairwise Pearson correlations of simulated daily returns for QQQ, SPY and TLT moving-average strategies, with the sample count, diversification ratio and effective strategy count](assets/readme/en/06-compositions.png)

## Market data

| Source | Coverage |
| --- | --- |
| <img src="assets/readme/logos/yfinance.svg" height="20" alt="Yahoo Finance"> Yahoo Finance | Stocks and ETFs |
| <img src="assets/readme/logos/binance.svg" height="20" alt="Binance"> Binance | Crypto spot and perpetual futures |
| <img src="assets/readme/logos/coinbase.svg" height="20" alt="Coinbase"> Coinbase | Crypto spot |
| <img src="assets/readme/logos/futu-display.svg" height="20" alt="Futu"> Futu | Hong Kong and US market data via Futu OpenD |
| <img src="assets/readme/logos/ibkr-icon.png" height="20" alt="Interactive Brokers"> Interactive Brokers | Historical data via TWS or IB Gateway |
| <img src="assets/readme/logos/files.svg" height="20" alt="Local files"> Local files | CSV and Parquet |

Futu and Interactive Brokers connections are read-only and require the appropriate market data permissions.

For Yahoo daily stocks, [`historical_cutoff`](docs/backtest-config-and-contracts.md#pin-a-yahoo-daily-stock-cutoff) pins the date through which the engine checks prices and corporate actions. The snapshot records the scoring end, cutoff, retrieval time and source hashes separately. It documents the response retrieved today and cannot establish what Yahoo published on the historical date.

With [`data.sealed_bundle_reuse`](docs/backtest-config-and-contracts.md#reuse-sealed-market-data-offline), Desktop and the `--research` CLI can reuse previously sealed MDBv3 market data bundles 100% offline after checking them for tampering.

## Quick start

**macOS** · Download the [arm64 ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v3.0.0/lo2cin4bt-v3.0.0-macos-arm64.zip) for Apple Silicon (M1, M2, M3, M4 and later) or the [x64 ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v3.0.0/lo2cin4bt-v3.0.0-macos-x64.zip) for Intel. [Check SHA-256](docs/INSTALL.md#macos-portable-zip-path-a), extract the entire ZIP into a new folder and double-click **`Start lo2cin4bt.command`**.

If Gatekeeper blocks the first launch, confirm you trust the download. Right-click the launcher and choose **Open**, or select **Open Anyway** in **System Settings → Privacy & Security**. You can also run `xattr -cr .` inside the newly extracted app folder only. This clears all extended attributes recursively.

**Windows 10 or 11 on x64** · No installation required

1. [Download the Windows ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v3.0.0/lo2cin4bt-v3.0.0-windows-x64.zip), right-click it and choose **Extract All**.
2. Open the extracted folder and double-click **`lo2cin4bt.exe`** at the top level. Keep the other files in place.

**First backtest** · In **Run Center → Built-in**, select **QQQ | Daily SMA Cross | yfinance** and click **Run Backtest Batch**. When it finishes, click **Open Metrics**.

The app includes 11 backtest examples and 11 walk-forward examples. The QQQ example needs internet access to Yahoo Finance. You can run it without a brokerage account or an AI key.

[App overview](assets/readme/en/01-overview.png) · [Run Center](assets/readme/en/02-run-center-first-run.png) · [Metrics Overview](assets/readme/en/03-metrics-overview.png) · [Trades and rebalances](assets/readme/en/05-trades-or-rebalances.png)

## Guides and community

[Installation](docs/INSTALL.md) · [Custom strategies](docs/backtest-config-and-contracts.md) · [Troubleshooting](Troubleshooting.md) · [Documentation](docs/README.md) · [Changelog](docs/CHANGELOG.md)

[Telegram](https://t.me/lo2cin4group) · [Discord](https://discord.gg/sSnZuq3DNu)

## License and disclaimer

lo2cin4bt is licensed for noncommercial use under [CC BY-NC 4.0](LICENSE). The platform is for research only and does not place live orders. Historical results do not predict future performance or constitute investment advice.
