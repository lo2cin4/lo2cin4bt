<p align="center">
  <img src="assets/readme/lo2cin4btneon.jpg" alt="lo2cin4bt" width="360">
</p>

https://github.com/user-attachments/assets/c11c05e6-5cdc-4204-9908-48a0e44e5689

[Download Windows x64 · v2.4.0](https://github.com/lo2cin4/lo2cin4bt/releases/download/v2.4.0/lo2cin4bt-v2.4.0-windows-x64.zip) · [Quick start](#quick-start) · [繁體中文](README.md)

# lo2cin4bt

**AI-assisted quantitative research and backtesting**

lo2cin4bt runs backtests locally with a Rust engine. Describe a trading strategy to AI, compare parameters on your desktop, test the strategy on later data and combine strategies into a portfolio.

## Research strategies with AI

### Use your existing IDE subscription

If your IDE's AI assistant can read and edit project files, you can use your existing subscription to develop strategies without setting up an API key in lo2cin4bt.

In your IDE, choose **Clone Repository** and paste `https://github.com/lo2cin4/lo2cin4bt.git`. Open the project and ask your assistant to read [AGENTS.md](AGENTS.md) and [SKILL.md](skills/lo2cin4bt/SKILL.md) first.

`AGENTS.md` tells the assistant where to save strategies and find results. The project includes dedicated skills for [strategy design](skills/lo2cin4bt-strategy-builder/SKILL.md), [running backtests](skills/lo2cin4bt-backtesting/SKILL.md) and [performance analysis](skills/lo2cin4bt-performance-analysis/SKILL.md).

**Example prompt · QQQ moving average crossover**

> Create a new configuration based on the built-in QQQ daily moving average crossover example. Use 20, 30, 40 and 50 days for the short average and 120, 150, 180, 210 and 240 days for the long average. Test all 20 pairs using the original fees and slippage. Compare returns and maximum drawdown against buying and holding QQQ.

If your assistant can run local commands, follow the [build guide](docs/INSTALL.md#building-from-source-path-b) to run backtests directly from the IDE. If you use the portable app, save the new strategy file in `workspace/runs/` under the folder containing `lo2cin4bt.exe`, then select it in **Run Center**.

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

*These five windows illustrate the training and test periods. The example does not establish that the strategy passed validation.*

### Strategy Allocation

Combine saved strategies, assign portfolio weights and choose when to rebalance. Compare the portfolio's risk and return with each strategy on its own.

![Strategy weights and portfolio performance](assets/readme/en/06-compositions.png)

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

## Quick start

**Windows 10 or 11 on x64** · No installation required · No macOS build yet

1. [Download the Windows ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v2.4.0/lo2cin4bt-v2.4.0-windows-x64.zip), right-click it and choose **Extract All**.
2. Open the extracted folder and double-click **`lo2cin4bt.exe`** at the top level. Keep the other files in place.
3. In **Run Center → Built-in**, select **QQQ | Daily SMA Cross | yfinance** and click **Run Backtest Batch**. When it finishes, click **Open Metrics**.

The app includes 11 backtest examples and 11 walk-forward examples. The QQQ example needs internet access to Yahoo Finance. You can run it without a brokerage account or an AI key.

## Guides and community

[Installation](docs/INSTALL.md) · [Custom strategies](docs/backtest-config-and-contracts.md) · [Troubleshooting](Troubleshooting.md) · [Documentation](docs/README.md) · [Changelog](docs/CHANGELOG.md)

[Telegram](https://t.me/lo2cin4group) · [Discord](https://discord.gg/sSnZuq3DNu)

## License and disclaimer

lo2cin4bt is licensed for noncommercial use under [CC BY-NC 4.0](LICENSE). The platform is for research only and does not place live orders. Historical results do not predict future performance or constitute investment advice.
