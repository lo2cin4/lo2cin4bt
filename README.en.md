# lo2cin4bt

[繁體中文](README.md) · [Download for Windows x64 (v2.4.0, portable)](https://github.com/lo2cin4/lo2cin4bt/releases/download/v2.4.0/lo2cin4bt-v2.4.0-windows-x64.zip) · [Changelog](docs/CHANGELOG.md)

![lo2cin4bt backtesting platform](assets/readme/lo2cin4btneon.jpg)

## What is lo2cin4bt?

**Would buying QQQ when a short moving average crosses above a longer one have beaten simply holding QQQ?**

lo2cin4bt is a desktop backtesting platform by lo2cin4. Its Rust engine runs on your computer. Use historical prices to simulate trades, check returns after costs, and see how far your portfolio fell from its peak. Then compare the results with buying and holding the same asset.

You can try the built-in strategies without writing code. To test your own idea, describe your trading rules in plain language and ask AI to help prepare the backtest.

https://github.com/user-attachments/assets/c11c05e6-5cdc-4204-9908-48a0e44e5689

## Run your first backtest with QQQ

The example needs internet access to fetch daily prices from Yahoo Finance. You can run it without a brokerage account or an AI key. The portable app supports **Windows 10 and 11 on x64**. A macOS version is not yet available.

1. **Open the app.** [Download the Windows ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v2.4.0/lo2cin4bt-v2.4.0-windows-x64.zip), right-click it and choose **Extract All**. Open the extracted folder and double-click **`lo2cin4bt.exe`** at the top level. Keep the other files in place.
2. **Run the example.** In **Run Center → Built-in**, select **QQQ | Daily SMA Cross | yfinance** and click **Run Backtest Batch**.
3. **View the results.** When the run finishes, click **Open Metrics**, select your QQQ run and open **Parameter Matrix** to compare 20 moving average pairs.

<details>
<summary>Where do I select the example? See Run Center</summary>

![Built-in examples and the run button in Run Center](assets/readme/en/02-run-center-first-run.png)

</details>

> **Can't find the app?** GitHub's **Code → Download ZIP** contains only source code. Get `lo2cin4bt-v2.4.0-windows-x64.zip` from the [release page](https://github.com/lo2cin4/lo2cin4bt/releases/tag/v2.4.0).

## Read the results

Start with the **20-day and 120-day** pair. The strategy buys QQQ when the average closing price over the last 20 trading days crosses above the 120-day average. It sells when the shorter average crosses back below.

Now compare that with **30 days and 120 days**. How did changing just the shorter average affect trade frequency and returns?

| Question | What to check |
| --- | --- |
| Did the strategy beat holding QQQ? | Compare the strategy and buy-and-hold curves in the backtest details. Look for periods when the two diverged. |
| How far did the portfolio fall from its peak? | Check maximum drawdown. For example, a drop from $100,000 to $80,000 is a 20% drawdown. |
| Did a shorter average lead to more trading? | Compare trade counts and total costs, then inspect individual trades. |
| Did only one pair perform well? | Check nearby pairs in the parameter matrix. Then try walk-forward analysis (WFA) to select parameters on earlier data and test them on a later period. |

![Backtest details comparing the strategy with a buy-and-hold benchmark](assets/readme/en/04-backtest-detail.png)

## Try your own idea with AI

Press **`Ctrl+L`** to open AI Copilot. Under **API Key**, choose a provider and enter a key if required. Select a model and test the connection. Try this prompt:

> Help me backtest a moving average strategy on daily BTCUSDT prices. Buy when the 20-day average crosses above the 120-day average and sell when it crosses below. Before preparing the settings, ask me about the date range, starting capital, fees and slippage.

Backtests run locally. AI requests go to the service you select. Keep passwords, API keys and private data out of your messages.

## What else can you try?

- **Explore other strategies.** The app includes 11 backtest examples and 11 walk-forward examples covering crypto, stocks and ETFs. Try rotating between sector ETFs each month or rebalancing a portfolio once a year.
- **Combine strategies.** In **Strategy Allocation**, select two saved strategies and assign half your capital to each. Compare the combined return and maximum drawdown with each strategy on its own.
- **Use your own data.** Put CSV or Parquet files in `workspace/datasets/`. You can also use Yahoo Finance, Binance or Coinbase. For Futu or Interactive Brokers data, start Futu OpenD, TWS or IB Gateway and check your market data permissions.

<details>
<summary>See Strategy Allocation</summary>

![Strategy weights and historical portfolio performance](assets/readme/en/06-compositions.png)

</details>

## Guides and community

[Installation and first run](docs/INSTALL.md) · [Custom backtests](docs/backtest-config-and-contracts.md) · [Troubleshooting](Troubleshooting.md) · [All documentation](docs/README.md)

Ask questions or share your research on [Telegram](https://t.me/lo2cin4group) or [Discord](https://discord.gg/sSnZuq3DNu).

lo2cin4bt is for research only and does not place orders. Historical results do not predict future performance or constitute investment advice. The [CC BY-NC 4.0 license](LICENSE) permits noncommercial use only.
