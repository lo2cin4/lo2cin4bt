# lo2cin4bt

[English](README.en.md) · [下載 Windows x64 免安裝版（v2.4.0）](https://github.com/lo2cin4/lo2cin4bt/releases/download/v2.4.0/lo2cin4bt-v2.4.0-windows-x64.zip) · [更新紀錄](docs/CHANGELOG.md)

![lo2cin4bt 量化回測平台](assets/readme/lo2cin4btneon.jpg)

## 甚麼是 lo2cin4bt

**如果跟着均線訊號買賣 QQQ，過去的回報會比一直持有好嗎？**

lo2cin4bt 是由 lo2cin4 開發的本機量化回測平台，回測引擎以 Rust 編寫。你可以用歷史數據模擬買賣，看看扣除交易成本後賺蝕多少、期間最大跌幅有多深，再跟買入並持有的表現比較。

不用寫程式也能試跑內置策略。想測試自己的想法，可以用日常語言向 AI 描述買賣規則，請它協助整理回測設定。

https://github.com/user-attachments/assets/c11c05e6-5cdc-4204-9908-48a0e44e5689

## 第一次回測，試跑 QQQ 均線策略

這個範例會連線到 Yahoo Finance 讀取日線數據，毋須券商帳戶或 AI 金鑰。目前免安裝版支援 **Windows 10／11 x64**，暫未提供 macOS 版。

1. **下載及開啟**　[下載 Windows 版 ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v2.4.0/lo2cin4bt-v2.4.0-windows-x64.zip)，按右鍵選「全部解壓縮」。開啟解壓後的資料夾，雙擊第一層的 **`lo2cin4bt.exe`**。請保留同一資料夾內的其他檔案。
2. **執行範例**　在「執行中心」選「內置」，勾選 **QQQ | Daily SMA Cross | yfinance**，按「執行回測批次」。
3. **查看結果**　完成後按「開啟策略表現」，選取剛才的 QQQ 回測，再打開「參數矩陣」比較 20 組均線設定。

<details>
<summary>找不到範例？查看執行中心畫面</summary>

![執行中心的內置範例及執行按鈕](assets/readme/zh-Hant/02-run-center-first-run.png)

</details>

> **找不到執行檔？** GitHub 的「Code → Download ZIP」只有原始碼。請下載 [發佈頁](https://github.com/lo2cin4/lo2cin4bt/releases/tag/v2.4.0) 的 `lo2cin4bt-v2.4.0-windows-x64.zip`。

## 怎樣看這 20 組結果？

以 **20 天和 120 天** 這組設定為例，當最近 20 個交易日的平均收市價升穿 120 天平均收市價，策略就買入 QQQ，跌穿時則賣出。

再看 **30 天和 120 天** 這組。只改短期均線的日數，買賣次數和回報有甚麼變化？

| 想知道甚麼？ | 在結果中看甚麼？ |
| --- | --- |
| 跟一直持有 QQQ 相比，哪個表現較好？ | 在回測詳情比較策略與買入持有的資金曲線，留意兩者在哪段時間拉開差距。 |
| 從高位最多跌了多少？ | 查看「最大回撤」。例如資金從 10 萬元跌至 8 萬元，這段回撤就是 20%。 |
| 改用較短的均線，會否買賣得更頻密？ | 比較交易次數和總成本，再打開交易紀錄查看每次買賣。 |
| 只有某一組設定特別好嗎？ | 在參數矩陣查看相鄰幾組的結果。再用前向分析（WFA），先以較早的數據選參數，再用後一段數據測試。 |

![回測詳情中的資金曲線及買入持有比較](assets/readme/zh-Hant/04-backtest-detail.png)

## 用 AI 試自己的策略

按 **`Ctrl+L`** 開啟 AI Copilot，在「API 金鑰」選擇供應商，按需要填入金鑰，再選擇模型並測試連線。連線成功後，可以複製這段話試試。

> 我想用 BTCUSDT 日線測試雙均線策略。20 天均線升穿 120 天均線時買入，跌穿時賣出。請先問我想測試哪段時間、用多少本金，以及怎樣計算手續費和滑點，再幫我整理回測設定。

回測在本機執行。使用 AI 時，訊息會傳送到你選擇的服務，請勿在對話中貼上密碼、金鑰或私人資料。

## 還可以試甚麼？

- **換一種策略**　內置 11 個回測範例和 11 個前向分析範例，涵蓋比特幣、股票及 ETF。你可以試試每月輪換行業 ETF，或每年調整一次投資組合比例。
- **組合多個策略**　在「策略資金組合」選取已儲存的策略，例如各分配一半資金，再比較組合與單一策略的回報和最大回撤。
- **用自己的數據**　把 CSV 或 Parquet 檔案放在 `workspace/datasets/`。也可使用 Yahoo Finance、Binance 或 Coinbase 的行情。使用富途或盈透證券的數據，需先啟動 Futu OpenD、TWS 或 IB Gateway，並具備相應行情權限。

<details>
<summary>查看策略資金組合畫面</summary>

![策略權重及組合的歷史表現](assets/readme/zh-Hant/06-compositions.png)

</details>

## 使用指南與交流

[安裝與首次執行](docs/INSTALL.md) · [自訂回測設定](docs/backtest-config-and-contracts.md) · [疑難排解](Troubleshooting.md) · [完整文件](docs/README.md)

有問題或想分享研究心得？歡迎加入 [Telegram](https://t.me/lo2cin4group) 或 [Discord](https://discord.gg/sSnZuq3DNu)。

lo2cin4bt 只供研究，不會代你下單。歷史回測結果不代表未來表現，亦不構成投資建議。專案採用 [CC BY-NC 4.0](LICENSE) 授權，僅限非商業用途。
