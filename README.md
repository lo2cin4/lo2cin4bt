<p align="center">
  <img src="assets/readme/lo2cin4btneon.jpg" alt="lo2cin4bt" width="360">
</p>

https://github.com/user-attachments/assets/c11c05e6-5cdc-4204-9908-48a0e44e5689

[下載 Windows x64 版 · v2.4.0](https://github.com/lo2cin4/lo2cin4bt/releases/download/v2.4.0/lo2cin4bt-v2.4.0-windows-x64.zip) · [快速開始](#快速開始) · [English](README.en.md)

# lo2cin4bt

**AI 量化策略研究與回測平台**

用自然語言描述交易策略，讓 AI 協助建立回測設定。lo2cin4bt 的 Rust 引擎在本機執行回測，你可以在桌面上比較參數、檢驗策略在不同時期的表現，並分析多個策略組合後的回報與風險。

## AI 策略研究

### 在 IDE 沿用現有 AI 訂閱

只要 IDE 內的 AI 助手支援讀寫專案檔案，就可以沿用現有訂閱來編寫策略，毋須在 lo2cin4bt 另設 API 金鑰。

在 IDE 選擇 **Clone Repository**，貼上 `https://github.com/lo2cin4/lo2cin4bt.git`，開啟專案後請 AI 先讀取 [AGENTS.md](AGENTS.md) 和 [SKILL.md](skills/lo2cin4bt/SKILL.md)。

`AGENTS.md` 告訴 AI 在哪裏建立策略和查找結果。專案的 Skills 則提供[策略編寫](skills/lo2cin4bt-strategy-builder/SKILL.md)、[執行回測](skills/lo2cin4bt-backtesting/SKILL.md)及[績效分析](skills/lo2cin4bt-performance-analysis/SKILL.md)的操作指引。

**策略示例 · QQQ 雙均線回測**

> 參考內置的 QQQ 日線均線交叉策略，建立一份新設定。短均線用 20、30、40、50 天，長均線用 120、150、180、210、240 天。測試全部 20 組配搭，保留原有手續費和滑點，並比較每組策略與一直持有 QQQ 的回報和最大回撤。

若 AI 助手可執行本機指令，並已按[建置指南](docs/INSTALL.md#building-from-source-path-b)準備好環境，就能直接在 IDE 內執行回測。若使用免安裝版，將設定檔放到 `lo2cin4bt.exe` 所在資料夾的 `workspace/runs/`，再到「執行中心」選取。

### 用桌面版 AI Copilot

按 **`Ctrl+L`** 開啟 AI Copilot，選擇供應商和模型，按需要填入 API 金鑰。連線後，可請 AI 協助解讀回測結果。Copilot 的 API 用量由供應商按方案計算，與 IDE 訂閱分開。請勿在對話中貼上密碼或金鑰。

## 核心功能

### 策略回測與績效分析

模擬買賣並計入手續費和滑點。透過資金曲線比較策略與買入持有的表現，查看年化回報、夏普比率、最大回撤和逐筆交易紀錄。

![回測詳情與買入持有基準比較](assets/readme/zh-Hant/04-backtest-detail.png)

### 參數矩陣

一次測試多組參數，用熱力圖比較結果。以 QQQ 雙均線為例，橫軸是長均線日數，縱軸是短均線日數。每格代表一組配搭，顏色顯示該組的夏普比率。

![QQQ 雙均線策略的 20 組參數與夏普比率熱力圖](assets/readme/parameter-matrix.png)

### 前向分析（WFA）

先用一段歷史數據選出參數，再用下一段未參與選擇的數據測試。逐段向前推進，檢視策略在不同市況下的表現。

![QQQ 前向分析的五個視窗，灰色為訓練期，金色為測試期](assets/readme/zh-Hant/07-wfa-dashboard.png)

*圖中的五個視窗示範如何劃分訓練期和測試期，並不代表策略已通過驗證。*

### 策略資金組合

選擇已儲存的策略，設定各自的資金比例和再平衡方式，比較組合與單一策略的回報和風險。

![策略權重與組合表現](assets/readme/zh-Hant/06-compositions.png)

## 市場數據

| 來源 | 支援範圍 |
| --- | --- |
| <img src="assets/readme/logos/yfinance.svg" height="20" alt="Yahoo Finance"> Yahoo Finance | 股票、ETF |
| <img src="assets/readme/logos/binance.svg" height="20" alt="Binance"> Binance | 加密貨幣現貨及永續合約 |
| <img src="assets/readme/logos/coinbase.svg" height="20" alt="Coinbase"> Coinbase | 加密貨幣現貨 |
| <img src="assets/readme/logos/futu-display.svg" height="20" alt="Futu"> Futu | 港美股行情（Futu OpenD） |
| <img src="assets/readme/logos/ibkr-icon.png" height="20" alt="Interactive Brokers"> Interactive Brokers | 歷史行情（TWS 或 IB Gateway） |
| <img src="assets/readme/logos/files.svg" height="20" alt="本機檔案"> 本機檔案 | CSV、Parquet |

富途和盈透證券只用於讀取行情，須具備相應的數據權限。

## 快速開始

**Windows 10／11 x64** · 免安裝 · 暫未提供 macOS 版

1. [下載 Windows 版 ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v2.4.0/lo2cin4bt-v2.4.0-windows-x64.zip)，按右鍵選擇「全部解壓縮」。
2. 開啟解壓後的資料夾，雙擊第一層的 **`lo2cin4bt.exe`**，保留同一資料夾的其他檔案。
3. 在「執行中心 → 內置」勾選 **QQQ | Daily SMA Cross | yfinance**，按「執行回測批次」。完成後按「開啟策略表現」。

內置 11 個回測範例和 11 個前向分析範例。QQQ 範例會連線至 Yahoo Finance 取得數據，毋須券商帳戶或 AI 金鑰。

## 文件與社群

[安裝指南](docs/INSTALL.md) · [自訂策略](docs/backtest-config-and-contracts.md) · [疑難排解](Troubleshooting.md) · [完整文件](docs/README.md) · [更新紀錄](docs/CHANGELOG.md)

[Telegram](https://t.me/lo2cin4group) · [Discord](https://discord.gg/sSnZuq3DNu)

## 授權與免責聲明

lo2cin4bt 採用 [CC BY-NC 4.0](LICENSE) 授權，僅限非商業用途。平台只供研究，不支援實盤下單。歷史回測結果不代表未來表現，亦不構成投資建議。
