<p align="center">
  <img src="assets/readme/lo2cin4btneon.jpg" alt="lo2cin4bt" width="360">
</p>

> 請用 lo2cin4bt 研究 BTCUSDT 日線雙均線策略，先確認資料來源、帳戶和成本，再比較不同均線週期的回撤。

https://github.com/user-attachments/assets/c11c05e6-5cdc-4204-9908-48a0e44e5689

[下載 Windows x64 免安裝版 · v3.0.0](https://github.com/lo2cin4/lo2cin4bt/releases/download/v3.0.0/lo2cin4bt-v3.0.0-windows-x64.zip) · [快速開始](#快速開始) · [English](README.en.md)

# lo2cin4bt

**AI 量化策略研究與回測平台**

用自然語言描述交易策略，讓 AI 協助建立回測設定。lo2cin4bt 的 Rust 引擎在本機執行回測，你可以在桌面上比較參數、檢驗策略在不同時期的表現，並分析多個策略組合後的回報與風險。

**v3.0.0 的研究引擎與桌面閘道採用 100% 純 Rust。** Windows x64 與 macOS 免安裝版均包含編譯好的 React 介面，毋須安裝 Python 或 Node.js。

## 因子與 ML 研究

在側欄開啟「因子與 ML 研究」，選擇全天候 BTC 或美國 ETF（QQQ、SPY、TLT、GLD），按一下即可離線試跑。兩個範例均採用模擬數據，只供熟習研究流程。

- **檢查資料與因子**　時點資料（PIT）流程按當時可用的修訂版本建立因子，將 `factor_table.v1` 封存為 ZSTD 壓縮的 Parquet。透過 IC、ICIR、分位數回報及分群，檢視預測關聯是否穩定，以及因子之間有多少重疊。
- **比較預測與風險**　可用 GBDT、Ridge 或 Lasso 預測回報，再用 Logistic 或二元 GBDT 作二次標記（Meta-Labeling）。核心提供剔除重疊樣本的交叉驗證（Purged K-fold）與組合式交叉驗證（CPCV）。桌面研究按時間向前訓練，分開顯示開發期與一次性保留期的樣本外結果。
- **解讀結果**　比較 MDI、MDA、SFI 特徵重要性與 PSR、DSR、PBO、FDR 診斷。開啟已儲存的研究，查看 `alpha_signal.v1` 訊號及計入交易成本的連續現金權重回測，或按 **Ctrl+L** 請 AI Copilot 解讀。

自訂研究可在同一頁貼上 `ResearchRequest` JSON。[操作手冊](docs/ai/AI_MANUAL_SKILL.md#factor--ml-research)說明檔案位置、保留期限制及指標的解讀方式。

## 可組合的策略積木

「執行中心 → 策略積木」與 AI Copilot 共用一份目錄，共有 96 個項目，包括 81 項運算。你可以搜尋積木、複製 JSON 片段到自訂策略，並在回測前檢查資料、帳戶及成交時點是否相容。

- **進出場**　按持倉狀態分開判斷進場和離場，指定投入的資金比例，從實際成交日起計算最低持有期。可用完整週線產生訊號，按日線模擬成交，亦可延長持有期而不加倉。
- **橫截面選股與配置**　選出排名最高和最低的兩組資產，或合併兩組排名。可按市值、分數或設有上限的波動率倒數分配權重，亦可用 Ledoit–Wolf 共變異數估計法計算最大夏普比率組合。
- **基本面資料與市場日曆**　以 `panel_pit.v1` 提供各交易日當時已知的基本面資料和歷史成分股。巴西 B3 股票市場使用 `XBSP` 交易日曆。
- **成交與成本**　可按事件分批建立多倉或空倉，讓各批持有期重疊。亦可模擬流動性對成交價的影響，或每月只縮小實際持倉與目標權重之間的部分差距。

參閱[策略設定與組合限制](docs/backtest-config-and-contracts.md)，或查看如何[用公式訊號觸發突破並按時離場](docs/backtest-config-and-contracts.md#formula-breakout-with-fixed-expiry)。

## AI 策略研究

### 在 IDE 沿用現有 AI 訂閱

只要 IDE 內的 AI 助手支援讀寫專案檔案，就可以沿用現有訂閱來編寫策略，毋須在 lo2cin4bt 另設 API 金鑰。

完整解壓縮免安裝版，在 IDE 選擇 **開啟資料夾**，開啟有 `AGENTS.md` 和 `lo2cin4bt`（Windows 為 `lo2cin4bt.exe`）的那一層。

請 AI 先讀取 `AGENTS.md` 和 AI 操作手冊 `docs/ai/AI_MANUAL_SKILL.md`，協助檢查檔案並啟動程式。隨附的四份研究指引會引導 AI 編寫策略、執行回測及分析結果。

**策略示例 · QQQ 雙均線回測**

> 先讀 AGENTS.md，參考內置的 QQQ 日線均線交叉策略，建立一份新設定。短均線用 20、30、40、50 天，長均線用 120、150、180、210、240 天。測試全部 20 組配搭，保留原有手續費和滑點，並比較每組策略與一直持有 QQQ 的回報和最大回撤。

只要 AI 助手有權執行本機指令，就可以直接跑回測及向前分析，毋須先開啟桌面程式。你也可以讓 AI 把策略存到 `workspace/runs/`，再到「執行中心」選取並執行。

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

### 策略資金組合

選擇已儲存的策略，設定各自的資金比例和再平衡方式，比較組合與單一策略的回報和風險。

v2.5.1 另提供[定期再平衡對照指令](docs/ai/AI_MANUAL_SKILL.md#periodic-rebalancing-with-a-matched-cash-control)。對照組把指定策略換成零息現金，兩組按相同目標權重及交易日曆，每季、每年或在指定交易日收市時再平衡。現金調撥免手續費。

#### 策略相關性矩陣

組合至少兩個相容策略後，可在結果中切換**三種互動熱力圖**。將游標移到任一格，即可查看兩個策略的名稱及相關係數。

| 熱力圖 | 比較內容 |
| --- | --- |
| **每日回報（Pearson）** | 兩個策略每日回報的線性相關程度 |
| **每日回報（Spearman）** | 兩個策略各自按回報高低排列交易日後，排名有多相近 |
| **每日回撤同步性** | 以 Pearson 相關係數衡量兩個策略的回撤是否同步加深或收窄 |

**配對摘要**列出重疊樣本數（各策略共有的每日回報筆數），以及所有有效策略配對的最低、最高和平均相關係數。切換熱力圖時，摘要仍以每日回報的 Pearson 相關係數為準。

- **分散比率** `(Σ w_i σ_i) / σ_p` 是各策略日回報波動率的加權平均值，除以按固定目標權重計算的組合日回報波動率。
- **有效策略數** `1 / Σ w_i^2` 反映目標權重的集中程度。四個策略各佔 25% 時，有效策略數為 4。權重愈集中，數值愈低。

![策略相關性矩陣的 3×3 熱力圖，以模擬數據比較 QQQ、SPY 和 TLT 雙均線策略的每日回報 Pearson 相關係數，並列出重疊樣本數、分散比率及有效策略數](assets/readme/zh-Hant/06-compositions.png)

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

Yahoo 股票日線可用 [`historical_cutoff`](docs/backtest-config-and-contracts.md#pin-a-yahoo-daily-stock-cutoff) 固定核對價格及公司行動的截止日。快照分別記錄評分末日、截止日、實際擷取時間及來源雜湊，方便核對本次取得的資料。快照無法證明 Yahoo 在歷史當日公布的內容。

桌面版與 `--research` 命令列均可透過 [`data.sealed_bundle_reuse`](docs/backtest-config-and-contracts.md#reuse-sealed-market-data-offline) 100% 離線驗證並重用先前封存的 MDBv3 市場數據包，若偵測到竄改即停止執行。

## 快速開始

**macOS 免安裝版**　Apple Silicon（M1、M2、M3、M4 等）請下載 [arm64 ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v3.0.0/lo2cin4bt-v3.0.0-macos-arm64.zip)，Intel 請下載 [x64 ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v3.0.0/lo2cin4bt-v3.0.0-macos-x64.zip)。[核對 SHA-256](docs/INSTALL.md#macos-portable-zip-path-a) 後完整解壓縮至新資料夾，雙擊 **`Start lo2cin4bt.command`**。

若 Gatekeeper 阻擋首次啟動，請先確認下載來源可信，再按右鍵選「打開」，或到「系統設定 → 隱私權與安全性」選「強制打開」。亦可只在剛解壓縮的程式資料夾內執行 `xattr -cr .`，這會清除該目錄及所有子項目的延伸屬性。

**Windows 10／11 x64 免安裝版**

1. [下載 Windows 版 ZIP](https://github.com/lo2cin4/lo2cin4bt/releases/download/v3.0.0/lo2cin4bt-v3.0.0-windows-x64.zip)，按右鍵選擇「全部解壓縮」。
2. 開啟解壓後的資料夾，雙擊第一層的 **`lo2cin4bt.exe`**，保留同一資料夾的其他檔案。

**首次回測**　在「執行中心 → 內置」勾選 **QQQ | Daily SMA Cross | yfinance**，按「執行回測批次」。完成後按「開啟策略表現」。

內置 11 個回測範例和 11 個前向分析範例。QQQ 範例會連線至 Yahoo Finance 取得數據，毋須券商帳戶或 AI 金鑰。

[介面導覽](assets/readme/zh-Hant/01-overview.png) · [執行中心](assets/readme/zh-Hant/02-run-center-first-run.png) · [績效總覽](assets/readme/zh-Hant/03-metrics-overview.png) · [交易與再平衡紀錄](assets/readme/zh-Hant/05-trades-or-rebalances.png)

## 文件與社群

[安裝指南](docs/INSTALL.md) · [自訂策略](docs/backtest-config-and-contracts.md) · [疑難排解](Troubleshooting.md) · [完整文件](docs/README.md) · [更新紀錄](docs/CHANGELOG.md)

[Telegram](https://t.me/lo2cin4group) · [Discord](https://discord.gg/sSnZuq3DNu)

## 授權與免責聲明

lo2cin4bt 採用 [CC BY-NC 4.0](LICENSE) 授權，僅限非商業用途。平台只供研究，不支援實盤下單。歷史回測結果不代表未來表現，亦不構成投資建議。
