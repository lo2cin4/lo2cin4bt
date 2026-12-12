# 🚀 lo2cin4bt

[英文版（English）](README.en.md)

![版本 v2.4.0](https://img.shields.io/badge/version-v2.4.0-blue)

![lo2cin4bt 霓虹平台預覽](assets/readme/lo2cin4btneon.jpg)

**v2.4.0 Windows x64 免安裝桌面版**。下載 `lo2cin4bt-v2.4.0-windows-x64.zip`，完整解壓縮後雙擊 `lo2cin4bt.exe`。[三步快速開始](#-三步快速開始)

## 🧭 甚麼是 lo2cin4bt

lo2cin4bt 是由 lo2cin4 使用 AI 建立的量化策略回測框架。你可以向 AI 描述策略，在本機建立回測並檢視結果。

v2.4.0 的回測核心及桌面閘道均以純 Rust 實作，介面使用 TypeScript 與 React。程式庫沒有 Python 原始檔，建置及執行皆毋須 Python。可直接在執行中心試跑範例，亦可使用自己的設定與資料。詳見[更新紀錄](docs/CHANGELOG.md#240)。

lo2cin4bt 不涉及任何投資建議。

[![30 秒認識 lo2cin4bt，從用 AI 描述策略到查看回測結果與配置多個策略](assets/readme/lo2cin4bt-v2.4.0.webp)](https://raw.githubusercontent.com/lo2cin4/lo2cin4bt/main/assets/readme/lo2cin4bt-v2.4.0.mp4)

[▶ 觀看 30 秒有聲示範（繁體中文・1080p）](https://raw.githubusercontent.com/lo2cin4/lo2cin4bt/main/assets/readme/lo2cin4bt-v2.4.0.mp4)

## ✨ 為何使用 lo2cin4bt

- **開源可檢查**：用戶可以檢查框架怎樣處理資料、訊號與回測結果。
- **本機研究**：資料與策略研究留在自己的電腦，不需要先上雲端。
- **新手友善流程**：先把想法交給 AI，再由 AI 建立工作區設定，最後在桌面應用程式檢查結果。
- **回測與視覺化一體化**：單次回測、參數矩陣、前向分析（Walk-Forward Analysis，WFA）與結果頁都屬於同一條本機流程。
- **單一 Rust 執行路線**：策略先在同一個 Rust 引擎內向量化預計算指標、訊號與目標權重，再按時間順序完成成交、持倉、成本、風控與資金記帳；這些是同一引擎的內部階段，不是兩條回測路線。績效追蹤器（`metricstracker`）由 Rust 計算。
- **資料與資產彈性**：只要格式與可用時間講清楚，就可以使用本機檔案或市場資料來源。
- **AI 有明確邊界**：AI 只建立符合用戶要求與代碼條件的文件和設定，不會自行發明引擎能力。
- **結果可追溯**：每個結果都應該能追到設定檔、資料來源、成本、滑點、基準與輸出物。
- **績效假設可設定**：策略設定可以指定年化日數（annualization days）與無風險利率（risk-free rate），夏普比率（Sharpe ratio）、複合年增長率（Compound Annual Growth Rate，CAGR）等指標不必只靠固定預設。
- **實用安全檢查**：工作區檢查、設定驗證、固定示範回歸測試（regression test）、前後端顯示檢查與量化審查（quant review）會一起攔截常見錯誤。

可在 CONFIG 啟用買入持有基準帳戶；部分內建範例已明確啟用。支援的設定會在主策略結果發布後嘗試建立基準帳戶。已有結果可在來源資料足夠時補建基準，無須重跑主策略；市場價格參考線與模擬帳戶績效分開顯示。詳見[基準設定](docs/backtest-config-and-contracts.md#native-benchmark-account-opt-in)。

策略資金組合提供以淨值為基礎的配置研究。頁面可選取相容的已保存策略、分配比例並保存結果；只做初始配置時，權重其後會自由漂移。選擇再平衡時，另按使用者輸入的手續費和估計滑點計算成本；來源淨值已包含原策略成本，不再重扣。結果以 100 為起點，沒有自動換匯，也不是共用帳戶逐筆整股訂單重播；原股票回測的本金與整股政策仍各自適用。

## ⚡ 三步快速開始

1. 從 [GitHub Releases](https://github.com/lo2cin4/lo2cin4bt/releases) 下載 `lo2cin4bt-v2.4.0-windows-x64.zip`。壓縮檔為 26.10 MiB，解壓縮後為 65.16 MiB，共 153 個檔案。
2. 將整個 ZIP 解壓縮至可寫入的資料夾，連同同目錄的 `engine_service_cli.exe` 保留，然後**雙擊 `lo2cin4bt.exe`**。
3. 開啟「執行中心」，在「內置」清單勾選 QQQ 日線簡單移動平均線（SMA）穿越範例，按「執行回測批次」。

免安裝版不含 Python 或 Node.js，亦毋須安裝開發工具。桌面視窗使用 Windows 的 WebView2 執行階段。一鍵報告截圖由 Rust 透過 Chrome DevTools Protocol（CDP）驅動系統上的 Microsoft Edge，找不到 Edge 時可使用 Chrome。亦可用 `LO2CIN4BT_BROWSER_EXE` [指定瀏覽器](Troubleshooting.md#one-click-screenshots)。

## ✅ 新手做得到的事

- 成功啟動 lo2cin4bt。
- 在執行中心試跑 11 份內建策略和 11 份內建 WFA 範例。
- 查看結果、圖表、績效指標、持倉與交易紀錄。
- 按 `Ctrl+L` 開啟 AI Copilot，查詢供應商可用的模型，或請 AI 助手協助解讀已保存的結果。

## 🛡️ 新手不應該需要或遇到的事

- 正常使用時不應該需要修改 `workspace/` 以外的核心代碼。
- AI 代理不應該建立有明顯前視偏誤而完全沒有警告的策略。
- 不支援的策略邏輯不應該被包裝成可執行的設定檔。
- 平台不應該引導你做實盤下單、資金移動或券商設定變更。
- 內建回測毋須 API 金鑰或券商密碼。使用 AI Copilot 時，可在其 API 設定輸入所選供應商的金鑰。

## 📁 新手安全工作區

研究策略時，可以把 `workspace/` 視為安全工作區。本機輸入資料、可執行策略設定、前向分析（WFA）設定、自訂指標與 AI 筆記都應該先放在這裏。

- 資料檔：`workspace/datasets/`
- 可執行回測設定：`workspace/runs/`
- 前向分析（WFA）設定：`workspace/wfa/`
- 外部資料契約：`workspace/features/`
- 自訂公式指標：`workspace/indicators/custom/`，可參照 [dual_threshold.json](workspace/indicators/custom/dual_threshold.json)
- AI 筆記或審查紀錄：`workspace/reports/agents/`

執行中心直接讀取內建範例。自訂 `wfa_run` 須以 `strategy_run_path` 指向相對於專案根目錄的策略檔案。自訂指標可在 `computed_fields` 內直接寫公式，或引用上述資料夾內的 JSON 定義。詳見[公式指標語法](Troubleshooting.md#formula-indicators)。

如果策略需要外部資料，例如首次公開招股（Initial Public Offering，IPO）日期、財報公布、指數成份、情緒資料或你自己的逗號分隔值檔案（Comma-Separated Values，CSV），AI 必須講清楚這份資料在現實中何時才知道。這是為了避免回測偷看未來。舉例：收市後才公布的資料，不能用來做同一天開市的交易決定。請把這類資料放在 `workspace/features/`，並通過工作區檢查。若資料屬於歷史會修訂類型，代表它只適合作研究示範，或者仍需進一步審查，不能當作逐時點無偏誤的證明。

## 🔄 本機回測流程

1. 在執行中心選擇內建 `strategy_run` 或 `wfa_run` 範例，也可選擇工作區內的自訂設定。
2. 執行回測、參數矩陣或前向分析（WFA），並在執行中心查看進度。
3. 完成後開啟「績效總覽」（Metrics Overview），再切換至回測詳情、參數矩陣或 WFA 頁面檢視所選結果。

如想讓 AI 助手協助檢查設定或理解結果，可參照[安裝指南的 AI 助手設定](docs/INSTALL.md#ai-assistant-setup)。

## 🧰 安裝

- **Windows x64 桌面版**。按上方步驟完整解壓縮，雙擊 `lo2cin4bt.exe` 即可使用。
- **從原始碼建置**。在 Windows x64 使用 Rust 1.96.0、MSVC、Node.js 24 及 npm。詳見[建置步驟](docs/INSTALL.md#building-from-source-path-b)及[封裝與驗證](scripts/README.md)。

啟動、截圖及 AI Copilot 設定問題可參閱[疑難排解](Troubleshooting.md)。

## ⚙️ 純 Rust 核心與桌面閘道

- **原生執行及發布**。Rust／Tauri 桌面閘道為支援的流程提供 71／71 條（100%）公開 HTTP API 路由。全部 11／11 份內建策略與 11／11 份內建前向分析（WFA）設定均由 Rust 端到端執行及發布。內建範例涵蓋 Yahoo Finance 的美股及 ETF、KOSPI 至 SNDK 跨市場策略、Binance `BTCUSDT` 永續合約及 Coinbase `BTC-USD` 現貨。
- **結果與報告**。策略資金組合、所選候選重播、基準目錄與認證匯入，以及回測、參數矩陣、WFA 和策略資金組合的結果讀取，均由桌面版的 Rust 路徑處理。Rust 亦負責結果驗證、績效計算和圖表資料。
- **桌面介面與 AI Copilot**。深色無邊框視窗設有可點擊的 lo2cin4bt 選單。`Ctrl+B` 切換左側導覽，`Ctrl+L` 切換右側 AI Copilot。切換頁面時捲動位置會回到頂端，內建範例的 76 則備註均有繁體中文翻譯。AI Copilot 支援自備 API 金鑰（BYOK），可即時向 OpenAI、Anthropic、Google Gemini、OpenRouter、DeepSeek、Ollama 或自訂 OpenAI 相容端點查詢模型。Windows 使用 DPAPI 加密儲存在本機的金鑰。
- **原生市場資料與公式指標**。Rust 透過 TCP 直接連接 Futu OpenD 及 IBKR TWS／IB Gateway，僅讀取歷史行情。公式指標可組合 `sma`、`rsi`、`cross_above` 等函數，毋須安裝外掛。

[發行驗證](docs/CHANGELOG.md#240)共通過 1,733 項測試，並於全新目錄驗證時以 Edge 產生 10 張 PNG 截圖。

詳見 [Rust 覆蓋範圍](docs/rust-fast-path-coverage.md)與[執行流程](docs/runtime-flow.md)。

## 📈 內建 QQQ 日線簡單移動平均線（SMA）穿越示範

執行中心直接從 `backtester/contracts/strategy/examples/` 讀取內建策略。自訂設定可另存至 `workspace/runs/`。

這個範例使用 QQQ 日線資料，策略邏輯是短均線上穿長均線進場、短均線下穿長均線出場。新手安全預設包括：

- 短均線 `20` 到 `50`，每次增加 `10`
- 長均線 `120` 到 `240`，每次增加 `30`；內建設定共選取 `20` 組
- 工作流程：參數矩陣
- 在成交模型（`fill_model`）內清楚聲明成本與滑點
- 不做實盤交易

## ⚖️ 固定配置示範

```text
backtester/contracts/strategy/examples/strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json
```

在執行中心的「內置」清單選取這個範例即可執行。

## 🖥️ 平台畫面與導覽

### 🏠 總覽

![lo2cin4bt 總覽](assets/readme/zh-Hant/01-overview.png)

### ▶️ 執行中心

![lo2cin4bt 執行中心](assets/readme/zh-Hant/02-run-center-first-run.png)

### 📈 回測詳情與基準比較

![lo2cin4bt 回測詳情與基準比較](assets/readme/zh-Hant/04-backtest-detail.png)

### 🧺 策略資金組合

![lo2cin4bt 策略資金組合](assets/readme/zh-Hant/06-compositions.png)

## 🧩 目前支援的策略與研究流程

目前提供 11 個公開內建回測範例。它們以不同策略積木組合設定，再交由同一個 Rust 核心執行。

| 公開示範 | 展示的策略能力 |
| --- | --- |
| QQQ 日線均線交叉 | 單資產訊號與擇時 |
| BTCUSDT 1 分鐘 SMA 參數矩陣 | USDT 結算永續合約的 110 組 SMA 參數研究 |
| BTCUSDT 1 分鐘跌幅／持有矩陣 | 跌幅 1%、持有 1 或 20 根 K 線，共 2 組候選；另有 WFA 設定 |
| KOSPI→SNDK 跨市場方向 | 來源市場時序、官方交易日、無沿用與同日帶正負號目標 |
| Coinbase BTC-USD 月內第 N 個星期事件 | 日曆與交易時段事件 |
| QQQ、TLT、GLD 月度避險覆蓋 | 多腿事件與避險配置 |
| SPY、QQQ 月度配對價差 | 配對與相對價值交易 |
| VOO、QQQ、IWM、GLD 選股擇時 | 多資產篩選、排名與前幾名選取 |
| 美國行業交易所買賣基金（ETF）月度 12-1 輪動 | 橫截面多空排名與動量輪動 |
| VOO、GLD 動量與均線篩選 | 多資產輪動與市場狀態篩選 |
| VTI、AVUV、VXUS、SGOL、DBMF 年度配置 | 固定權重與定期再平衡 |

參數矩陣（Parameter Matrix）、前向分析（Walk-Forward Analysis，WFA）及滾動驗證（rolling validation）是可套用到策略上的研究流程，與策略本身分屬不同層次。現有 11 份內建回測設定各附有一份對應的 WFA 設定：六份先在樣本內（IS）搜尋候選參數，再於配對樣本外（OOS）窗口驗證；五份以固定規則進行滾動驗證。自訂計算欄位（computed fields）和公式指標則用來增加策略能力。

### 🧱 通用策略積木

AI 會把你的策略概念拆成資料來源、計算欄位、訊號、資產篩選與排名、配置、再平衡、成交模型、交易成本、風控及參數範圍，再寫進同一種策略設定（strategy config）。目前 Rust 核心提供 31 個通用計算積木：

| 積木類別 | 可用能力示例 |
| --- | --- |
| 指標 | 簡單／指數移動平均線、動量、月曆回報、波動率、相對強弱指數、移動平均匯聚背馳、平均真實波幅、保力加通道、標準分數、滾動百分位 |
| 數學 | 加、減、乘、除、改變正負號、絕對值、上下界限制 |
| 資料轉換 | 延後欄位、填補缺值、條件選值 |
| 滾動窗口 | 最小值、最大值、總和、中位數、相關係數 |
| 同期資產比較 | 排名、百分位、標準分數、極端值收窄 |

完整名稱、參數和組合範例請看[通用計算積木總表](skills/lo2cin4bt/references/computed-field-building-blocks.md)。

如果某個策略需要目前引擎未支援的能力，AI 應該停下來說明缺少甚麼，避免用人造價格曲線或檔名推斷假裝支援存在。

## 🗄️ 可連接資料來源

| 標誌 | 資料來源 | 資料 | 狀態 | 說明 |
| --- | --- | --- | --- | --- |
| <img src="assets/readme/logos/yfinance.svg" alt="Yahoo Finance" height="26"> | `yfinance` | 交易所買賣基金（ETF）、股票、新手示範 | 可用 | 無須帳戶即可讀取行情資料。 |
| <img src="assets/readme/logos/binance.svg" alt="Binance" height="26"> | `binance` | 加密貨幣現貨與永續合約開高低收及成交量（OHLCV），例如 BTCUSDT | 可用 | 無須帳戶即可讀取行情資料。 |
| <img src="assets/readme/logos/coinbase.svg" alt="Coinbase" height="26"> | `coinbase` | Coinbase 產品識別碼格式，例如 `BTC-USD` | 可用 | 無須帳戶即可讀取行情資料。 |
| <img src="assets/readme/logos/files.svg" alt="Local files" height="26"> | 本機檔案 | 逗號分隔值檔案（CSV）、Parquet、研究資料集 | 可用 | 私人資料集請放在 `workspace/datasets/`。 |
| <img src="assets/readme/logos/futu-display.svg" alt="FUTU" height="26"> | `futu` | 進階港美股市場資料 | 原生 Rust | 啟動 Futu OpenD，確認連接埠與行情權限。 |
| <img src="assets/readme/logos/ibkr-icon.png" alt="IBKR" height="30"> | `ibkr` | 歷史行情 | 原生 Rust | 啟動 TWS 或 IB Gateway，確認 API 連接埠與行情權限。 |

lo2cin4bt 目前不支援下單功能。

如有使用券商或交易所帳戶，亦只應用作唯讀市場資料（read-only market data）。

## 🛠️ 開發方向

lo2cin4bt 的目標是將策略想法放入一條有文件、有驗證、可檢查的研究流程，取代由 AI 自由編寫無法審核的一次性腳本。現階段重點集中在用戶真正會使用的研究能力：

- 改善已保存策略組合的績效視圖。
- 更清晰的年化日數與無風險利率說明與展示。
- 更完整的參數矩陣、前向分析（WFA）與壓力測試流程。
- 更容易分享策略設定與結果資料包（result bundle）。
- 更順手的自訂資料、自訂指標與自訂策略工作區流程。

## 🎯 未來目標

- 維護 11 個公開示範策略的固定基準回歸測試（golden regression），並持續檢查前向分析（WFA）、Rust 指標與繪圖資料。
- 提高核心模組覆蓋率。
- 改善首次安裝與啟動檢查。
- 簡化自訂指標接入流程。
- 保持前端顯示與後端資料載荷（payload）真相一致。
- 增加更多經量化審查（QuantReview）核准的策略積木（strategy building blocks）。

## 📚 文件

本倉庫維護回測引擎、應用介面及供 Agent 閱讀的技術規格。人類教學會由官網另行維護。

- [文件導覽](docs/README.md)
- [安裝（Install）](docs/INSTALL.md)
- [執行流程（Runtime Flow）](docs/runtime-flow.md)
- [中英文版本更新紀錄（Changelog）](docs/CHANGELOG.md)
- [回測測試（Backtest Testing）](docs/BACKTEST_TESTING.md)
- [品質門檻（Quality Gates）](docs/QUALITY_GATES.md)
- [程式庫結構（Repository Structure）](docs/REPOSITORY_STRUCTURE.md)
- [策略積木（Strategy Building Blocks）](backtester/contracts/ops/README.md)
- [安全政策（Security Policy）](SECURITY.md)
- [貢獻指南（Contributing）](docs/CONTRIBUTING.md)
- [疑難排解（Troubleshooting）](Troubleshooting.md)

## 🤖 AI 文件

- [`skills/lo2cin4bt/SKILL.md`](skills/lo2cin4bt/SKILL.md)
- [`docs/ai/AI_MANUAL_SKILL.md`](docs/ai/AI_MANUAL_SKILL.md)
- [`skills/lo2cin4bt/agents/openai.yaml`](skills/lo2cin4bt/agents/openai.yaml)

## 📄 授權

本專案採用「姓名標示－非商業性 4.0 國際（CC BY-NC 4.0）」授權，禁止商業使用；完整條款請見 [`LICENSE`](LICENSE)。回測結果只屬研究證據，不構成投資建議或績效承諾。

## 💬 聯絡 / 商務

如需合作、教學、研究流程設計或商務查詢，請透過 [Telegram](https://t.me/lo2cin4group) 或 [Discord](https://discord.gg/sSnZuq3DNu) 聯絡 lo2cin4。
