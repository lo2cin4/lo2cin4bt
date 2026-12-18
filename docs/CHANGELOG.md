# Changelog

All notable project changes should be recorded here.

Version policy follows `MAJOR.MINOR.PATCH`:

- PATCH: bug fixes, typo fixes, docs corrections, test-only fixes.
- MINOR: meaningful user-facing feature changes.
- MAJOR: large compatibility-breaking changes.

## [3.0.0] - 2026-12-16

### 繁體中文

- **macOS 免安裝版**　Apple Silicon（M1 至 M4 等）選 arm64，Intel 選 x64。核對 SHA-256，完整解壓縮後雙擊 `Start lo2cin4bt.command`，毋須 Python 或 Node.js。若 Gatekeeper 阻擋，確認來源可信後按右鍵選「打開」，或只在剛解壓縮的資料夾內執行 `xattr -cr .`。詳見[安裝指南](INSTALL.md#macos-portable-zip-path-a)。
- **跨資產因子積木（`BLK-FAC-*`）**　`cross_asset.ratio` 和 `cross_asset.spread` 直接使用投資池內兩個標的的同期行情，毋須外部特徵 CSV。例如 XLY / XLP 收市價比率低於 1.8 時，下一個交易日開市賣出 SPY，恢復至 1.8 或以上時於下一個開市重新買入。
- **因子與 ML 研究**　新增中英文桌面頁面、BTC 與美國 ETF 離線模擬範例、自訂研究 JSON 及 AI Copilot 唯讀查詢。
- **時點資料與因子評估**　純 Rust 流程由 `pit_data.v1` 建立 ZSTD Parquet 因子庫（`factor_table.v1`），提供 IC、ICIR、分位數、HRP、VIF、平穩性及 Granger 檢驗。
- **機器學習與驗證**　支援 Ridge、Lasso、GBDT、Logistic 與二次標記。分開檢視向前預測、特徵重要性、過度擬合風險與一次性保留期收據。驗證封存的 `alpha_signal.v1` 後，以連續現金權重回測顯示資金曲線及成本影響。
- **可稽核的歷史截止日**　Yahoo Finance 股票日線可用 `historical_cutoff` 指定還原歷史股數的價格基準截止日。封存紀錄分別保留評分結束日、基準截止日及實際擷取時間。
- **跨策略定期再平衡**　Rust 原生指令 `periodic-comparison` 可按季、按年或在指定交易日收市時再平衡。對照組以零息現金取代指定策略，沿用相同目標權重及再平衡頻率。再平衡時只有現金調動免收費。

### English

- **Portable macOS builds** for Apple Silicon (M1–M4 and later, arm64) and Intel (x64). Verify SHA-256, extract the ZIP and double-click `Start lo2cin4bt.command`. No Python or Node.js is required. If Gatekeeper blocks a trusted release, right-click and choose **Open** or run `xattr -cr .` only in the freshly extracted folder. See the [installation guide](INSTALL.md#macos-portable-zip-path-a).
- **Cross-asset factors (`BLK-FAC-*`)** use `cross_asset.ratio` and `cross_asset.spread` to compare two universe symbols on the same bar without an external feature CSV. For example, an XLY / XLP close ratio below 1.8 exits SPY at the next open. A recovery to 1.8 or higher triggers re-entry at the following open.
- **Factor & ML Research** adds a bilingual desktop view, offline synthetic BTC and US ETF demos, custom research JSON and read-only AI Copilot tools.
- **Point-in-time data and factor evaluation** connect `pit_data.v1` to the ZSTD Parquet Factor Store (`factor_table.v1`) in Rust. Inspect IC, ICIR, quantiles, HRP, VIF, stationarity and Granger tests.
- **ML and validation** support Ridge, Lasso, GBDT, Logistic and Meta-Labeling. Review forward predictions, MDI/MDA/SFI, PSR/DSR/PBO/FDR and the one-shot holdout receipt. The continuous cash-weight backtest reads verified `alpha_signal.v1` signals and shows equity after costs.
- **Auditable historical cutoff** for Yahoo Finance daily stocks lets you pin the price basis for restoring historical share units. In `historical_cutoff` mode the seal records the scoring end, basis cutoff and actual retrieval time separately.
- **Native cross-strategy periodic rebalancing** via `periodic-comparison` runs at exchange closes quarterly, yearly or on specified dates. A zero-interest cash control replaces selected strategies at the same target weights and rebalance frequency. Only cash movements are exempt from rebalance fees.

## [2.5.0] - 2026-12-16

### 繁體中文

- **策略相關性矩陣與分散風險分析**　「策略資金組合」新增三種互動熱力圖，可切換每日回報的 Pearson 與 Spearman 相關性，以及每日回撤的 Pearson 相關性。摘要列出重疊樣本數，並以每日回報的 Pearson 相關係數計算有效配對的最低值、最高值與平均值。分散比率 `(Σ w_i σ_i) / σ_p` 和有效策略數 `1 / Σ w_i^2` 均按目標權重計算。
- **通用策略積木目錄**　執行中心與 AI Copilot 共用 94 個項目，包括 79 項已登記運算、14 項設定及 1 項結果診斷。可搜尋積木、複製 JSON 片段並驗證完整策略。
- **可組合的策略積木（A–D 組）**
  - **進出場與持有期**　按持倉狀態判斷進出場，從實際成交日起計算最低持有期，並可指定投入的資金比例。支援以完整週線決策、按日線成交，以及延長持有期而不加倉。
  - **選股與配置**　可按排名兩端的百分比選股、以參考組釐定分界點，或合併兩組排名。支援市值加權、分數加權、設有上限的波動率倒數加權及 Ledoit–Wolf 純多頭最大夏普比率組合。即使成分股不變，也可在季初恢復等權配置。
  - **基本面資料與交易日曆**　`panel_pit.v1` 按資料當時的可用時間選取使用者提供的基本面修訂版本及歷史成分股。新增巴西 B3 股票正常交易時段日曆（`XBSP`，2016–2026 年）。
  - **成交與再平衡**　股票保證金帳戶可按事件分批建立多倉或空倉，各批持有期可重疊。新增流動性對成交價的衝擊模型，並可每月只調整實際持倉與目標權重之間的部分差距。
- **日線組合權重**　單次回測與參數矩陣支援定期配置、月末恢復原有權重、波動率倒數加權及固定到期突破策略。可用公式觸發首次突破，並在相容的日線資料上使用 ACT/360 合成收益率代理。
- **訊號與資金分配**　可選用 `strategy_blocks` 組合收市價、簡單移動平均線、波動率及向上或向下交叉訊號。若各標的上市時間不同，引擎可讓預留資金維持閒置，直至相應標的首次開市。
- **100% 離線重用市場數據**　桌面版與 `--research` 可透過 `data.sealed_bundle_reuse` 在回測、參數矩陣及前向分析（WFA）中重用已封存的 MDBv3 數據包。系統核對來源、檔案雜湊及封存紀錄，資料缺失、不相容或遭竄改即停止執行，全程不會連線至供應商。
- **儲存空間**　現金及保證金帳戶的 `.in_progress.sqlite3` 暫存日誌改存於臨時目錄。實測結果檔案總大小最多減少約 94.6%，保留全部 Parquet 檔案，舊版結果仍可讀取。
- **Windows 桌面體驗**　啟動時不再閃現白畫面。原生控制項、捲軸及 AI Copilot 下拉式選單統一採用深色配金色。各可執行任務的頁面共用側欄的淡金色旋轉圖示，顯示任務正在執行。
- **策略資金組合**　版面、圖表與指標卡片均與「策略表現」一致。修正沒有快取時選取已儲存策略、匯出含相關性矩陣的結果指標，以及四捨五入後顯示負零的問題。
- **帳戶明細**　以純 Rust 讀取現金及永續合約帳戶明細。現金帳戶支援全部五項查詢，包括估值（`cash_valuation`）、財務事件（`cash_financial_events`）、訂單（`cash_orders`）、成交（`cash_fills`）及交易週期（`cash_trade_cycles`）。
- **參數矩陣與前向分析**　儲存範本前可預覽排名規則及篩選門檻對候選結果的影響。若提交後策略設定或引用的公式檔案有變，WFA 會停止執行。
- **數據診斷與結果驗證**　Yahoo Finance 的 OHLCV 資料異常訊息列出證券代號、日期、資料列索引及原因。移動已儲存的結果後仍可透過 SHA-256 驗證完整性。
- **Windows x64 免安裝版**　完整解壓縮後即可執行第一層的 `lo2cin4bt.exe`。隨附四份 AI 研究指引，可直接用 `--research` 執行回測及 WFA，毋須開啟桌面視窗或啟動伺服器。引擎與桌面閘道均採用純 Rust，執行時毋須安裝 Python 或 Node.js。
- **發行驗證**　核心 1,544 項、桌面 88 項、前端 164 項，共 1,796 項測試通過。Golden 測試 G01–G28 全部通過（28/28 組）。

### English

- **Strategy Correlation Matrix and Diversification Diagnostics** — Strategy Allocation adds three interactive heatmaps for daily return Pearson, daily return Spearman and daily drawdown co-movement (Pearson). The summary shows the overlapping sample count and the minimum, maximum and average daily return Pearson correlations across valid pairs. The Diversification Ratio `(Σ w_i σ_i) / σ_p` and Effective Number of Strategies (Effective N) `1 / Σ w_i^2` use target weights.
- **Universal Composable Building-Block Catalog** — Run Center and AI Copilot share 94 entries covering 79 registered operations, 14 configuration options and one result diagnostic. Search the catalog, copy JSON fragments and validate the complete strategy.
- **Block Groups A–D**
  - **Entry, exit and holding periods** — Evaluate signals by position state, count the minimum holding period from the entry fill and set fractional exposure. Use completed weekly signals with daily fills or extend a holding period without adding to the position.
  - **Selection and allocation** — Select percentages from both ends of a ranking, set breakpoints from a reference group or combine overlapping rankings. Choose market-cap, score, capped inverse-volatility or long-only Ledoit–Wolf Max-Sharpe weights. Restore equal weights at quarter start even when membership is unchanged.
  - **Fundamentals and calendars** — `panel_pit.v1` uses the revisions and Historical Universe Constituents available at decision time from user-supplied data. The new Brazil B3 calendar (`XBSP`) covers regular equity sessions from 2016 through 2026.
  - **Fills and rebalancing** — Stock margin accounts support overlapping long or short event tranches. Model liquidity impact on fill prices and use partial monthly rebalancing to close a fraction of the gap between actual and target weights.
- **Daily portfolio weights** — Single backtests and parameter matrices support periodic allocations, month-end weight restoration, inverse volatility and fixed-expiry breakouts. Formulas can trigger the first breakout, and compatible daily inputs support an ACT/360 synthetic yield proxy.
- **Signals and capital allocation** — The optional `strategy_blocks` graph combines closing prices, simple moving averages, volatility and crossover signals. When instruments list at different times, the engine can keep each pre-listing allocation idle until its first scheduled open.
- **100% offline market data reuse** — Desktop and `--research` can reuse previously sealed MDBv3 bundles for backtests, parameter matrices and walk-forward analysis (WFA) with `data.sealed_bundle_reuse`. The engine verifies provenance, file hashes and the bundle seal. Missing, incompatible or altered data stops the run without contacting a provider.
- **Storage** — Cash and margin runs now keep `.in_progress.sqlite3` scratch journals in temporary storage. Saved run outputs were up to about 94.6% smaller in testing. All Parquet files are retained and legacy runs remain readable.
- **Windows desktop** — Eliminated the white flash at startup. Native controls, scrollbars and AI Copilot dropdowns share a dark theme with gold accents. Pages that run tasks now share a pale-gold sidebar spinner to show work in progress.
- **Strategy Composition** — The layout, charts and metric cards now match Strategy Performance. Fixed saved-strategy selection when the cache is empty, metric exports for results with a correlation matrix and negative-zero formatting.
- **Account details** — Pure Rust now serves cash and perpetual account details, including all five cash routes for valuation (`cash_valuation`), financial events (`cash_financial_events`), orders (`cash_orders`), fills (`cash_fills`) and trade cycles (`cash_trade_cycles`).
- **Parameter Matrix and WFA** — Preview how ranking rules and acceptance thresholds affect candidates before saving a template. WFA stops if the submitted strategy configuration or a referenced formula file changes.
- **Data diagnostics and result integrity** — Yahoo Finance OHLCV errors now identify the symbol, date, row index and cause. Saved results retain SHA-256 integrity checks after relocation.
- **Portable Windows x64 ZIP** — Extract the archive and run `lo2cin4bt.exe` at the top level. Four bundled AI research guides cover running backtests and WFA directly with `--research` without a desktop window or server. The engine and desktop gateway use pure Rust, with no Python or Node.js runtime dependencies.
- **Release verification** — 1,544 core, 88 desktop and 164 frontend tests passed, for a total of 1,796. All 28 Golden groups passed (G01–G28, 28/28).

## [2.4.0]

### 繁體中文

- **Windows x64 免安裝版**。`lo2cin4bt-v2.4.0-windows-x64.zip` 為 26.85 MiB，解壓縮後為 65.19 MiB，共 162 個檔案。內附 IDE 助手指引、四份研究 Skills 和 AI 操作手冊。完整解壓縮後雙擊 `lo2cin4bt.exe`，保留同目錄的 `engine_service_cli.exe`。
- **純 Rust 核心與桌面閘道**。介面使用 TypeScript 與 React。Rust 原生處理 71／71 條公開 HTTP API 路由，執行並發布 11／11 份內建策略及 11／11 份前向分析（WFA）設定，亦處理策略資金組合、所選候選重播、基準目錄及認證匯入。
- **原生券商行情**。Rust 透過 TCP 直接連接 Futu OpenD 與 IBKR TWS／IB Gateway，僅讀取歷史行情。使用者仍須啟動閘道並具備相應資料權限。
- **公式指標**。以可組合的 Rust 公式語言取代舊式指標外掛。可在計算欄位直接寫入公式，或引用 `workspace/indicators/custom/` 下的 JSON 定義。
- **功能異動**。舊版 `StatAnalyser`、Optuna 與穩健分群 WFA 已退役。原生 WFA 支援網格搜尋及固定規則滾動驗證。Rust 統計分析工具規劃於後續版本推出。
- **桌面介面**。`Ctrl+B` 切換導覽，`Ctrl+L` 開啟 AI Copilot。支援自備金鑰（BYOK）、即時探索模型及 Windows DPAPI 加密。76 則內建範例備註均有繁體中文翻譯。一鍵截圖由 Rust 透過 CDP 操作 Edge，亦可使用 Chrome 或指定 `LO2CIN4BT_BROWSER_EXE`。
- **發行驗證**。核心 1,535 項、桌面 71 項及前端 127 項測試通過，共 1,733 項。全新目錄驗證涵蓋 22 份設定、回測、參數矩陣、WFA、策略資金組合、Copilot 及 10 張 Edge 截圖。

### English

- **Portable Windows x64 release**. The 26.85 MiB `lo2cin4bt-v2.4.0-windows-x64.zip` expands to 162 files totaling 65.19 MiB. Includes IDE assistant instructions, four research skills and an AI manual. Extract everything and double-click `lo2cin4bt.exe`. Keep `engine_service_cli.exe` beside it.
- **100% Rust core and desktop gateway**. The UI uses TypeScript and React. Rust handles 71/71 public HTTP API routes, executes and publishes 11/11 bundled strategies and 11/11 WFA wrappers, and supports Compositions, selected-candidate replay, Benchmark Catalog and certified import.
- **Native broker history**. Rust connects directly to Futu OpenD and IBKR TWS or IB Gateway over TCP for read-only historical market data. A running gateway and data permissions are still required.
- **Formula indicators**. The composable Rust Formula Indicator DSL replaces plugin-based indicators. Write inline expressions or reference JSON definitions under `workspace/indicators/custom/`.
- **Retirements**. Legacy `StatAnalyser`, Optuna and robust-clustering WFA have been retired. Native WFA supports grid search and fixed-rule rolling validation. A Rust statistical analyser is planned for a future release.
- **Desktop tools**. `Ctrl+B` toggles navigation and `Ctrl+L` opens AI Copilot with BYOK, live model discovery and Windows DPAPI encryption. All 76 bundled example notes have Traditional Chinese translations. One-click screenshots use Rust and Edge CDP, with Chrome fallback and a `LO2CIN4BT_BROWSER_EXE` override.
- **Release verification**. 1,535 core, 71 desktop and 127 frontend tests passed, for a total of 1,733. Clean-directory verification covered the 22 catalogue entries, Backtest, Parameter Matrix, WFA, Composition, Copilot and 10 Edge PNGs.

## 2.3.0 - Simulated accounts and backtest analysis

Release date: 2026-12-06.

### 繁體中文

2.3.0 帶來模擬帳戶回測、獨立買入持有基準比較、已保存策略資金組合與股息再投資選項，並全面改善執行中心與總覽頁的載入與檢視體驗。

#### 主要新功能

- **模擬帳戶回測（現金與永續合約）**：可沿既有策略積木與設定執行模擬帳戶回測；永續合約範例改用 USDT 結算的 BTCUSDT，計入模擬手續費與資金費。
- **獨立買入持有基準帳戶**：可在設定中為現金、永續合約或多資產策略啟用獨立基準帳戶，計入模擬成本；既有結果可直接重用已保存資料補建基準，無須重跑主策略。
- **已保存策略資金組合（研究模式）**：可將多份已保存策略按權重組合並進行再平衡研究。再平衡總成本（手續費與估計滑點）由使用者自行輸入；各來源策略既有成本已反映於淨值內，不會重複扣除。
- **現金帳戶股息與公司事件**：可依來源提供的資料處理公司事件，並選擇將股息保留為現金或模擬再投資。

#### 介面與結果檢視改善

- **執行中心操作升級**：新增全選、反選與清除按鈕，並直接內建 11 份回測與 11 份前向分析（WFA）示範設定。
- **總覽與參數矩陣直達詳情**：總覽頁結果清單載入更快並準確顯示候選組數；可由總覽或參數矩陣直接開啟指定候選的回測結果，並以已平倉週期勝率篩選候選（零值與缺值分開顯示）。
- **逐筆紀錄與完整圖表**：回測頁可同時檢視訂單、模擬成交、完整交易週期、現金、持倉、成本、資金曲線、回撤與月度表。
- **大型永續研究先存摘要**：永續合約參數矩陣與 WFA 訓練可先保存摘要（Summary），需要時再依同一來源補看所選候選的詳細紀錄；現金帳戶 WFA 保留完整紀錄。
- **重播取消與跨市場時序保護**：跨市場策略依日期、可用時間與有效期限判斷訊號，避免提前使用未公開資料；候選重播若取消失敗，介面會明確報錯並容許重試。

#### 升級與使用須知

- **舊 BTCUSD 設定遷移**：既有本機 BTCUSD 設定與 WFA 副本不會自動切換市場或重算；研究 BTCUSDT 永續合約請選用新範例重新回測。
- **資料與缺值原則**：缺少必要報價、成本或股息資料時，系統會明示缺值或停止執行，不會自動下載補齊或補造數據。市場價格參考會另外顯示，不等同可交易的買入持有比較。
- **模擬邊界說明**：股息稅未建模，模擬再投資不等同券商股息再投資服務或實際到帳日；策略資金組合不自動推算滑點或換匯；跨市場範例的可用時間假設不代表已還原歷史當下資料狀態。
- **研究用途聲明**：內建 11 份回測與 11 份 WFA 示範須透過所選資料來源執行，新市場與參數網格請自行驗證（搜尋式 WFA 於樣本內選參、樣本外測試；固定規則採滾動驗證）。重播取消採協作檢查，不保證立即中斷進行中的單次操作。所有訂單、成交、成本與資金費均屬本機模擬研究，不代表券商報價或實盤成交，亦不保證盈利。

### English

2.3.0 introduces simulated-account backtests, independent buy-and-hold benchmark accounts, saved-strategy capital allocation research mode, and optional dividend reinvestment, alongside faster result loading and clearer inspection across Run Center and Overview.

#### Highlights

- **Simulated-account backtests (cash and perpetuals)**: Run simulated-account backtests through existing strategy blocks and settings. Perpetual-contract examples now use USDT-settled BTCUSDT with simulated trading costs and funding fees.
- **Independent buy-and-hold benchmark accounts**: Enable an independent benchmark account for supported cash, perpetual, and multi-asset configurations, including configured simulated costs. Existing results can reuse saved data to add a benchmark without rerunning the primary strategy.
- **Saved-strategy capital allocation (research mode)**: Combine saved strategies by weight with rebalancing analysis. Users enter total rebalancing fees and estimated slippage; source strategy costs are already reflected in each source NAV and are not deducted twice.
- **Cash-account dividends and corporate events**: Handle corporate events when the data source provides them, and choose whether dividends stay in cash or are simulated as reinvested.

#### Interface and Result Inspection

- **Run Center controls and built-in examples**: Added select-all, invert-selection, and clear controls, with 11 included backtest and 11 walk-forward analysis (WFA) examples ready to select directly.
- **Faster Overview and direct drill-down**: The Overview result selector loads faster and displays accurate candidate counts. Open any selected candidate directly from Overview or Parameter Matrix, and filter by closed-cycle win rate with zero values distinguished from missing values.
- **Detailed records and charts**: Inspect orders, simulated fills, complete trade cycles, cash, positions, and costs alongside equity, drawdown, and monthly charts.
- **Summary-first storage for large perpetual studies**: Perpetual Parameter Matrix and WFA training runs can store a Summary first and inspect detailed records for a selected candidate from the same source when needed. Cash-account WFA retains full records.
- **Replay cancellation and cross-market timing guards**: Cross-market strategies check dates, availability times, and age limits so unavailable signals are not used early. If a selected-candidate replay cancellation fails, the interface reports the error and allows retrying.

#### Migration and Limitations

- **Migrating legacy BTCUSD configs**: Existing local BTCUSD configs and WFA copies do not switch markets or recalculate automatically; select the new BTCUSDT examples and run a fresh backtest.
- **Missing data and benchmark clarity**: When required quotes, costs, or dividend records are missing, the system reports missing values or stops execution without auto-downloading or fabricating data. Market-price references are displayed separately and are not tradable buy-and-hold comparisons.
- **Simulation boundaries**: Dividend tax is not modeled, and simulated reinvestment does not reproduce a broker DRIP or actual payment dates. Capital allocation does not infer slippage or currency conversion automatically. Availability assumptions in cross-market examples do not establish historical point-in-time correctness.
- **Local research notice**: Run the 11 included backtest and 11 WFA examples through your chosen data source, and verify new markets and full parameter grids yourself (search-based WFA selects in-sample and tests out-of-sample; fixed rules use rolling validation). Replay cancellation is cooperative and cannot guarantee immediate interruption of an in-flight operation. All orders, fills, costs, and funding fees are local simulations, do not represent broker quotes or live execution, and do not guarantee profits.

## 2.2.1 - Adjusted Price Data Validation Fix

Release date: 2026-08-01.

### 繁體中文

- **經調整價格可以正常載入。** 使用 yfinance 的股息及拆股調整價格時，極微小的數值誤差不再被誤判為不合法，相關回測可以正常開始。
- **資料品質檢查仍然嚴格。** 真正不符合開高低收關係、缺失或無效的價格資料仍會令回測停止並顯示錯誤。

### English

- **Adjusted prices now load correctly.** Tiny numerical differences in yfinance dividend- and split-adjusted prices are no longer mistaken for invalid data, so affected backtests can start normally.
- **Data-quality checks remain strict.** Prices with genuinely invalid open-high-low-close relationships, missing values, or invalid values still stop the backtest with an error.

## 2.2.0 - Intraday And Multi-Timeframe Research

Release date: 2026-07-31.

### 繁體中文

本版本把 lo2cin4bt 由以日線研究為主，擴展成可以可靠處理分鐘、小時及其他周期的研究平台。資料時間、交易時段、成交先後、績效計算及畫面展示現採用同一套規則。

#### 主要升級

- **正式支援日內及多周期回測。** 策略可以使用 1 分鐘、5 分鐘、15 分鐘、1 小時、4 小時、6 小時、12 小時、日線及其他已聲明周期。日線來源毋須轉換；需要配合不同決策與成交周期時，系統會按設定處理，毋須建立另一套策略或回測流程。
- **高周期訊號可以在較低周期執行。** 例如策略可以等一小時資料完成後才確認訊號，再於下一個合資格的分鐘價格成交。訊號不會預先看到尚未完成的資料，減少回測結果因偷看未來而過度樂觀。
- **加入 Binance BTCUSDT 一分鐘雙均線範例。** 內建範例使用 10／20 期簡單移動平均線，並以完整一個月、43,200 個分鐘資金點作固定測試，供用戶檢查分鐘資料、成交、資金曲線及績效是否一致。
- **資料來源會先確認是否支援所選周期。** yfinance 只接受日線；Binance、Coinbase、FUTU 及 IBKR 會按各自已聲明的能力檢查請求。供應商不支援、資料缺漏、時間重複或先後錯亂時，回測會停止並列出原因，不會暗中改用另一個周期或資料來源。
- **分鐘策略會顯示完整日內資金曲線。** 畫面會保留每個分鐘或原始資料點的資金變化、買賣位置及時間，不會把整個交易日壓成一個點。日線策略則繼續顯示日線資金曲線。
- **新增日內最大回撤。** 用戶除了可以查看跨日最大回撤，亦可以看到同一交易時段內曾經出現的最大資金跌幅，更容易發現日終數字未能反映的日內風險。

#### 績效與交易時間

- **分鐘策略不會把每一分鐘當成一年化計算的一日。** 資金曲線仍保留完整日內變化；年化回報、夏普比率及其他需要按日比較的指標，會使用每個交易時段結束時的資金值計算，避免分鐘數量令年化結果被誇大。
- **交易時段長短會按實際市場日曆處理。** 美股正常交易日的 390 分鐘、半日市的 210 分鐘及夏令時間轉換都會按當日實際安排判斷。半日市不會被誤報為缺資料，資料亦不會跨過收市時間錯誤合併。
- **畫面會交代本次回測使用的時間資料。** 回測、績效、參數矩陣及前向分析頁會顯示資料周期、交易時段、時區、決策周期及成交周期，方便用戶確認策略實際如何運作。

#### 參數矩陣與前向分析改善

- **大型參數研究更穩定。** 使用大量分鐘資料及參數組合時，研究可以完成，並保留完整排名及排名最高候選的回測結果。
- **每組參數都會開啟自己的結果。** 排名、資金曲線及績效資料會保持一致，不會把一組參數連到另一組結果。
- **前向分析會按每個窗口分開選參數和測試。** 系統只用訓練期選參數，再把同一組參數放到下一段未見資料測試；畫面會開啟該窗口選中的結果。
- **指定結果缺失時會報錯。** 指標、回測、參數矩陣及前向分析頁不會因為指定結果不存在或載入失敗，便靜默改為顯示第一份結果，避免用戶在不知情下閱讀錯誤回測。

#### 介面與教學

- **操作畫面與教學已同步更新。** 執行中心、參數矩陣、前向分析、README、互動課程及疑難排解內容已配合分鐘回測、資料來源限制及新版功能更新。

#### 使用提醒

- 2.1.0 的舊結果如果缺少現行時間或年化資料，需要用 2.2.0 重新執行；系統不會猜測舊結果的缺失內容。
- lo2cin4bt 仍然是本機研究軟體，不會向券商提交訂單，回測結果亦不代表實盤交易授權。

### English

This release expands lo2cin4bt from primarily daily research into a platform that can reliably handle minute, hourly, and other timeframes. Data timestamps, trading sessions, execution order, performance calculations, and frontend charts now follow the same rules.

#### Major Upgrades

- **Intraday and multi-timeframe backtests are now supported.** Strategies can use 1-minute, 5-minute, 15-minute, 1-hour, 4-hour, 6-hour, 12-hour, daily, and other declared timeframes. Native daily data remains usable as-is, while different decision and execution timeframes can be combined without creating a separate strategy or backtest path.
- **Higher-timeframe signals can execute on a lower timeframe.** A strategy can wait for an hourly bar to finish, confirm the signal, and trade at the next eligible minute price. Incomplete future data is never exposed to the signal.
- **A Binance BTCUSDT 1-minute moving-average example was added.** The built-in SMA 10/20 example is locked to one complete month and 43,200 minute-level equity points, providing a stable reference for data, fills, equity, and performance.
- **Provider capability is checked before data is accepted.** yfinance is limited to daily data, while Binance, Coinbase, FUTU, and IBKR requests are checked against their declared capabilities. Unsupported periods, missing rows, duplicate timestamps, or out-of-order data stop the run with a clear error instead of silently switching provider or timeframe.
- **Intraday strategies now keep an intraday equity curve.** The frontend preserves each minute or source-data point together with trade markers and timestamps. Daily strategies continue to display daily equity.
- **Intraday maximum drawdown was added.** Users can review the largest loss within a trading session as well as the existing drawdown across the full backtest.

#### Performance And Market Time

- **A minute is not treated as a day for annualized statistics.** The detailed equity curve remains intraday, while annualized return, Sharpe ratio, and other day-comparable statistics use equity at the end of each trading session. This prevents minute counts from inflating annualized results.
- **Session length follows the actual exchange calendar.** A normal 390-minute US session, a 210-minute half day, and daylight-saving transitions are evaluated using the schedule for that date. Half days are not misclassified as missing data, and bars do not cross the market close.
- **Time settings are visible in the frontend.** Backtest, metrics, Parameter Matrix, and WFA pages show the data timeframe, session, timezone, decision timeframe, and execution timeframe used by the run.

#### Parameter Matrix And WFA Improvements

- **Large parameter studies are more dependable.** Studies using extensive minute data and parameter combinations can complete while retaining the full ranking and full backtest results for the highest-ranked candidates.
- **Each parameter set opens its own result.** Rankings, equity curves, and performance data remain aligned, so one parameter row cannot open another candidate's result.
- **WFA selects and tests parameters separately for each window.** Each window selects parameters from training data only, applies that selection to the next unseen period, and opens the result selected for that window.
- **Missing requested results now fail visibly.** Metrics, Backtests, Parameter Matrix, and WFA no longer switch to the first available result when a requested artifact is missing or cannot be loaded.

#### Interface And Guidance

- **The interface and guidance now match the new workflow.** Run Center, Parameter Matrix, WFA, the README, the interactive Lecture, and troubleshooting guidance were updated for intraday research, provider limits, and the current interface.

#### Usage Notes

- Results created by 2.1.0 that lack current time or annualization metadata must be rerun with 2.2.0. The system does not guess missing fields in old artifacts.
- lo2cin4bt remains local research software. It does not submit broker orders, and no backtest result authorizes live trading.

## 2.1.0 - Unified Rust Research Runtime

Release date: 2026-07-27.

### 繁體中文

本版本完成 2.0 beta 開始的 Rust 架構升級，並把重點放在回測可信度、執行速度及使用體驗。以下內容以用戶可感受到的改變為主。

#### 主要升級

- **所有受支援策略改用同一個 Rust 回測核心。** 單次回測、參數矩陣（Parameter Matrix）、前向分析（WFA）及滾動驗證不再各走不同程式路線，結果更一致，新策略亦更容易加入平台。
- **增加可重用的策略積木及技術指標。** 用戶可以組合選股、擇時、資產配置、日曆事件、配對／價差、多腿事件、多空輪動，以及 EMA、RSI、MACD、布林通道、波動率和標準分數等條件。
- **增加月度多空輪動能力。** 回測時可以按排名買入強勢資產、賣空弱勢資產，控制總曝險與淨曝險，並把借貨成本計入回測。
- **增加八個公開內建策略範例。** 用戶可以試用 QQQ 均線穿越、BTC 日曆效應、月度避險、配對價差、選股擇時、板塊多空輪動、動能輪動與固定配置策略。
- **增加一鍵截圖匯出。** 用戶可以一次保存資金曲線、策略表、參數矩陣、回測摘要、風險診斷、再平衡、資產貢獻及配置變化，方便研究記錄與分享。
- **增加中文先行的互動課程及專案 AI 技能（Skill）。** 用戶可以跟隨學習路線理解回測、指標、前向分析和執行中心，也可以讓 AI 協助建立設定及解讀結果。

#### 體驗改善

- **前端統一由 `http://127.0.0.1:2424/` 提供。** 用戶不再需要判斷應該開啟哪一個開發伺服器或連接埠，所有正式頁面都使用同一條啟動路線。
- **大型參數矩陣的工作排程已改良。** 大型工作不再長時間佔用全部容量，其他較小回測可以獲得執行機會，而完整候選結果仍會按設定保留。
- **策略名稱及摘要改為從標準設定產生。** 回測清單會顯示日期、資產、策略概念、工作流程及簡短執行識別碼，用戶更容易分辨不同結果。
- **回測輸出及刪除流程已統一。** 刪除一個回測時，平台會一併清除相關狀態、圖表、截圖及審閱產物，避免舊資料繼續出現在前端。
- **交易時間及成本假設已標準化。** 收市後確認的訊號會在下一個合資格時段執行，公開範例亦統一使用 `0.1%` 交易費率，減少前視偏差及過度樂觀的結果。

#### 問題修正

- **修正多項績效數據顯示 `n/a` 或錯誤數值的問題。** 年化回報、夏普比率、最大回撤、卡瑪比率、換手率、交易、再平衡、資產貢獻、配置及風險診斷現在都讀取同一份已驗證結果。
- **修正基準比較及交易標記。** 基準按鈕和基準回報恢復運作，入場／出場標記會直接顯示在資金曲線，而且預設關閉，不再產生一張重複圖表。
- **修正策略比較的預設顯示。** 比較頁預設顯示首三名策略，資金曲線預設只顯示一個策略，避免大量線條令圖表難以閱讀。
- **修正參數矩陣、熱圖及前向分析頁面的空白與排版問題。** 候選資料、熱圖及 WFA 結果可以正常顯示，長名稱、卡片和表格亦不再超出畫面。
- **修正前向分析重複計算相同樣本外（OOS）區間。** 相同測試只會執行一次並由相關候選共用，保留原有結果內容之餘縮短等候時間。
- **修正長頁面截圖問題。** 匯出的指標及配置截圖現在會保持一致背景，不再在分段位置出現顯示問題。

#### 架構整理與驗收

- **移除已由 Rust 取代的 Python 回測器、舊設定映射及策略專屬執行路線。** 平台不再同時維護兩套會產生不同結果的回測邏輯，舊設定及舊結果需要按 2.1 格式重新執行。
- **所有結果增加強制驗證關卡。** 未通過資料、帳務及結果完整性檢查的回測不會交給績效頁或前端，降低錯誤結果被當成有效研究證據的風險。
- **更新黃金測試（golden test）及完整驗收套件。** 測試現已覆蓋前視偏差、固定排序、帳務、借貨成本、介面合約、前端頁面及乾淨環境回測，讓後續改動更容易發現結果退化。
- **公開版本移除私人策略、回測結果、生成輸出及內部維護資料。** GitHub 用戶只會取得產品所需的程式、範例和文件，不會包含擁有者的私人研究內容。
- **本版本仍定位為本機研究軟體。** 平台不會向券商提交訂單，也不會把任何回測結果視為實盤交易授權。

### English

This release completes the Rust architecture upgrade started in the 2.0 beta, with a focus on backtest reliability, execution speed, and usability. The notes below describe changes users can see and use.

#### Major Upgrades

- **All supported strategies now use one shared Rust backtest engine.** Single backtests, Parameter Matrix, WFA, and rolling validation no longer follow separate execution paths, producing more consistent results and making new strategies easier to add.
- **Reusable strategy building blocks and technical indicators were added.** Users can combine selection, timing, allocation, calendar events, pair/spread, multi-leg, and long/short rotation logic with EMA, RSI, MACD, Bollinger Bands, volatility, z-score, and other fields.
- **Monthly long/short rotation is now supported.** Backtests can rank assets, buy the strongest, short the weakest, control gross and net exposure, and include borrow costs.
- **Eight public built-in strategy examples were added.** Users can try QQQ moving-average cross, BTC calendar effects, monthly hedging, pair spread, selection/timing, sector long/short rotation, momentum rotation, and fixed-allocation strategies.
- **One-click screenshot export was added.** Users can save equity curves, strategy lists, parameter matrices, summaries, risk diagnostics, rebalances, asset contributions, and allocation changes in one action.
- **A Chinese-first interactive Lecture and project AI Skills were added.** New users can follow a guided path through backtests, metrics, WFA, and Run Center, or ask AI to help create configs and interpret results.

#### Experience Improvements

- **The frontend now has one supported address at `http://127.0.0.1:2424/`.** Users no longer need to choose between development servers or ports because every production page follows the same startup route.
- **Scheduling for large Parameter Matrix jobs was improved.** Large jobs no longer occupy all capacity for long periods, allowing smaller backtests to progress while full candidate results remain available when requested.
- **Strategy names and summaries now come from canonical config metadata.** Result lists show the date, assets, strategy concept, workflow, and short run identity, making different runs easier to recognize.
- **Backtest output storage and deletion were unified.** Deleting a run now removes its status, charts, screenshots, and review artifacts together, preventing stale data from reappearing in the frontend.
- **Trade timing and cost assumptions were standardized.** Signals confirmed at the close execute on the next eligible session, and public examples use a `0.1%` transaction fee to reduce look-ahead bias and overly optimistic results.

#### Bug Fixes

- **Missing or incorrect performance values were fixed.** Annualized return, Sharpe, drawdown, Calmar, turnover, trades, rebalances, contributions, allocations, and risk diagnostics now read the same validated result.
- **Benchmark comparison and trade markers were fixed.** Benchmark controls and returns work again, while optional entry and exit markers appear on the equity chart and remain off by default instead of creating a duplicate chart.
- **Default strategy comparison views were fixed.** The comparison page shows the top three strategies by default and the equity chart starts with one strategy, reducing visual clutter.
- **Blank and overflowing Parameter Matrix, heatmap, and WFA panels were fixed.** Candidate data, heatmaps, and WFA results now render correctly, while long names, cards, and tables stay inside the layout.
- **Repeated WFA work for identical out-of-sample windows was fixed.** Matching candidates now share one OOS calculation, preserving the same outputs while reducing waiting time.
- **Long-page screenshot issues were fixed.** Exported metric and allocation images now keep a consistent background across capture boundaries.

#### Architecture Cleanup And Validation

- **Python backtest engines, legacy config mappings, and strategy-specific execution paths superseded by Rust were removed.** The platform no longer maintains two result-producing implementations, and old configs or outputs must be rerun using the 2.1 format.
- **A mandatory result-validation gate was added.** Backtests that fail data, accounting, or completeness checks cannot reach metrics or the frontend, reducing the risk of treating invalid output as research evidence.
- **Golden tests and the full acceptance suite were expanded.** Coverage now includes look-ahead prevention, deterministic ordering, accounting, borrow costs, interface contracts, frontend routes, and clean-environment backtests, helping future changes catch result regressions.
- **Private strategies, backtest outputs, generated artifacts, and internal maintenance data were removed from the public release.** GitHub users receive only the product code, examples, and documentation, without the owner's private research material.
- **This release remains local research software.** It does not submit broker orders or treat any backtest result as authorization for live trading.

## 2.0.0 - Public Baseline

Release type: initial public GitHub baseline for the 2.x line.

### Added

- Browser-first FastAPI + React app at `http://127.0.0.1:2424/`.
- One persistent Rust engine service for every supported strategy profile and
  workflow.
- Mandatory Rust result validation before metrics, PlotBundle, API, or frontend
  consumption.
- Canonical EngineRequest, MarketDataBundle, CanonicalResultBundle, Rust
  metrics, and PlotBundle contracts.
- Run Center for local backtest and WFA batch execution.
- Metrics Overview page for ranking and filtering strategy rows.
- Backtests page with equity, benchmark, drawdown, trade/event rows, holdings,
  allocation changes, asset contribution, turnover, costs, and risk diagnostics.
- Parameter Matrix for structured `parameter_domains`.
- WFA dashboard with selected optimum rows and OOS evidence separation.
- Rolling validation path for fixed strategies.
- AI-readable review packs under `outputs/app/ai_review/{run_id}/`.
- Repo-local Codex skill under `skills/lo2cin4bt/`.
- Beginner-first Lecture learning map, terminology guide, manual and Agent
  routes, expected-result troubleshooting, persistent checklists, copy actions,
  progress navigation, and zoomable Mermaid diagrams.
- Release guard tests for skill docs, frontend field coverage, stale public docs,
  workspace boundaries, and broker safety wording.
- Release CI gates for Python regression, Rust tests and release binaries,
  Ruff, mypy, consistency audit, doctor, deterministic contract generation,
  production frontend build, and port 2424 Playwright routes.
- Bundled Shippori Mincho frontend font files for local runtime consistency.

### Changed

- Replaced older UI/runtime flow with the app-managed `outputs/app/` contract.
- Moved result-changing calculations to the shared Rust engine; Python remains
  the control plane for orchestration, transport, provider access, and artifact
  management.
- Moved active public config style to `strategy_run`.
- Standardized strategy labels for strategy tables.
- Clarified benchmark labels such as same-symbol buy-and-hold vs explicit SPY.
- Improved frontend load performance through payload compression/cache and
  route-level UI code splitting.
- Updated workspace policy: user configs and datasets are local or distributed
  outside GitHub by default.

### Removed From Public Release

- Public legacy vector/sequential plotter runtime surfaces.
- Tracked local workspace strategy/feature JSON files.
- Runtime output snapshots and generated chart payloads.
- Old root `assets/` CSS files that were no longer part of the active frontend.

### Safety Notes

- lo2cin4bt remains local research tooling.
- No result authorizes live trading.
- FUTU / IBKR support is optional market-data gateway work only; no order
  placement workflow is part of this release.
- Old artifacts that lack current fields should be rerun, not mixed into final
  validation evidence.

See also:

- `docs/QUALITY_GATES.md`
