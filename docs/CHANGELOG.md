# Changelog

## 開發中 — 多策略資金配置（開發版介面已接通，未發布）

- 重複回測版本改用已保存、正規化 `strategy_run` 正式執行內容雜湊作系列身份；明確排除顯示標題、建立日期及文件備註等非計算欄位，不再以顯示標題或設定檔名去重。策略組合來源預設只列每個相同執行設定系列的最新已提交結果，可展開全部歷史版本；歷史檔案及既有組合的精確 `run_id`／候選引用保持不變。缺失、損壞或流程不一致的設定快照會保持獨立，絕不猜測合併。
- 策略組合來源改為勾選時即作正式相容性核對：有效來源才會進入已選清單；缺完整資產帳本、實際持倉或來源證據的舊回測會保持未勾選，並提示用現版本重跑，避免最後按「加入」才整批無效。策略／參數搜尋忽略分隔符、空格及大小寫；單一候選明示為「固定配置（無參數矩陣）」並隱藏無意義的候選搜尋欄。
- 修正組合候選目錄漏讀精簡結果的參數：共用讀取器核對正式候選設定與矩陣摘要，恢復全部已存參數、策略標題及 `key = value` 搜尋；拒絕身份／數值衝突，不從識別碼猜值，亦不放寬組合來源准入。固定配置與參數缺失明確區分。
- 策略選擇新增跨批次／跨頁「已選清單」，顯示策略、參數與批次，支援逐項移除、勾選批量移除及清空；原卡片勾選與各批次已選數同步更新。大畫面並排顯示，窄畫面可切換清單，不新增回測刪除或資料計算路徑。
- 策略組合改用獨立選擇視窗：跨批次／分頁勾選參數、窄畫面分步選取、來源逐一核對後整批加入、關閉取消查詢；主頁集中配置、平均分配、摺疊進階設定與固定合計操作列，不改動計算核心。
- 新增純 Rust 初始配置／定期再平衡核心、明確時間聚合、額外費用守恆、來源交易筆數統計與相關性分析。
- 抽出舊回測及新組合共用的 NAV 績效與統計基本運算。
- 共用回測刪除入口新增持久化來源引用保護，包含執行中預留及已保存引用。
- 共用 Rust 權重會計新增資產開平倉週期及成交帳本、逐步盈虧核對、三份共用 Parquet 與候選身份／列數／雜湊保護。
- 修正 timeline 多資產同時成交時，交易明細重複列入整次調倉費用的問題；依各資產成交比例分攤，不更改原資金曲線。
- 全量與串流結果匯出共用標準 UTF-8 Parquet 寫入器，避免文字欄型不相容令下游無法按候選篩選；新增帳本完整性及跨語言讀取驗收。
- 排名策略共用結果補齊正式候選 locator；全量結果讀回及再次匯出保留帳本三表，並拒絕遺失已聲明的證據表。
- 新增組合已提交來源轉接、既有 Rust 服務 operation、八份完整 Parquet／原子發布及同一條 FIFO 排程；不把完整曲線傳成巨大 JSON。
- 原會計核心新增逐時點實際持倉證據；新增同檔前後雜湊、時間完整性、取消與引用生命週期驗收。金融 golden 基準保持不變，結果 hash 因新增證據更新。
- 共用帳本再增加逐估值 P&L Parquet（合共四表），逐持倉／逐估值核對原 NAV；組合使用當時實際策略份額換算交易盈虧，完整保存第九份組合資料表。
- 資金加權 profit factor、金額勝率、總盈利／虧損已接線；未平倉、跨邊界盈虧及外層費用分列，保留原來源交易統計，不把百分比相加、不重複扣費、不假裝已換匯。
- 新增「策略資金組合」頁：搜尋全部正式候選參數、100% 配置、初始配置／定期再平衡、費用及滾動配對，確認後交給既有逐一排程。
- 新增已驗證的來源及結果 API、九表完整分頁／Parquet 下載、資金與曝險圖、相關性及原候選跳轉。缺值保留原因；不把抽樣曲線用作績效來源。
- 補齊本地介面、離頁圖表回收、檔案大小與隔離 Rust→API→瀏覽器驗收。原回測候選不在總覽前20名或最近目錄時，明確跳轉不會改選其他候選。
- **範圍限制**：尚未完成全部真實歷史／最大規模測試、全部舊回測指標與圖表等價、組合基準選取及正式 FX。現有證據不完整的舊結果必須明確拒絕；不以零或假資料補齊。

## v2.3.0 architecture hardening (2026-08-12)

- Updated Lecture, AI guidance, and repo-local agent instructions to describe the single descriptor-to-Rust MDBv3 atomic-seal route and the completed Phase 14–20 architecture work.

- Retired the old direct-target position action and consolidated external-data
  strategies on one backtester-owned `position_decision` route.
- Moved process transport and shared provider/timeframe contracts into neutral
  `runtime_transport` and `runtime_contracts` packages, removing circular
  package dependencies and obsolete bridge modules.
- Added exact Rust runtime-route classification, v3-only provider authority,
  a single CSV/Parquet/XLSX execution handoff, and closed raw-ingress validation.
- Hardened the local app to loopback hosts, same-origin mutations and
  WebSockets, browser security headers, and structured API errors.
- Made Rust startup readiness separate from request deadlines and added bounded
  stderr draining so cold compilation cannot deadlock the service pipe.
- Removed the second market-data file read: the batches validated by MDBv3
  replay are now the exact in-memory batches consumed by the backtester.
- Made calendar, pair-spread, overlay and reset-timer routing mutually
  exclusive and fail-closed instead of depending on route priority.
- Split canonical Arrow hashing, runtime table access, loader seal handoff and
  strict payload JSON serialization into focused internal modules without
  changing public interfaces.
- Completed the Phase 18–20 decomposition: Rust execution and MDBv3 data cores
  are thin facades over cohesive modules, while their public APIs remain stable.
- Removed certification tests for deleted Python provider/frame projection
  routes and replaced them with active connector and retired-name gates, so
  there is only one production market-data path.
- Made stale scratch recovery idempotent under concurrent Windows workers by
  locking ownership before marker inspection and accepting already-completed
  cleanup as success.
- Historical release-candidate evidence (2026-08-13 snapshot): Python 1344
  passed, Rust full serial and parallel passed, Golden 26/26, frontend production
  build and all static gates passed. These counts do not certify later changes;
  final release acceptance must be repeated for the exact version being shipped.

All notable project changes should be recorded here.

Version policy follows `MAJOR.MINOR.PATCH`:

- PATCH: bug fixes, typo fixes, docs corrections, test-only fixes.
- MINOR: meaningful user-facing feature changes.
- MAJOR: large compatibility-breaking changes.

## 2.3.0 - Larger Intraday Research And Multi-Market Signals

Status: Draft / Unreleased.

Release date: TBD.

### 繁體中文

2.3.0 是「新研究能力＋效能及架構改善＋問題修正」，不是純修補版。
以下新增項目以已記錄的 2.2.1 為比較基準；未有獨立版本快照的中間
本機修補版，不另行推定其功能歸屬或發布日期。

#### 新增功能

- **來源市場獨立計算與跨市場訊號配對。** 外部參考資料可指定固定時間窗，計算欄位可在來源市場的原始時間線上計算，再按資料可用時間配對到交易市場。例如先計算 KOSPI 自己的日報酬，再用它決定 SNDK 的持倉方向；不會先補成美股日期再計算韓股報酬。
- **跨市場同一交易時段的動態多空持倉。** 共用 `position_decision` 積木可把正／負／零訊號分別轉成做多／做空／空倉；缺失或不合資格的資料不採取動作。有效訊號須在目的市場開市前截止時間可用且未過期，才可開市進場、同一時段收市平倉，並計入雙邊成本；休市、過期或遲到訊號不沿用（no-carry）。這是新增的跨市場時序組合，不是第一次支援一般做空。
- **新增正式研究範本。** 包括 BTCUSD 1 分鐘 SMA 參數矩陣及 WFA（110 組參數）、BTCUSDT 跌幅 2–5%（每次 0.1%）× 持有 1–20 根 K 線的矩陣及 WFA（620 組），以及 KOSPI→SNDK 同一交易時段方向策略。這些是可初始化的設定範本，不代表所有資料供應者在任何日期都可提供所需資料。

#### 效能、架構與操作改善

- **大型分鐘線研究採用分批處理。** 資料逐批讀取、檢查及封存；矩陣候選以有界批次計算摘要，再按保留設定重播詳細結果。620 組範本保留全體排名並重播前十名，WFA 則保留所選訓練候選再做樣本外測試；不是首次加入 Parameter Matrix 或 WFA。
- **統一 Rust 資料核心及責任邊界。** MDBv3 集中處理時間、交易時段、參考資料資格、驗證與完整封存；回測使用已驗證的資料批次，避免驗證後重讀另一份資料。大型模組按責任拆分，保留同一正式入口，移除循環依賴及互相重疊的執行路線。
- **結果保存及載入控制資源用量。** 以共用 Parquet 結果表、正式候選索引及共用圖表資料減少重複存取和大型 JSON 複製；完整記錄可分頁讀取，圖表載入量有界。計算指標仍使用完整資料，不能以畫面摘要代替。
- **操作提示及預先檢查更清楚。** 進度加入電腦本地時間、子步驟、資料頁數／列數及失敗位置；執行前檢查策略積木組合及輸出能力，缺少支援時明確拒絕。批次提交的工作按次序執行，日誌按工作區分。
- **本機與瀏覽器安全加強。** 限制本機服務存取及請求來源，保留檔案完整性檢查；離開頁面釋放圖表，並以檔案大小與記憶體驗收防止資源用量退步。維持本機 Plotly，不加入外部 CDN 或第二套圖表框架。

#### 問題修正與既有功能恢復

- 修正候選結果位置、識別碼、資料表及指標交接不一致，避免回測完成後仍在驗證、績效匯出或前端載入失敗。
- 修正 WFA 執行前檢查與實際窗口執行混淆，以及日內參考資料時間驗證問題。
- 修正持倉、訊號、配置變化及資產貢獻已保存但畫面漏讀，並把完整配置歷史與表格當頁資料分開。
- 修正分鐘觀察數被標示為回撤日數；明確區分完整執行時間線、交易時段績效及組合區段盈虧，不能冒充單一資產平倉交易統計。
- 完整原始資料仍可用時，舊版顯示快取可由已驗證來源重新產生，不必重新回測；真正缺少或損壞的來源仍會明確報錯。

#### 版本及驗收邊界

Rust 回測／績效計算、Parquet、持倉與資產貢獻、Parameter Matrix 及 WFA
在舊版已存在；分鐘／多周期研究及日內資金曲線在 2.2.0 已加入。
恢復這些功能屬問題修正，不列作 2.3.0 首創。來源資料可用延遲如果是
範本假設，不能宣稱已證明歷史逐時點正確。正式發布仍須對最終版本重新驗收；
本紀錄保持未發布狀態，不代表已上傳 GitHub，也不代表實盤交易支援。

### English

2.3.0 combines new research capabilities, performance/architecture improvements,
and fixes. New items are compared with the recorded 2.2.1 baseline. Feature
ownership and release dates are not inferred for intermediate local patch
versions without a separate snapshot.

#### Added

- **Source-domain computation and cross-market signal alignment.** External reference data can declare a fixed source window; computed fields operate on the original source timeline before availability-based alignment to the execution market. For example, KOSPI returns are computed on KOSPI sessions before driving SNDK decisions, not on a forward-filled US timeline.
- **Cross-market same-session dynamic positions.** The shared `position_decision` block maps positive/negative/zero signals to long/short/flat, with no action for missing or ineligible data. Eligible evidence must be available by the pre-open cutoff and within its age limit; positions open and flatten within the destination session with both trading legs costed. Closed-market, stale or late signals are not carried forward. This extends cross-market timing combinations, not short-selling in general.
- **New research templates.** BTCUSD 1-minute SMA Matrix/WFA (110 candidates), BTCUSDT 2–5% drops in 0.1% steps with 1–20 bar holds (620 candidates), and KOSPI-to-SNDK same-session direction. Templates can be initialized locally; they do not guarantee every provider/date combination supplies the required data.

#### Improved

- **Bounded large intraday studies.** Data ingress and candidate summaries are processed in batches, with detail replay governed by retention settings. The 620-candidate example retains every ranking row and replays the top ten; WFA retains the selected training candidate before OOS testing. Matrix and WFA themselves predate this release.
- **Shared Rust data kernel and cohesive modules.** MDBv3 owns time/session semantics, reference eligibility, validation and atomic sealing. Execution consumes the verified batches without reopening a different copy. Focused modules preserve the public entry while removing circular dependencies and overlapping routes.
- **Bounded storage and delivery.** Shared Parquet tables, canonical candidate indexes and shared chart objects reduce redundant reads and large JSON copies. Full records remain pageable and charts have bounded delivery; metrics still use complete source data.
- **Clearer progress and early admission.** Progress includes local computer time, substeps, page/row counts and failure locations. Strategy combinations and output capabilities are checked before execution. Submitted jobs run in order with separate logs.
- **Local/browser safety.** Local access, request-origin checks and artifact integrity are enforced. Charts release resources on page exit and build/memory gates guard regressions; the application keeps local Plotly without a CDN or another chart framework.

#### Fixed

- Candidate locators, identities, tables and metric handoffs that caused completed simulations to fail validation, export or frontend loading.
- WFA admission confused with actual window execution, and intraday reference timing validation.
- Saved holdings, signals, allocation changes and contributions missing from views; whole-history allocation charts no longer depend on the current table page.
- Minute observation counts labelled as drawdown days. Execution time, session-based performance and portfolio interval outcomes are distinguished; intervals are not relabelled as closed asset trades.
- Stale display caches can be rebuilt from intact verified originals without rerunning the backtest. Missing or corrupt original evidence still fails explicitly.

#### Release boundaries

Rust backtesting/metrics, Parquet, holdings/contributions, Matrix and WFA already
existed; intraday/multi-timeframe research and intraday equity arrived in 2.2.0.
Restoring them is a fix, not a new 2.3.0 feature. Assumed source-availability lag
is not proof of historical point-in-time correctness. Final acceptance must be
repeated for the exact release. This remains an unreleased record, not proof of
a GitHub publication or live-trading capability.

### Evidence / 核對入口

- [來源市場計算欄位測試](../tests/test_v230_phase4_source_domain_computed_fields_red.py)
- [跨市場同一時段動態持倉測試](../tests/test_v230_phase4_dynamic_target_same_session_action_red.py)
- [110 組矩陣／WFA 範本測試](../tests/test_v230_phase3_matrix_wfa_examples.py)
- [620 組分鐘線研究測試](../tests/test_v230_phase4_large_minute_matrix_wfa.py)
- [共用結果讀取及資料完整性測試](../tests/test_indexed_detail_projection.py)
- [目前架構及責任邊界](../skills/lo2cin4bt/references/runtime-architecture.md)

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
