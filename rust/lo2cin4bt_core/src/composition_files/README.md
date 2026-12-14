# 已儲存策略組合：檔案／服務邊界

這個模組將完整、可核對的已回測結果接到 `composition` 純計算核心。
它不是第二個回測引擎，也不下載行情、不再次執行原策略。

## 責任分工

```text
Rust 桌面排程器 → 來源及候選身分核對 → 共用引擎服務
  → io → source → composition → publish
  → 結果驗證與正式發布
```

- `io.rs`：來源路徑、同一開啟檔案前後雜湊、Arrow 型別、列數及讀取資源限制。
- `source.rs`：正式市場收市／可用時間、完整日曆格點、候選交易帳本及實際持倉。
- `publish.rs`：固定型別的九份完整 Parquet、manifest、取消清理及目錄原子提交。
- [來源核對](desktop/sources.rs)與[桌面服務](desktop.rs)負責候選身分、來源及提交。
- [桌面排程器](../../../../desktop/src-tauri/src/scheduler/composition.rs)負責接收本機請求、核對提交及排程。
- [結果查詢](../../../../desktop/src-tauri/src/read_side/compositions.rs)處理已核對的結果分頁、圖表及下載。

## 正式來源

只接受 `ResultPackageStore` 已提交的 `single_backtest`／`parameter_matrix` 候選。
來源不是總覽前 20 名，不是抽樣曲線，也不是未提交目錄內搜尋到的任何 Parquet。
候選可由正式完整 bundle 或 `candidate_detail_index.v1` 定位；依契約形狀處理，沒有按策略名稱的特例。

身份由 run ID、canonical candidate ID、已驗證 result hash、整份 resolved config 的 SHA-256、MDB v3 seal identity 組成。
`parameter_hash` 故意涵蓋整份 resolved config，包括參數及策略語義，而非只涵蓋參數名稱。
執行會再次核對選取時身份；變動要求重新選取，不靜默換來源。

必須有七個資料角色：完整 execution NAV、execution rows、正式 session windows、asset trade/fill/summary/pnl ledger。
逐估值 P&L 表必須逐列核對來源 NAV，並按正式時間解析後交由純計算核心完成金額歸屬。
一日執行週期可使用每日核心正式 `equity_curve` 作 execution NAV，但仍逐列核對完整 execution clock；
分鐘／小時來源不可退回每日統計曲線。

三個會計核心在完整估值列輸出 `Observation_basis=post_execution_drifted_weights.v1`、
`Actual_weight_<asset>`、`Actual_cash_weight`。這是該時點核算後實際權重，不是上次指令的目標。
新欄位納入原有完整結果雜湊；原資金曲線、成本、交易筆數及指標基準不因新增證據而更改。
來源必須聲明 normalized-equity 模型與計價幣別；這是可分割策略 NAV 單位的研究模型，不是實際股數或換匯。

## 時間規則與限制

- 本檔案入口目前接受固定秒／分鐘／小時（不超過一日）及正式一日 session close。
- 需要 `bar_close`、`left_open_right_closed`、`availability_policy=bar_close`。
- 不接受不完整最後一根 bar、多日／週／月執行 bar 或自訂非時間 bar；以 capability failure 明確拒絕，不能猜測。
- Arrow UTC 時間保持毫秒整數；奈秒／微秒必須可精確轉成毫秒，不能無聲截斷。
- 相同時間的全部資產必須齊全且可用時間一致。每個預期執行 bar 必須存在；不使用零回報補洞。
- 只有正式 session windows 所證明的休市時間才可延續最後已知 NAV 至下個可用時間之前；不得延長到來源終點之後。
- `open` 成交對應該 bar 起點；`close` 對應正式終點；checkpoint 核心的 `rebalance` 是該 checkpoint 的 post-return close。
- 不平均分鐘回報；按最大來源週期取當時已可用 NAV，由純 Rust 核心複利串接。

## 輸出及失敗保護

`strategy_composition_bundle.v1` 保存配置、初始整數權重、所有來源身份／幣別、來源檔案 hash、
統計口徑、完整性證據、每份檔案 hash／大小／列數。完整九表：

1. `composition_equity`：資金、收益、外層費用、多空／現金曝險。
2. `composition_sleeves`：每個來源的資金、漂移權重、標準化來源 NAV、盈虧貢獻。
3. `composition_assets`：穿透後資產權重。
4. `composition_transfers`：策略子帳戶再平衡轉移。
5. `composition_calendar`：月／年回報。
6. `composition_correlations`：全期相關、同虧及同回撤比例。
7. `composition_rolling`：選取配對的逐期滾動相關。
8. `composition_trades`：完整共同期間的已平倉來源交易，保留來源索引。
9. `composition_trade_attribution`：按實際策略份額換算的逐週期金額；已平倉／跨邊界／未平倉分列。

manifest 的 `cash_attribution` 分列金額統計、外層費用及資金核對；不把來源百分比加總成 profit factor。

時間、來源索引及樣本數使用 Int64，金融數值使用 Float64，缺值保留原因。
引擎回傳的參照為 `strategy_composition_bundle_ref.v1`，狀態為 `artifacts_ready`，不是前端的「完成」。
控制面驗證所有輸出後才原子發布 committed package 並保留來源引用。
發布同時核對 producer expected hash／size，防止驗證完成後、正式提交前的檔案改動被接受。
若提交後 registry 更新失敗，狀態為 `recovery_required`，來源引用不釋放。
提交前取消／失敗不產生已提交結果；Rust 未完成暫存目錄會清除。
若檔案已寫入但正式提交失敗，封閉檔案可能保留在該失敗 run；不會被當成可用結果，供後續顯式清理。

取消回呼會要求取消該 Rust request，等終態後才釋放排程／來源引用；不為組合加運算時限。
只有 `timeout=None` 代表無經過時間限制；`0` 在既有 transport 代表一秒，禁止用作「無限制」。

## 資源與啟用門檻

來源上限 32。請求上限 128 KiB，結果 manifest 上限 208 KiB，指定期間分析 manifest 上限 336 KiB，
兩者均已預留 80 KiB 給[每日相關性矩陣](../composition/README.md#策略相關性矩陣)。
總覽 `GET /api/app/compositions/{run_id}` 按已提交套件的相對路徑及 SHA-256 核對整份 manifest，
再檢查矩陣大小、對稱性及配對索引。舊結果沒有矩陣時不會重算。
每個控制檔 16 MiB、候選索引 4 MiB／5 萬列／解碼 32 MiB、
每來源表 2 GiB／1000 萬實體列、400 萬 selected cells／128 MiB 文字、單 row group 解碼 256 MiB 限制。
純計算核心另有 200 萬完整來源 NAV／25 萬對齊格點限制。
超限是明確拒絕，不取摘要代替、不自動砍掉歷史。

桌面版前端選取／視覺化及分頁查詢已接通。來源盈虧歸屬與 capital-weighted profit factor
使用研究指數金額，不聲稱已換匯現金。隔離 UI 驗收不代替全部真實歷史來源／最大規模驗收。
未選基準、正式 FX、巢狀組合及全部原回測圖表等價仍不在已完成承諾內。
僅供研究及軟體驗證，不是交易建議。

## HTTP 與瀏覽器邊界

- `GET /api/app/compositions/catalog`：完整已提交來源／組合目錄，10/20/50 分頁。
- `GET /sources/{run_id}/candidates`：全部候選及 resolved 參數；不限制 top-N。
- `GET /sources/{run_id}/selection`：核對選取身份／能力，只回傳 metadata。
- `POST /api/app/compositions`：128 KiB 內的嚴格版本化配置；前置身份驗證後保存至
  `workspace/compositions/`，交給既有 FIFO；同一來源身份執行時再次核對。
- `GET /{run_id}`、`/charts`、`/tables/{role}`、`/tables/{role}/download`：
  只讀 committed manifest 和固定九角色，禁止跨目錄、Windows 裝置名／ADS 及未提交檔案。
  除第一行外，以上路徑都位於 `/api/app/compositions` 前綴。
- 一頁最多50列／512 KiB；Arrow批次512列，row group解碼上限64 MiB；
  讀表先在相同 descriptor 核對全檔 hash，再只解碼該頁相交的 row groups。
- 圖表保留首尾完整時間組，最多1500 NAV點、6000策略點、6000滾動配對點。
  此限量只影響顯示密度；金融指標及完整九表不截斷。
- 使用現有本地 Plotly；離頁取消查詢、移除圖表及 query cache，不新增 CDN 或圖表框架。

G17 可獨立測試核心與桌面。要跨兩個程式核對同一份正式結果，可在兩次測試設定相同的
`LO2CIN4BT_G17_FIXTURE_DIR`，指定與系統暫存目錄同一磁碟、尚未存在的測試資料夾。
先跑核心測試，發布並搬移合成組合，再跑桌面測試，核對總覽回應及竄改後的拒絕行為。
指定目錄會保留測試結果，請放在原始碼目錄以外。

請參閱[原生測試](tests.rs)、[前端測試](../../../../plotter/web/e2e/composition.spec.ts)及[免安裝版驗證](../../../../scripts/README.md#verify-the-portable-zip)。
