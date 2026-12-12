# 前向分析與滾動驗證 · Walk-forward analysis

v2.4.0 由 [Rust 桌面排程器](../desktop/src-tauri/src/scheduler/wfa.rs)接收設定，
再由[共用 Rust 核心](../rust/lo2cin4bt_core/src/desktop_runner/wfa.rs)執行及發布結果。

1. 直接在執行中心選擇內建設定，或將自訂 `wfa_run` 放在 `workspace/wfa/`。
2. 以 `strategy_run_path` 指定相對於專案根目錄的策略設定路徑。
3. 前向分析（WFA）可在滾動或錨定視窗內進行網格搜尋。只用樣本內資料選參，再將固定的參數套用至配對的樣本外視窗。
4. 固定規則的滾動驗證不會重新選參。參數矩陣僅展開候選組合，須另行執行驗證。

Native WFA supports rolling and anchored grid search. Use rolling validation
for a fixed policy. See [native coverage](../docs/rust-fast-path-coverage.md)
for migration limits and [testing](../docs/BACKTEST_TESTING.md) for checks.
