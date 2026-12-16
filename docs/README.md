# 文件導覽 · Documentation

lo2cin4bt v2.5.1 使用純 Rust 核心及桌面閘道，介面以 TypeScript 與 React 建立。Windows x64 用戶完整解壓縮後雙擊 `lo2cin4bt.exe` 即可使用。

Start with the Windows x64 ZIP to run the app. Choose the source build for development.

## 一般用戶 · First run

- [Windows 免安裝版 · Portable ZIP](INSTALL.md#windows-portable-zip-path-a)
- [疑難排解 · Startup, WebView2, screenshots and AI Copilot](../Troubleshooting.md)
- [本機券商行情 · Futu OpenD and IBKR](../Troubleshooting.md#broker-connections)
- [v2.5.1 中英文更新紀錄 · Changelog](CHANGELOG.md#251---2026-12-17)

## 策略與研究 · Strategy research

- [執行流程 · Runtime flow](runtime-flow.md)
- [原生 Rust 功能與限制 · Native coverage](rust-fast-path-coverage.md)
- [策略積木 · Strategy building blocks](rust-fast-path-coverage.md#composable-strategy-building-blocks)
- [策略相關性矩陣 · Strategy Correlation Matrix](rust-fast-path-coverage.md#strategy-correlation-matrix)
- [公式指標 · Formula Indicator DSL](rust-fast-path-coverage.md#formula-indicator-dsl) · [JSON 範例 · Example](../workspace/indicators/custom/dual_threshold.json)
- [回測設定與合約 · Backtest configs](backtest-config-and-contracts.md)
- [策略模式與工作流程 · Modes and workflows](contracts/strategy-mode-and-workflow-contract.md)
- [回測架構 · Backtest architecture](backtest-architecture.md)
- [AI 操作指南 · AI manual](ai/AI_MANUAL_SKILL.md)

## 開發與維護 · Development

- [從原始碼建置 · Source build](INSTALL.md#building-from-source-path-b)
- [封裝與驗證 · Portable scripts](../scripts/README.md)
- [程式庫結構 · Repository structure](REPOSITORY_STRUCTURE.md)
- [Rust 工具鏈 · Rust toolchain](RUST_TOOLCHAIN.md)
- [回測測試 · Backtest tests](BACKTEST_TESTING.md)
- [品質檢查 · Quality gates](QUALITY_GATES.md) · [CI](../.github/workflows/ci.yml)
- [貢獻指南 · Contributing](CONTRIBUTING.md) · [安全政策 · Security](../SECURITY.md)
- [應用程式核心合約 · App contracts](app-core-contracts.md) · [合約遷移索引 · Migration index](contracts/README.md)
- [命名規則 · Naming](NAMING.md) · [前端中英文字詞表 · UI glossary](i18n/frontend-copy-zh-Hant-en.md)
- [AI 可讀輸出合約 · AI-readable output](ai/AI_READABLE_OUTPUT_CONTRACT.md)
