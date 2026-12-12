# Backtest testing guide · 回測測試

Run these focused checks in PowerShell from the repository root with the
[pinned toolchain](RUST_TOOLCHAIN.md). They use fixtures and local TCP
servers, so they need no live broker account.

```powershell
$env:CARGO_TARGET_DIR = Join-Path (Resolve-Path ..).Path '.cache/rust-target'
cargo test --manifest-path rust/lo2cin4bt_core/Cargo.toml --locked --lib formula_indicator
cargo test --manifest-path rust/lo2cin4bt_core/Cargo.toml --locked --lib mock_tcp
cargo test --manifest-path rust/lo2cin4bt_core/Cargo.toml --locked --lib desktop_runner
```

| Check | What to inspect |
| --- | --- |
| [Formula evaluator](../rust/lo2cin4bt_core/src/formula_indicator.rs) | Invalid syntax, causal lookback and agreement with built-in operations. |
| [Broker fixtures](../rust/lo2cin4bt_core/src/desktop_runner/market_data_ingress/broker/tests.rs) | Read-only Futu and IBKR mock sockets, broker errors, formula parameters, matrix and WFA runs. |
| [Backtests](../rust/lo2cin4bt_core/src/desktop_runner/backtest/tests.rs) | Candidate identity, account behavior, native publication and saved evidence. |
| [WFA](../rust/lo2cin4bt_core/src/desktop_runner/wfa/tests.rs) | Training and test windows, selected parameters and publication. |

Confirm each filter actually runs tests. For the entire project, follow
[quality gates](QUALITY_GATES.md). The [portable verifier](../scripts/README.md#verify-the-portable-zip)
checks catalogue discovery separately from its fixture-driven end-to-end runs.
A mock broker test cannot verify a user's gateway connection or data permissions.

以上測試使用本機測試資料及模擬連線。請確認每個篩選條件均有執行測試。完整驗證還包括桌面與前端測試及免安裝版檢查。內建目錄核對、測試資料回測與實際券商連線各自驗證不同事項。

## Investigating failures

Record the failing test, configuration, provider, candidate and window.
Compare the sealed data, fills, fees, accounting, validation result and
published tables before updating any expected value. Keep reference inputs
in [tests/fixtures](../tests/fixtures/) separate from local run evidence.
