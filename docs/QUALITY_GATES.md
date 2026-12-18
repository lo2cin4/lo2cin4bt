# Quality gates · 品質檢查

[CI](../.github/workflows/ci.yml) checks the native runtime on Windows and
the frontend on Linux on each push and pull request. These commands reproduce
the checks locally from the root of a [prepared checkout](INSTALL.md#building-from-source-path-b)
in PowerShell. Stop if a command fails.

## Rust core and desktop

```powershell
$cache = Join-Path (Resolve-Path ..).Path '.cache'
$env:CARGO_TARGET_DIR = Join-Path $cache 'rust-target'
cargo test --manifest-path rust/lo2cin4bt_core/Cargo.toml --locked
cargo clippy --manifest-path rust/lo2cin4bt_core/Cargo.toml --all-targets --offline --locked -- -D warnings
cargo build --manifest-path rust/lo2cin4bt_core/Cargo.toml --bin engine_service_cli --locked
$env:LO2CIN4BT_RUST_ENGINE_BIN = Join-Path $env:CARGO_TARGET_DIR 'debug/engine_service_cli.exe'
$env:CARGO_TARGET_DIR = Join-Path $cache 'tauri-target'
cargo clippy --manifest-path desktop/src-tauri/Cargo.toml --all-targets --locked -- -D warnings
cargo test --manifest-path desktop/src-tauri/Cargo.toml --locked
```

The explicit engine path lets the desktop mixed-batch test execute the
freshly built service. Use a separate shell for normal portable launches so
this test override cannot select a development binary.

核心與桌面程式各用獨立的外部建置目錄。桌面整合測試會使用上述引擎路徑。一般使用免安裝版時，請另開視窗，避免沿用測試設定。

## Frontend

```powershell
Push-Location plotter/web
try {
    npm.cmd ci
    if ($LASTEXITCODE) { throw 'Dependency installation failed' }
    npm.cmd test
    if ($LASTEXITCODE) { throw 'Frontend tests failed' }
    npm.cmd run build
    if ($LASTEXITCODE) { throw 'Frontend build failed' }
} finally {
    Pop-Location
}
```

The build runs TypeScript, Vite and the frontend performance budget.
Record passed, skipped and failed tests separately. The v2.4.0 release
recorded 1,535 core, 71 desktop and 127 frontend passes (1,733 total).

## Portable release

Run [the packaging and verification scripts](../scripts/README.md) on Windows x64.
Check the ZIP checksum, file inventory, health, 11 strategies and 11 WFA wrappers,
fixture workflows, Copilot discovery, Edge PNGs and process audit. Keep release
archives, verification evidence, local data and credentials out of Git.

發行前請在 Windows x64 驗證壓縮檔、健康狀態、22 份內建設定、各項測試流程與截圖。確認執行期間沒有啟動 Python 或 Node.js，並將本機資料及驗證結果保留在版本控制之外。
