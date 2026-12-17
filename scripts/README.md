# Windows portable tools · Windows 免安裝版工具

For normal use, [extract the release ZIP](../docs/INSTALL.md#windows-portable-zip-path-a)
and double-click `lo2cin4bt.exe`. The following commands are for maintainers
working from the root of a Git checkout in PowerShell.

一般用戶完整解壓縮後雙擊 `lo2cin4bt.exe` 即可。以下指令供維護者在專案根目錄以 PowerShell 執行。

## Windows Portable Build

Follow the [source prerequisites and cache preparation](../docs/INSTALL.md#building-from-source-path-b)
before running [the packager](build_windows_portable.ps1).

```powershell
.\scripts\build_windows_portable.ps1
```

The script builds `plotter/web/dist/` with npm and both locked Rust 1.96.0
release binaries offline. It uses `../.cache/rust-target/` for the engine
and `../.cache/tauri-target/` for the desktop. Set `LO2CIN4BT_RUST_TARGET_DIR`
and `LO2CIN4BT_TAURI_TARGET_DIR` to use separate absolute target directories.
The verifier uses the same desktop override. `-SkipBuild` reuses those
release executables and the existing frontend build. To package an existing
v3.0.0 build, check that all three artifacts are current and run
`.\scripts\build_windows_portable.ps1 -SkipBuild`.

It checks the x64 binaries, packages `lo2cin4bt-desktop.exe` as `lo2cin4bt.exe`
beside `engine_service_cli.exe`, and adds the frontend, tracked contracts,
examples, calendar registry, tracked formula JSON, license and startup notes.
By default the release files go to `../.cache/release/`. To keep the ZIP and
checksum in the checkout, run `.\scripts\build_windows_portable.ps1 -ReleaseDirectory outputs/release`.
The two Cargo target directories stay the same. Pass the resulting ZIP path
to the verifier with `-Archive`.

- `lo2cin4bt-v3.0.0-windows-x64.zip`
- `lo2cin4bt-v3.0.0-windows-x64.zip.sha256`

先依照[建置指南](../docs/INSTALL.md#building-from-source-path-b)備妥相依套件。封裝程式會離線建置、檢查 x64 執行檔，並輸出 ZIP 與 SHA-256 校驗檔。`-SkipBuild` 會沿用現有執行檔與前端成品。封裝會納入 Git 追蹤的自訂公式 JSON，請勿將私人公式加入版本控制。

## Verify the portable ZIP

[The verifier](verify_windows_portable.ps1) uses the release ZIP by default.
To check another copy, supply `-Archive` with its path. Keep the matching
`.zip.sha256` next to the archive. The check requires the cached desktop
build dependencies and Microsoft Edge in a standard installation location.

```powershell
.\scripts\verify_windows_portable.ps1 -Archive ..\.cache\release\lo2cin4bt-v3.0.0-windows-x64.zip
```

The script verifies the checksum and archive layout, rejects unexpected
runtime files and launches the [Rust verification example](../desktop/src-tauri/examples/verify_portable/main.rs)
from a clean extraction. It checks health (`3.0.0` / `ok` / `rust`), the
frontend and the contents of all 11 bundled strategies and 11 WFA wrappers.
It also checks the PIT, factor and signal schemas and the Factor & ML Research
overview, both synthetic presets and a custom Ridge study.
Local fixtures exercise Backtest, Parameter Matrix, WFA, Composition, the
Strategy Correlation Matrix, Copilot model discovery, 10 Edge CDP screenshots
and the `--research` CLI. The Windows process audit checks for Python and
Node.js. Evidence stays in a new `../.cache/e2e-*/` folder. The check uses no
live broker accounts.

驗證程式預設使用上述 ZIP，可用 `-Archive` 指定其他副本。請保留同名校驗檔，並確認電腦已安裝 Edge。程式會在全新資料夾檢查健康狀態、前端及 22 份內建設定，再用本機測試資料驗證回測、參數矩陣、前向分析、策略資金組合、策略相關性矩陣、Copilot 模型探索、10 張 Edge 截圖和 `--research` 指令。另會檢查執行期間是否啟動 Python 或 Node.js。驗證結果保留在專案外的 `../.cache/e2e-*/`。

## Standalone capture helper

[`capture_screenshot_bundle.mjs`](capture_screenshot_bundle.mjs) is a separate
Node.js and Playwright utility for development. Its required arguments are
`--base-url`, `--run-id`, `--backtest-id`, `--output-dir` and `--mosaic`.
The [desktop capture implementation](../desktop/src-tauri/src/screenshots/)
uses Rust and CDP directly. See [browser detection](../Troubleshooting.md#one-click-screenshots).

獨立截圖工具僅供開發使用。桌面版直接由 Rust 操作瀏覽器，毋須安裝 Node.js 或 Playwright。
