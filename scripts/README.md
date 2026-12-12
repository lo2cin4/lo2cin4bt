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
and `../.cache/tauri-target/` for the desktop. `-SkipBuild` reuses those
release executables and the existing frontend build. Check their versions
before reusing them.

It checks the x64 binaries, packages `lo2cin4bt-desktop.exe` as `lo2cin4bt.exe`
beside `engine_service_cli.exe`, and adds the frontend, tracked contracts,
examples, calendar registry, tracked formula JSON, license and startup notes.
The release files are written to `../.cache/release/`.

- `lo2cin4bt-v2.4.0-windows-x64.zip`
- `lo2cin4bt-v2.4.0-windows-x64.zip.sha256`

先依照[建置指南](../docs/INSTALL.md#building-from-source-path-b)備妥相依套件。封裝程式會離線建置、檢查 x64 執行檔，並輸出 ZIP 與 SHA-256 校驗檔。`-SkipBuild` 會沿用現有執行檔與前端成品。封裝會納入 Git 追蹤的自訂公式 JSON，請勿將私人公式加入版本控制。

## Verify the portable ZIP

[The verifier](verify_windows_portable.ps1) uses the release ZIP by default.
To check another copy, supply `-Archive` with its path. Keep the matching
`.zip.sha256` next to the archive. The check requires the cached desktop
build dependencies and Microsoft Edge in a standard installation location.

```powershell
.\scripts\verify_windows_portable.ps1
```

The script verifies the checksum and archive layout, rejects unexpected
runtime files and launches the [Rust verification example](../desktop/src-tauri/examples/verify_portable/main.rs)
from a clean extraction. It checks health, the frontend and all 22 catalogue
entries. Local fixtures exercise Backtest, Parameter Matrix, WFA, Composition,
Copilot model discovery and Edge CDP screenshots. It retains evidence in a new
`../.cache/e2e-*/` folder. The check does not contact live broker accounts.

驗證程式預設使用上述 ZIP，可用 `-Archive` 指定其他副本。請保留同名校驗檔，並確認電腦已安裝 Edge。程式會在全新資料夾檢查檔案及 22 份內建設定，以本機測試資料驗證研究流程、模型探索和截圖。驗證結果保留在專案外的 `../.cache/e2e-*/`。

## Standalone capture helper

[`capture_screenshot_bundle.mjs`](capture_screenshot_bundle.mjs) is a separate
Node.js and Playwright utility for development. Its required arguments are
`--base-url`, `--run-id`, `--backtest-id`, `--output-dir` and `--mosaic`.
The [desktop capture implementation](../desktop/src-tauri/src/screenshots/)
uses Rust and CDP directly. See [browser detection](../Troubleshooting.md#one-click-screenshots).

獨立截圖工具僅供開發使用。桌面版直接由 Rust 操作瀏覽器，毋須安裝 Node.js 或 Playwright。
