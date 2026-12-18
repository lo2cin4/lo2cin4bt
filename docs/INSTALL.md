# Install and first run · 安裝與首次執行

Choose Path A to run lo2cin4bt v3.0.0 on Windows x64 or macOS without installing
Python or Node.js. Path B builds the same portable app from source.

一般用戶請選 A，毋須安裝 Python 或 Node.js。開發者可依照 B 從原始碼建置相同的免安裝版。

## Windows Portable ZIP (Path A)

1. Download `lo2cin4bt-v3.0.0-windows-x64.zip` and its `.zip.sha256` file from
   [GitHub Releases](https://github.com/lo2cin4/lo2cin4bt/releases/tag/v3.0.0).
2. [Check the checksum](../Troubleshooting.md#portable-zip-and-smartscreen).
   Choose **Extract All** to unpack the ZIP into a new folder. Keep `engine_service_cli.exe`,
   `plotter/`, the contracts and the workspace beside `lo2cin4bt.exe`.
3. Double-click **`lo2cin4bt.exe`** at the top level of the extracted folder. In **Run Center → Built-in**, select
   **QQQ Daily SMA Cross** and click **Run Backtest Batch**. The example
   needs network access to Yahoo Finance. No broker account or Copilot key is required.
4. After completion, open **Metrics Overview** and select a candidate to inspect
   its costs, trades and data coverage. The app saves results under `outputs/app/`.

The ZIP includes the compiled React interface and both Rust executables.
Windows uses WebView2 for the window.
One-click screenshots use a separate Microsoft Edge or Chrome executable.
At the default port, `Invoke-RestMethod http://127.0.0.1:2424/api/app/health`
should return version `3.0.0`, status `ok` and runtime `rust`.
See [Troubleshooting](../Troubleshooting.md) for startup or capture failures.

**A　Windows x64 免安裝版**　下載上述發行版 ZIP 及校驗檔，核對 SHA-256，完整解壓縮至新資料夾。保留同目錄的引擎、介面與設定檔，雙擊資料夾第一層的 `lo2cin4bt.exe`。在「執行中心 → 內置」選取 QQQ 日線均線穿越範例，按「執行回測批次」。範例會連線至 Yahoo Finance，完成後請到「績效總覽」檢視結果。視窗使用 WebView2，一鍵截圖另用 Edge 或 Chrome。

## macOS Portable ZIP (Path A)

1. Open **Apple menu → About This Mac**. From [v3.0.0 releases](https://github.com/lo2cin4/lo2cin4bt/releases/tag/v3.0.0),
   download the matching ZIP and its `.zip.sha256` file. Choose
   `lo2cin4bt-v3.0.0-macos-arm64.zip` for Apple Silicon (M1, M2, M3, M4 and later)
   or `lo2cin4bt-v3.0.0-macos-x64.zip` for Intel.
2. In Terminal, change to the folder containing both files. Run
   `shasum -a 256 -c lo2cin4bt-v3.0.0-macos-arm64.zip.sha256` (replace `arm64` with
   `x64` on Intel). Stop if the result is not `OK`.
3. Extract the entire ZIP into a new writable folder. Keep `lo2cin4bt`,
   `engine_service_cli` and the other files together. Double-click
   **Start lo2cin4bt.command** in Finder or run `./lo2cin4bt` in that folder.
4. These builds are not notarized. If Gatekeeper blocks a trusted download,
   right-click the launcher and choose **Open** where available. On recent
   versions, use [System Settings → Privacy & Security → Open Anyway](https://support.apple.com/en-us/102445)
   after trying to open the file. If needed, open Terminal in the freshly
   extracted app folder, check `pwd`, then run `xattr -cr .` and retry.
   This clears **all** extended attributes recursively. Never run it in your
   home folder or Downloads.

No Python or Node.js installation is needed. Try **Factor & ML Research** for
an offline demo. Screenshots need Edge, Chrome or Chromium in `/Applications`,
`~/Applications` or `PATH`. You can set `LO2CIN4BT_BROWSER_EXE` to the full path
of the executable inside the browser bundle. With the app running, check
`curl -fsS http://127.0.0.1:2424/api/app/health` for `3.0.0`, `ok` and `rust`.

**A　macOS 免安裝版**　在「蘋果選單 → 關於這台 Mac」確認機型。Apple Silicon（M1、M2、M3、M4 等）選 arm64，Intel 選 x64。下載對應的 ZIP 與校驗檔，依上方指令核對 SHA-256。確認顯示 `OK` 後，完整解壓縮至新的可寫入資料夾，保留所有檔案，雙擊 `Start lo2cin4bt.command` 或在該資料夾執行 `./lo2cin4bt`。毋須 Python 或 Node.js。截圖功能需安裝 Edge、Chrome 或 Chromium。

此版本未經 Apple 公證。若 Gatekeeper 阻擋首次啟動，確認來源可信後按右鍵選「打開」，或在「系統設定 → 隱私權與安全性」選「強制打開」。亦可在「終端機」以 `pwd` 確認位於剛解壓縮的程式資料夾，再執行 `xattr -cr .` 並重試。這會遞迴清除所有延伸屬性，切勿在個人專屬或下載資料夾執行。

## Building from Source (Path B)

### macOS

Use a Git checkout with Xcode Command Line Tools, rustup and Node.js 24.
Run these commands at the project root. The first two dependency steps
populate the locked caches before the offline build.

```bash
export CARGO_INCREMENTAL=0
rustup toolchain install 1.96.0 --profile minimal --component clippy
npm --prefix plotter/web ci
cargo +1.96.0 fetch --manifest-path rust/lo2cin4bt_core/Cargo.toml --locked
cargo +1.96.0 fetch --manifest-path desktop/src-tauri/Cargo.toml --locked
scripts/build_macos_portable.sh
scripts/verify_macos_portable.sh
```

The default build matches the host. To also build Intel on Apple Silicon, run
`rustup target add x86_64-apple-darwin --toolchain 1.96.0` followed by
`scripts/build_macos_portable.sh --arch x64 --target x86_64-apple-darwin`.
Each build checks the archive before writing it to `../.cache/release/`.
Pass a ZIP path to the verifier to check a specific release. The headless
runtime checks run only on a matching host and require a supported browser.

**B　macOS 原始碼建置**　以 Git 取得原始碼，安裝 Xcode 命令列工具、rustup 及 Node.js 24。依序執行上述指令，首次下載相依套件後即可離線建置。預設依本機架構封裝，Apple Silicon 可另建置 Intel 版。封裝時會核對壓縮檔，只有架構相符的主機才會執行無視窗啟動及截圖驗證。

### Windows

Use a Windows x64 **Git checkout** of v3.0.0. The packager uses `git ls-files`
to select public resources. Install Git, PowerShell, Visual Studio Build Tools
with the MSVC x64 C++ tools and Windows SDK, rustup, and Node.js 24 with npm.
The [frontend manifest](../plotter/web/package.json) specifies Node
`^20.19.0 || >=22.12.0` and npm `>=10.8.2`.

**B　從原始碼建置**　在 Windows x64 上以 Git 取得原始碼，安裝上述工具。在專案根目錄以 PowerShell 依序執行下列指令。首次建置需連線下載相依套件，封裝指令會離線建置前端、引擎和桌面程式。兩個 Cargo 建置目錄均位於專案外。

```powershell
rustup toolchain install 1.96.0 --profile minimal --component clippy,rustfmt
npm.cmd --prefix plotter/web ci
$cache = Join-Path (Resolve-Path ..).Path '.cache'
$env:CARGO_INCREMENTAL = '0'
$env:CARGO_TARGET_DIR = Join-Path $cache 'rust-target'
cargo fetch --manifest-path rust/lo2cin4bt_core/Cargo.toml --locked --target x86_64-pc-windows-msvc
$env:CARGO_TARGET_DIR = Join-Path $cache 'tauri-target'
cargo fetch --manifest-path desktop/src-tauri/Cargo.toml --locked --target x86_64-pc-windows-msvc
.\scripts\build_windows_portable.ps1
```

Run these steps in order. Stop on the first failure. The initial dependency
fetch needs a network connection. The packager builds offline and writes the
ZIP and checksum under `../.cache/release/`. Extract that ZIP as in Path A.
For a clean-directory check with Edge installed, run the following from the
same checkout. If local script execution is restricted, use an approved
PowerShell environment for the build and verification scripts.

```powershell
.\scripts\verify_windows_portable.ps1
```

建置完成後，在 `../.cache/release/` 取得 ZIP 與校驗檔，依照 A 啟動。安裝 Edge 的開發電腦可另執行上述驗證指令。詳見[指令說明](../scripts/README.md)、[Rust 工具鏈](RUST_TOOLCHAIN.md)及[品質檢查](QUALITY_GATES.md)。

## Workspace and data · 工作區與資料

Explore **Run Center → Strategy building blocks** before writing a custom
strategy. Search for a block, copy a JSON fragment and check the complete
configuration in the custom editor. To compare two or more compatible saved
strategies, use **Strategy Allocation** and open the resulting **Strategy
Correlation Matrix**.

在「執行中心 → 策略積木」搜尋積木、複製 JSON 片段，並在自訂設定編輯器檢查完整策略。要比較兩個或以上相容的已儲存策略，請到「策略資金組合」建立組合，再到結果查看「策略相關性矩陣」。

Run Center reads 11 strategies and 11 WFA wrappers directly from the
[bundled catalogue](../backtester/contracts/strategy/examples/). Save your own
`strategy_run` in `workspace/runs/` and `wfa_run` in `workspace/wfa/`.
Set `strategy_run_path` relative to the project root, for example
`workspace/runs/my-strategy.json`. Use inline formulas or JSON files under
`workspace/indicators/custom/`. Futu OpenD and IBKR TWS or IB Gateway require
a running, authorized local gateway only when you choose those data sources.

執行中心直接讀取 11 份內建策略與 11 份前向分析（WFA）設定。自訂策略及 WFA 請分別存入上述資料夾，並以相對於專案根目錄的路徑指定策略。自訂指標可直接寫入公式或引用 [JSON 範例](../workspace/indicators/custom/dual_threshold.json)。使用券商歷史行情時，請先確認[本機閘道與資料權限](../Troubleshooting.md#broker-connections)。

## AI Assistant Setup

**IDE assistant** — Open the extracted folder containing `AGENTS.md` in your IDE.
Ask your assistant to read `AGENTS.md` and `docs/ai/AI_MANUAL_SKILL.md`.
The ZIP includes four research skills. Assistants with local command access can run
the entire study with `--research` without starting the desktop app.

**IDE 助手**　以 IDE 開啟解壓後包含 `AGENTS.md` 的資料夾，請 AI 先讀取 `AGENTS.md` 和 `docs/ai/AI_MANUAL_SKILL.md`。免安裝版已包含四份研究指引。具備本機指令權限的助手可直接用 `--research` 執行回測及向前分析。

**AI Copilot**

Open AI Copilot with `Ctrl+L`, choose a provider under **API Key**, supply your
own key if required, select a discovered model and use **Test Connection**.
Windows encrypts saved keys locally with DPAPI. Requests go to the selected
endpoint. Keep private data out of prompts.

按 `Ctrl+L` 開啟 AI Copilot，在 API 金鑰設定選擇供應商，按需輸入金鑰，再選擇模型並測試連線。Windows 以 DPAPI 加密儲存金鑰。請勿將私人資料貼入傳送至供應商的提示詞。

For a source checkout, ask a coding assistant to read [AGENTS.md](../AGENTS.md),
the [project skill](../skills/lo2cin4bt/SKILL.md) and the
[AI manual](ai/AI_MANUAL_SKILL.md) first. A useful first request is “Help me
launch the portable app, run the built-in QQQ example and explain its saved
results using the config and run evidence.”
