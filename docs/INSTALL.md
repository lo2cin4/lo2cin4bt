# Install and first run · 安裝與首次執行

Choose Path A to run lo2cin4bt v2.5.1 on Windows x64 without installing
Python or Node.js. Path B builds the same portable app from source.

一般用戶請選 A，毋須安裝 Python 或 Node.js。開發者可依照 B 從原始碼建置相同的免安裝版。

## Windows Portable ZIP (Path A)

1. Download `lo2cin4bt-v2.5.1-windows-x64.zip` and its `.zip.sha256` file from
   [GitHub Releases](https://github.com/lo2cin4/lo2cin4bt/releases/tag/v2.5.1).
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
should return version `2.5.1`, status `ok` and runtime `rust`.
See [Troubleshooting](../Troubleshooting.md) for startup or capture failures.

**A　Windows x64 免安裝版**　下載上述發行版 ZIP 及校驗檔，核對 SHA-256，完整解壓縮至新資料夾。保留同目錄的引擎、介面與設定檔，雙擊資料夾第一層的 `lo2cin4bt.exe`。在「執行中心 → 內置」選取 QQQ 日線均線穿越範例，按「執行回測批次」。範例會連線至 Yahoo Finance，完成後請到「績效總覽」檢視結果。視窗使用 WebView2，一鍵截圖另用 Edge 或 Chrome。

## Building from Source (Path B)

Use a Windows x64 **Git checkout** of v2.5.1. The packager uses `git ls-files`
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

**IDE assistant** — Open the extracted folder containing `lo2cin4bt.exe` in your IDE.
Ask your assistant to read `AGENTS.md` and `docs/ai/AI_MANUAL_SKILL.md`.
The ZIP includes four research skills. Assistants with local command access can run
the entire study with `--research` without starting the desktop app.

**IDE 助手**　以 IDE 開啟解壓後包含 `lo2cin4bt.exe` 的資料夾，請 AI 先讀取 `AGENTS.md` 和 `docs/ai/AI_MANUAL_SKILL.md`。免安裝版已包含四份研究 Skills。具備本機指令權限的助手可直接用 `--research` 執行回測及向前分析。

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
