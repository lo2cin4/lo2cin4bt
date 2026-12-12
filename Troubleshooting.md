# Troubleshooting lo2cin4bt v2.4.0 · 疑難排解

Start with the [portable ZIP or source build instructions](docs/INSTALL.md).
Run the PowerShell commands below from the folder named in each step.

## Portable ZIP and SmartScreen

**下載與驗證**　請從發行頁取得 ZIP 及校驗檔。若 SmartScreen 顯示警告，先核對來源與 SHA-256。校驗不符時請勿執行，亦不要停用系統防護。

Download the archive and companion checksum from [GitHub Releases](https://github.com/lo2cin4/lo2cin4bt/releases).
From the download folder, compare the hash before opening the app.

```powershell
$zip = 'lo2cin4bt-v2.4.0-windows-x64.zip'
$expected = ((Get-Content -LiteralPath "$zip.sha256" -Raw) -split '\s+')[0]
(Get-FileHash -LiteralPath $zip -Algorithm SHA256).Hash -eq $expected
```

If this returns `False`, stop and obtain a fresh pair of files. A match checks
file integrity. If Windows or an organizational policy blocks the app, keep
protections enabled and consult the administrator.

## Startup and WebView2

**無法啟動或白畫面**　請完整解壓縮至可寫入的資料夾，確認引擎與前端檔案齊全。若視窗空白，檢查 Windows 的 WebView2 執行階段及本機連接埠。

1. Run `lo2cin4bt.exe` from the extracted folder. Check for the sibling
   `engine_service_cli.exe`, `plotter/web/dist/index.html` and
   `backtester/contracts/strategy/examples/`. Re-extract the whole ZIP if
   anything is missing. Avoid mixing files from different releases.
2. For a missing or blank window, check **Microsoft Edge WebView2 Runtime**
   in Windows **Installed apps**. Repair it or use Microsoft's WebView2
   Runtime installer if needed.
3. Check the local gateway while the app is running.

```powershell
Invoke-RestMethod http://127.0.0.1:2424/api/app/health
Get-NetTCPConnection -LocalPort 2424 -State Listen
```

Expect `version` = `2.4.0`, `status` = `ok` and `runtime` = `rust`. If another
application owns port 2424, set `$env:LO2CIN4BT_PORT = '2425'` to an available
port and start `.\lo2cin4bt.exe` from that same shell. Use that port for the
health check. Check old `LO2CIN4BT_REPO_ROOT` and `LO2CIN4BT_RUST_ENGINE_BIN`
overrides if the app finds the wrong files.

## One-click screenshots

**一鍵截圖失敗**　WebView2 負責顯示視窗。截圖會另行啟動 Edge，找不到時可改用 Chrome。若瀏覽器安裝在其他位置，請指定完整執行檔路徑，再從同一個 PowerShell 視窗啟動程式。

Rust drives a separate browser through the Chrome DevTools Protocol (CDP).
It checks `LO2CIN4BT_BROWSER_EXE` first, then standard Edge and Chrome
locations and supported browsers on `PATH`. Close the app, replace the example
path with your installed browser, then run from the extracted directory.

```powershell
$env:LO2CIN4BT_BROWSER_EXE = 'C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe'
Test-Path -LiteralPath $env:LO2CIN4BT_BROWSER_EXE -PathType Leaf
.\lo2cin4bt.exe
```

If the path check returns `False`, correct it first. If capture starts but
times out, open the selected report and check that its charts render. Record
the error and the exact run and candidate IDs. Check a fresh result if an
older one lacks report data.

## Broker connections

**券商連線**　Futu OpenD 及 IBKR TWS／IB Gateway 只供讀取歷史行情。請確認閘道已啟動、已登入並具備行情權限。`data.provider_options` 中指定的主機及連接埠優先於環境變數。連線成功只表示該連接埠可達。

Both adapters use native Rust TCP sockets. Match the local gateway's actual
listening port. The app defaults are shown below.

| Gateway | Default endpoint | Environment overrides |
| --- | --- | --- |
| Futu OpenD | `127.0.0.1:11111` | `LO2CIN4BT_FUTU_HOST`, `LO2CIN4BT_FUTU_PORT` |
| IBKR TWS or IB Gateway | `127.0.0.1:7497` | `LO2CIN4BT_IBKR_HOST`, `LO2CIN4BT_IBKR_PORT`, `LO2CIN4BT_IBKR_CLIENT_ID` |

```powershell
Test-NetConnection -ComputerName 127.0.0.1 -Port 11111
Test-NetConnection -ComputerName 127.0.0.1 -Port 7497
```

- **Connection refused** — Check that the intended gateway is running and
  signed in. Explicit `data.provider_options.host` and `port` override
  environment values. Check the configured API socket and retry using its port.
- **Futu frame or SHA-1 error** — Confirm that the port serves OpenD's
  supported cleartext Protobuf protocol on loopback. Check the market prefix
  and price adjustment policy for history requests.
- **IBKR error 326** — Use an unused nonnegative `client_id` in
  `data.provider_options`. The app defaults to `17`. If history is denied,
  check the contract, requested bars and historical market-data permissions.
- **Public data** — Check network access and symbol spelling. Yahoo Finance
  uses daily bars. Binance `BTCUSDT` and Coinbase `BTC-USD` use different IDs.

No broker SDK or trading access is required. The bundled QQQ example can
help isolate a broker-specific issue.

## Formula indicators

**公式指標**　在 `computed_fields` 每個欄位只可選用 `expression` 或 `definition` 其中一項。`definition` 填寫檔名，毋須路徑。請使用半形符號、雙引號與數值參數，勿加入註解或尾隨逗號。

These are two separate entries for the `computed_fields` array. The first
uses an inline expression. The second reads [dual_threshold.json](workspace/indicators/custom/dual_threshold.json).

```json
[
  {"name": "trend", "type": "formula", "expression": "cross_above(ema(close, 10), sma(close, 30))"},
  {"name": "confirmed", "type": "formula", "definition": "dual_threshold"}
]
```

- **`supply one expression or definition`** — Keep exactly one of those keys.
  A reusable file contains an `expression` string and optional numeric `params`.
  Use JSON double quotes with no trailing commas or comments.
- **Definition lookup fails** — Save the file directly in
  `workspace/indicators/custom/`. Use a name of 1–96 ASCII letters, digits,
  hyphens or underscores. The `.json` suffix is optional in the reference.
- **Unknown identifier or invalid window** — Check OHLCV names, function
  spelling, numeric parameter values and every value in a sweep. Use ASCII
  expressions of at most 4,096 bytes. Use whole-number windows and avoid
  negative shifts. See the [formula reference](docs/rust-fast-path-coverage.md#formula-indicator-dsl).

## AI Copilot model discovery

**找不到模型**　按 `Ctrl+L`，檢查供應商、端點網址及金鑰。模型清單來自供應商的即時回應。若端點沒有提供清單，可手動輸入模型識別碼，儲存後測試連線。

1. Press `Ctrl+L` and open **API Key**. Check the provider and base URL.
   For authenticated providers, enter a valid key or use a saved key.
   Windows protects locally saved keys with DPAPI.
2. Check that the endpoint is reachable and the key can list models. For
   Ollama, check that the server is running and a model has been downloaded.
   For a custom OpenAI-compatible endpoint, verify its URL and authentication.
3. Select a discovered model or enter its exact ID if listing is unavailable.
   Save and click **Test Connection**. Check the returned provider error.
   Redact keys and personal data before sharing diagnostics.

## Missing configs or results

**找不到設定或結果**　先分辨內建範例、自訂設定與已完成的執行結果。請核對執行及候選識別碼，缺失的數據不可視為零。

- **Run Center** reads the bundled catalogue directly. Save custom JSON files
  at the top level of `workspace/runs/` or `workspace/wfa/`. Check
  `schema_version` and the project-relative `strategy_run_path` for WFA.
- **Metrics Overview** shows published results. Check the batch status and
  the matching `outputs/app/run_registry/<run_id>.json`, snapshot, artifact
  manifest and chart payloads. Preserve old evidence when a field is missing.
- **Unexpected values** — Check the saved config and candidate, data coverage,
  calendar, timezone, benchmark, costs, fills and holdings. For WFA, compare
  the selected training parameters with their paired test window. See the
  [interpretation guide](skills/lo2cin4bt/references/quant-interpretation-risks.md).

## Source build failures

**建置失敗**　確認已依[步驟 B](docs/INSTALL.md#building-from-source-path-b)下載前端與兩個 Rust 專案的相依套件，再執行離線封裝。

Check `rustc --version`, `node --version` and `npm.cmd --version`. If the
offline build reports a missing package, repeat the locked dependency fetch
for both manifests in the [source instructions](docs/INSTALL.md#building-from-source-path-b).
Use a Git checkout so the packager can enumerate tracked resources.
