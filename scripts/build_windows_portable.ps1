[CmdletBinding()]
param([switch]$SkipBuild, [string]$ReleaseDirectory)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$cache = Join-Path (Split-Path -Parent $repo) '.cache'
$release = if ($ReleaseDirectory) { [IO.Path]::GetFullPath($ReleaseDirectory) } else { Join-Path $cache 'release' }
$coreTarget = if ($env:LO2CIN4BT_RUST_TARGET_DIR) { $env:LO2CIN4BT_RUST_TARGET_DIR } else { Join-Path $cache 'rust-target' }
$desktopTarget = if ($env:LO2CIN4BT_TAURI_TARGET_DIR) { $env:LO2CIN4BT_TAURI_TARGET_DIR } else { Join-Path $cache 'tauri-target' }
$engine = Join-Path $coreTarget 'release/engine_service_cli.exe'
$desktop = Join-Path $desktopTarget 'release/lo2cin4bt-desktop.exe'
$dist = Join-Path $repo 'plotter/web/dist'
$version = (Get-Content -LiteralPath (Join-Path $repo 'desktop/src-tauri/tauri.conf.json') -Raw |
    ConvertFrom-Json).version
if ($version -notmatch '^\d+\.\d+\.\d+$') {
    throw "Expected a stable release version, found '$version'."
}
$webVersion = (Get-Content -LiteralPath (Join-Path $repo 'plotter/web/package.json') -Raw | ConvertFrom-Json).version
if ($webVersion -cne $version) { throw "Frontend version $webVersion differs from desktop $version." }
foreach ($manifest in 'rust/lo2cin4bt_core/Cargo.toml', 'desktop/src-tauri/Cargo.toml') {
    $text = Get-Content -LiteralPath (Join-Path $repo $manifest) -Raw
    if ($text -notmatch '(?m)^version\s*=\s*"([^"]+)"' -or $Matches[1] -cne $version) {
        throw "Package version in $manifest must match $version."
    }
}
$name = "lo2cin4bt-v$version-windows-x64"

function Invoke-Build([string]$Program, [string[]]$Arguments) {
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "$Program exited with $LASTEXITCODE."
    }
}

if (!$SkipBuild) {
    $previousIncremental = $env:CARGO_INCREMENTAL
    $previousTarget = $env:CARGO_TARGET_DIR
    $previousOffline = $env:npm_config_offline
    Push-Location -LiteralPath $repo
    try {
        $env:CARGO_INCREMENTAL = '0'
        $env:npm_config_offline = 'true'
        Invoke-Build 'npm.cmd' @('--prefix', 'plotter/web', 'run', 'build')
        $env:CARGO_TARGET_DIR = $coreTarget
        Invoke-Build 'cargo' @('+1.96.0', 'build', '--manifest-path', 'rust/lo2cin4bt_core/Cargo.toml',
            '--bin', 'engine_service_cli', '--release', '--offline', '--locked')
        $env:CARGO_TARGET_DIR = $desktopTarget
        if (Get-Process -Name 'lo2cin4bt-desktop' -ErrorAction SilentlyContinue |
            Where-Object { $_.Path -eq $desktop }) {
            Move-Item -LiteralPath $desktop -Destination (Join-Path (Split-Path $desktop) 'lo2cin4bt-desktop.running-backup.exe') -Force
        }
        Invoke-Build 'cargo' @('+1.96.0', 'build', '--manifest-path', 'desktop/src-tauri/Cargo.toml',
            '--release', '--offline', '--locked')
    } finally {
        $env:CARGO_INCREMENTAL = $previousIncremental
        $env:CARGO_TARGET_DIR = $previousTarget
        $env:npm_config_offline = $previousOffline
        Pop-Location
    }
}

foreach ($path in @($engine, $desktop, (Join-Path $dist 'index.html'), (Join-Path $repo 'LICENSE'))) {
    if (!(Test-Path -LiteralPath $path -PathType Leaf)) {
        throw "Missing release artifact '$path'."
    }
}

# Check the PE machine type even when packaging with -SkipBuild.
foreach ($path in @($engine, $desktop)) {
    $reader = [IO.BinaryReader]::new([IO.File]::OpenRead($path))
    try {
        $reader.BaseStream.Position = 0x3c
        $reader.BaseStream.Position = $reader.ReadInt32()
        if ($reader.ReadUInt32() -ne 0x4550 -or $reader.ReadUInt16() -ne 0x8664) {
            throw "Expected a Windows x64 executable at '$path'."
        }
    } finally { $reader.Dispose() }
}

$scratch = Join-Path $release ([Guid]::NewGuid().ToString('N'))
$stage = Join-Path $scratch $name
New-Item -ItemType Directory -Path $stage | Out-Null
try {
    Copy-Item -LiteralPath $desktop -Destination (Join-Path $stage 'lo2cin4bt.exe')
    Copy-Item -LiteralPath $engine -Destination $stage
    New-Item -ItemType Directory -Path (Join-Path $stage 'plotter/web') | Out-Null
    Copy-Item -LiteralPath $dist -Destination (Join-Path $stage 'plotter/web') -Recurse
    # Local bytecode caches and private workspace indicators must never ship.
    $resources = git -C $repo -c core.quotePath=false ls-files -- app/contracts backtester/contracts runtime_contracts workspace/indicators/custom
    if ($LASTEXITCODE -ne 0) { throw 'Could not enumerate tracked portable resources.' }
    foreach ($relative in $resources) {
        if ($relative -notmatch '\.(json|ya?ml|md)$') { continue }
        if ($relative -like 'workspace/*' -and $relative -notlike '*.json') { continue }
        $dest = Join-Path $stage $relative
        New-Item -ItemType Directory -Path (Split-Path $dest) -Force | Out-Null
        Copy-Item -LiteralPath (Join-Path $repo $relative) -Destination $dest
    }
    foreach ($required in @('app/contracts/screenshot-bundle-v1.contract.json',
            'app/contracts/generated/op-registry-v1.json',
            'backtester/contracts/runtime/pit-data-v1.schema.json',
            'backtester/contracts/runtime/factor-table-v1.schema.json',
            'backtester/contracts/runtime/alpha-signal-v1.schema.json',
            'backtester/contracts/strategy/examples', 'runtime_contracts/calendar_registry.json',
            'workspace/indicators/custom/dual_threshold.json')) {
        if (!(Test-Path -LiteralPath (Join-Path $stage $required))) { throw "Missing $required" }
    }
    Copy-Item -LiteralPath (Join-Path $repo 'LICENSE') -Destination $stage
    . "$PSScriptRoot/check_portable_ai.ps1"
    Copy-PortableAi $stage
    @"
lo2cin4bt v$version for Windows x64

Extract the entire ZIP to a new folder and double-click lo2cin4bt.exe at the top level.
Use Run Center to select a bundled backtest or walk-forward example.
Open Factor & ML Research for offline synthetic BTC and US ETF demos.
Open Strategy building blocks to search the catalog and copy JSON fragments.
Validate the complete configuration before running it.
For IDE AI, open this folder and ask your assistant to read AGENTS.md and docs/ai/AI_MANUAL_SKILL.md.
Use lo2cin4bt.exe --help for research commands. No desktop window is required for --research.
Windows uses Microsoft Edge WebView2 for the desktop window and Microsoft Edge for screenshots.
The desktop gateway and backtest engine are written in Rust.
Rust connects directly to Futu OpenD and IBKR TWS/Gateway for read-only market data.
These optional connections need a running gateway and market data permissions.
For custom formula indicators, see workspace/indicators/custom/dual_threshold.json.

請將 ZIP 完整解壓縮至新資料夾，直接雙擊第一層的 lo2cin4bt.exe。
在執行中心選擇內建回測或向前分析範例。
在「因子與 ML 研究」以模擬數據離線試跑 BTC 或美國 ETF 範例。
開啟「策略積木」即可搜尋及複製 JSON 片段。請在執行前驗證完整設定。
使用 IDE 的 AI 助手時，請開啟此資料夾，讓助手先讀 AGENTS.md 及 docs/ai/AI_MANUAL_SKILL.md。
輸入 lo2cin4bt.exe --help 可查看研究指令。使用 --research 毋須先開啟桌面視窗。
桌面視窗使用 Microsoft Edge WebView2，螢幕截圖使用 Microsoft Edge。
桌面閘道與回測引擎以 Rust 開發。
Rust 可直接連接 Futu OpenD 和 IBKR TWS/Gateway，僅供讀取市場資料。
使用上述連線時，請先啟動相應閘道並確認市場資料權限。
自訂公式指標範例請參閱 workspace/indicators/custom/dual_threshold.json。
"@ | Set-Content -LiteralPath (Join-Path $stage 'README.txt') -Encoding UTF8

    $files = @(Get-ChildItem -LiteralPath $stage -Recurse -Force -File)
    $excluded = $files | Where-Object {
        $_.FullName.Substring($stage.Length) -match '[\\/](\.git|\.venv|__pycache__|node_modules|outputs|records)[\\/]' -or
        $_.Extension -match '^\.(py[icodw]?|ipynb|whl)$' -or
        $_.Name -match '^(python(w|[\d.]*)?\.exe|node\.exe|\.env.*|pyproject\.toml|uv\.lock|\.python-version|pytest\.ini|\.pylintrc|requirements.*\.txt)$'
    }
    if ($excluded) { throw "Unexpected portable runtime content: $excluded" }

    $zipName = "$name.zip"
    $stagedZip = Join-Path $scratch $zipName
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    # Windows Extract All already creates a destination folder.
    [IO.Compression.ZipFile]::CreateFromDirectory($stage, $stagedZip, [IO.Compression.CompressionLevel]::Optimal, $false)
    $hash = (Get-FileHash -LiteralPath $stagedZip -Algorithm SHA256).Hash.ToLowerInvariant()
    $zipSize = (Get-Item -LiteralPath $stagedZip).Length
    $uncompressed = ($files | Measure-Object -Property Length -Sum).Sum
    $stagedChecksum = "$stagedZip.sha256"
    Set-Content -LiteralPath $stagedChecksum -Value "$hash  $zipName" -Encoding ASCII
    Move-Item -LiteralPath $stagedZip -Destination (Join-Path $release $zipName) -Force
    Move-Item -LiteralPath $stagedChecksum -Destination (Join-Path $release "$zipName.sha256") -Force

    Write-Host ("Files: {0}" -f $files.Count)
    Write-Host ("Uncompressed: {0:F6} MiB ({1} bytes)" -f ($uncompressed / 1MB), $uncompressed)
    Write-Host ("ZIP: {0:F6} MiB ({1} bytes)" -f ($zipSize / 1MB), $zipSize)
    Write-Host "SHA-256: $hash"
    Write-Host (Join-Path $release $zipName)
} finally {
    $resolvedScratch = (Resolve-Path -LiteralPath $scratch).Path
    $resolvedRelease = (Resolve-Path -LiteralPath $release).Path
    if ((Split-Path -Parent $resolvedScratch) -eq $resolvedRelease) {
        Remove-Item -LiteralPath $resolvedScratch -Recurse -Force
    }
}
