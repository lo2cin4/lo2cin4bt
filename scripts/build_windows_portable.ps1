[CmdletBinding()]
param([switch]$SkipBuild)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$cache = Join-Path (Split-Path -Parent $repo) '.cache'
$release = Join-Path $cache 'release'
$coreTarget = Join-Path $cache 'rust-target'
$desktopTarget = Join-Path $cache 'tauri-target'
$target = 'x86_64-pc-windows-msvc'
$engine = Join-Path $coreTarget 'release/engine_service_cli.exe'
$desktop = Join-Path $desktopTarget "$target/release/lo2cin4bt-desktop.exe"
$dist = Join-Path $repo 'plotter/web/dist'
$version = (Get-Content -LiteralPath (Join-Path $repo 'desktop/src-tauri/tauri.conf.json') -Raw |
    ConvertFrom-Json).version
if ($version -notmatch '^\d+\.\d+\.\d+$') {
    throw "Expected a stable release version, found '$version'."
}
$name = "lo2cin4bt-v$version-windows-x64"

function Invoke-Build([string]$Program, [string[]]$Arguments) {
    & $Program @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "$Program exited with $LASTEXITCODE."
    }
}

if (!$SkipBuild) {
    $previousTarget = $env:CARGO_TARGET_DIR
    $previousOffline = $env:npm_config_offline
    Push-Location -LiteralPath $repo
    try {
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
            '--target', $target, '--release', '--offline', '--locked')
    } finally {
        $env:CARGO_TARGET_DIR = $previousTarget
        $env:npm_config_offline = $previousOffline
        Pop-Location
    }
}

foreach ($path in @($engine, $desktop, (Join-Path $dist 'index.html'))) {
    if (!(Test-Path -LiteralPath $path -PathType Leaf)) {
        throw "Missing release artifact '$path'."
    }
}

$scratch = Join-Path $release ([Guid]::NewGuid().ToString('N'))
$stage = Join-Path $scratch $name
New-Item -ItemType Directory -Path $stage | Out-Null
try {
    Copy-Item -LiteralPath $desktop -Destination (Join-Path $stage 'lo2cin4bt.exe')
    Copy-Item -LiteralPath $engine -Destination $stage
    $trees = @(
        'plotter/web/dist',
        'app/contracts',
        'backtester/contracts/strategy/examples'
    )
    foreach ($relative in $trees) {
        $source = Join-Path $repo $relative
        $dest = Join-Path $stage $relative
        New-Item -ItemType Directory -Path (Split-Path $dest) -Force | Out-Null
        Copy-Item -LiteralPath $source -Destination $dest -Recurse
    }
    $license = Join-Path $repo 'LICENSE'
    if (Test-Path -LiteralPath $license -PathType Leaf) {
        Copy-Item -LiteralPath $license -Destination $stage
    }
    @"
lo2cin4bt v$version for Windows x64

Extract the entire ZIP to a writable folder and double-click lo2cin4bt.exe.
Use Run Center to select a bundled backtest or walk-forward example.
Windows uses Microsoft Edge WebView2 for the desktop window and Microsoft Edge for screenshots.
Python is optional for Futu/IBKR broker SDKs, custom Python indicators, and StatAnalyser.

請將 ZIP 完整解壓縮至可寫入的資料夾，再按兩下 lo2cin4bt.exe。
在執行中心選擇內建回測或向前分析範例。
桌面視窗使用 Microsoft Edge WebView2，螢幕截圖使用 Microsoft Edge。
僅在使用 Futu／IBKR 券商 SDK、自訂 Python 指標或 StatAnalyser 時需要 Python。
"@ | Set-Content -LiteralPath (Join-Path $stage 'README.txt') -Encoding UTF8

    $files = @(Get-ChildItem -LiteralPath $stage -Recurse -Force -File)
    $excluded = $files | Where-Object {
        $_.FullName.Substring($stage.Length) -match '[\\/](\.git|\.venv|node_modules|outputs|records)[\\/]' -or
        $_.Extension -eq '.py' -or $_.Name -in @('node.exe', '.env')
    }
    if ($excluded) { throw "Unexpected portable runtime content: $excluded" }

    $zipName = "$name.zip"
    $stagedZip = Join-Path $scratch $zipName
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    [IO.Compression.ZipFile]::CreateFromDirectory($stage, $stagedZip, [IO.Compression.CompressionLevel]::Optimal, $true)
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
