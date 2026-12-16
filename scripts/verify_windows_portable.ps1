[CmdletBinding()]
param([string]$Archive, [string]$EvidenceRoot)

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$cache = Join-Path (Split-Path -Parent $repo) '.cache'
$version = (Get-Content -LiteralPath "$repo/desktop/src-tauri/tauri.conf.json" -Raw | ConvertFrom-Json).version
$name = "lo2cin4bt-v$version-windows-x64"
if (!$Archive) { $Archive = Join-Path $cache "release/$name.zip" }
$Archive = (Resolve-Path -LiteralPath $Archive).Path
if ((Split-Path -Leaf $Archive) -cne "$name.zip") { throw "Expected $name.zip" }
$hash = (Get-FileHash -LiteralPath $Archive -Algorithm SHA256).Hash.ToLowerInvariant()
if ((Get-Content -LiteralPath "$Archive.sha256" -Raw).Trim() -cne "$hash  $name.zip") {
    throw "Invalid checksum or archive name for $Archive"
}

# Keep extracted evidence outside the source tree, including the original PNGs.
if (!$EvidenceRoot) { $EvidenceRoot = $cache }
$scratch = Join-Path $EvidenceRoot ("e2e-" + [Guid]::NewGuid().ToString('N').Substring(0, 12))
New-Item -ItemType Directory -Path $scratch | Out-Null
# The verifier creates a sibling launch directory for each extraction.
$root = Join-Path $scratch 'extracted'
Write-Host "Clean extraction: $root"
Add-Type -AssemblyName System.IO.Compression.FileSystem
[IO.Compression.ZipFile]::ExtractToDirectory($Archive, $root)
. "$PSScriptRoot/check_portable_ai.ps1"
Test-PortableAi $root
if (!(Test-Path -LiteralPath (Join-Path $root 'lo2cin4bt.exe') -PathType Leaf)) {
    throw 'lo2cin4bt.exe must be at the ZIP root, without a wrapper directory.'
}
$files = @(Get-ChildItem -LiteralPath $scratch -Recurse -Force -File)
foreach ($file in $files) {
    if (!$file.FullName.StartsWith("$root\", [StringComparison]::OrdinalIgnoreCase) -or
        $file.FullName.Substring($scratch.Length) -match '[\\/](\.git|\.venv|__pycache__|node_modules|outputs|records)[\\/]' -or
        $file.Extension -match '^\.(py[icodw]?|ipynb|whl)$' -or
        $file.Name -match '^(python(w|[\d.]*)?\.exe|node\.exe|\.env.*|pyproject\.toml|uv\.lock|\.python-version|pytest\.ini|\.pylintrc|requirements.*\.txt)$') {
        throw "Unexpected archive member $file"
    }
}
foreach ($required in @('lo2cin4bt.exe', 'engine_service_cli.exe', 'plotter/web/dist/index.html',
        'LICENSE', 'README.txt', 'app/contracts/screenshot-bundle-v1.contract.json',
        'app/contracts/generated/op-registry-v1.json',
        'backtester/contracts/runtime/pit-data-v1.schema.json',
        'backtester/contracts/runtime/factor-table-v1.schema.json',
        'backtester/contracts/runtime/alpha-signal-v1.schema.json',
        'backtester/contracts/runtime/execution-capability-authority-v1.json',
        'runtime_contracts/calendar_registry.json', 'workspace/indicators/custom/dual_threshold.json')) {
    if (!(Test-Path -LiteralPath (Join-Path $root $required) -PathType Leaf)) { throw "Missing $required" }
}
$bytes = ($files | Measure-Object -Property Length -Sum).Sum
Write-Host "SHA-256 $hash | $($files.Count) files | $bytes bytes unpacked"

if (!(Get-Content -LiteralPath (Join-Path $root 'README.txt') -Encoding UTF8 -First 1).StartsWith("lo2cin4bt v$version ")) {
    throw 'The packaged startup guide does not match the release version.'
}
$previousIncremental = $env:CARGO_INCREMENTAL
$previousTarget = $env:CARGO_TARGET_DIR
try {
    $env:CARGO_INCREMENTAL = '0'
    $env:CARGO_TARGET_DIR = if ($env:LO2CIN4BT_TAURI_TARGET_DIR) { $env:LO2CIN4BT_TAURI_TARGET_DIR } else { Join-Path $cache 'tauri-target' }
    # Keep the offline research run IDs, Yahoo connection check and process audit with this extraction.
    $log = Join-Path $scratch 'verification.log'
    & cargo +1.96.0 run --manifest-path "$repo/desktop/src-tauri/Cargo.toml" --example verify_portable --offline --locked -- $root |
        Tee-Object -FilePath $log
    if ($LASTEXITCODE -ne 0) { throw "Portable verification failed ($LASTEXITCODE). Evidence in $scratch" }
    foreach ($section in 'cash_valuation', 'cash_financial_events', 'cash_orders', 'cash_fills', 'cash_trade_cycles') {
        if (!(Select-String -LiteralPath $log -SimpleMatch -Quiet -Pattern "HTTP 200 $section verified for portable_cash:single_backtest:fixed")) {
            throw "Missing portable cash account verification for $section. Evidence in $scratch"
        }
    }
    Write-Host "Portable verification log: $log"
} finally {
    $env:CARGO_INCREMENTAL = $previousIncremental
    $env:CARGO_TARGET_DIR = $previousTarget
}
