# Only reviewed research guides and standalone references belong in the archive.
function Get-PortableAiFiles {
    'AGENTS.md'
    'docs/ai/AI_MANUAL_SKILL.md'
    foreach ($skill in 'lo2cin4bt','lo2cin4bt-strategy-builder','lo2cin4bt-backtesting','lo2cin4bt-performance-analysis') {
        "skills/$skill/SKILL.md"
    }
    foreach ($ref in 'quant-interpretation-risks','strategy-identity-and-summary','strategy-config-fields') {
        "skills/lo2cin4bt/references/$ref.md"
    }
}

function Test-PortableAi([string]$Package) {
    $expected = Get-PortableAiFiles
    foreach ($path in $expected) {
        $file = Join-Path $Package $path
        if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Missing $path" }
        $body = Get-Content -LiteralPath $file -Raw -Encoding UTF8
        if (!$body -or $body -match '(?i)\b(cargo|npm|pnpm|rustup|pytest|git clone|repo|lo2cin4bt-(pm|acceptance))\b|\.(rs|py|ps1|toml)\b|\b(src|tests|scripts|agents|src-tauri)/') {
            throw "Empty or development-only content in $path"
        }
        if ($path -cmatch '^skills/([^/]+)/SKILL.md$') {
            $skill = $Matches[1]
            if ($body -cnotmatch "(?m)^name: $skill\r?$" -or $body -notmatch '(?m)^description: \S') { throw "Invalid skill $skill" }
        }
        foreach ($link in [regex]::Matches($body, '\]\(([^)#]+)\)')) {
            if (!(Test-Path -LiteralPath (Join-Path (Split-Path $file) $link.Groups[1].Value))) { throw "Broken link in $path $link" }
        }
    }
    $base = (Resolve-Path -LiteralPath $Package).Path
    foreach ($item in Get-ChildItem -LiteralPath $base -Recurse -Force -File) {
        $path = $item.FullName.Substring($base.Length + 1).Replace('\','/')
        if ($path -match '^(skills|agents|docs/ai|\.agents|\.claude)/|(^|/)(AGENTS|SKILL|[^/]+\.agent)\.md$' -and $path -cnotin $expected) {
            throw "Unexpected AI file $path"
        }
    }
}

function Copy-PortableAi([string]$Package) {
    foreach ($path in Get-PortableAiFiles) {
        $dest = Join-Path $Package $path
        New-Item -ItemType Directory -Force -Path (Split-Path $dest) | Out-Null
        if ($path -like '*/references/*') {
            Copy-Item -LiteralPath (Join-Path $PSScriptRoot "../$path") -Destination $dest
        } else {
            Copy-Item -LiteralPath (Join-Path $PSScriptRoot "portable-ai/$path.in") -Destination $dest
        }
    }
    Test-PortableAi $Package
}
