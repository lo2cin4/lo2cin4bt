# Only reviewed research guides and standalone references belong in the archive.
function Get-PortableAiFiles {
    'AGENTS.md'
    'docs/ai/AI_MANUAL_SKILL.md'
    foreach ($skill in 'lo2cin4bt','lo2cin4bt-strategy-builder','lo2cin4bt-backtesting','lo2cin4bt-performance-analysis') {
        "skills/$skill/SKILL.md"
        ".agents/skills/$skill/SKILL.md"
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
        if ($path -cmatch '^(?:\.agents/)?skills/([^/]+)/SKILL.md$') {
            $skill = $Matches[1]
            if ($body -cnotmatch "(?m)^name: $skill\r?$" -or $body -notmatch '(?m)^description: \S') { throw "Invalid skill $skill" }
        }
        foreach ($link in [regex]::Matches($body, '\]\(([^)#]+)\)')) {
            if (!(Test-Path -LiteralPath (Join-Path (Split-Path $file) $link.Groups[1].Value))) { throw "Broken link in $path $link" }
        }
    }
    $manual = Get-Content -Raw -Encoding UTF8 -LiteralPath (Join-Path $Package 'docs/ai/AI_MANUAL_SKILL.md')
    foreach ($token in '--research','--through','--headless','-AsHashtable','/dashboard','end_date','stitched_oos',
            'pit_data.v1','factor_table.v1','alpha_signal.v1','/api/factor-research/overview','DSR','PBO','FDR','MDI','MDA','SFI') {
        if (!$manual.Contains($token)) { throw "Missing portable research instruction: $token" }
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
        if ($path -like '.agents/*') {
            # Codex discovers these small entry points. Keep the actual guides in one place.
            $guide = $path.Substring('.agents/'.Length)
            $body = Get-Content -Raw -Encoding UTF8 -LiteralPath (Join-Path $Package $guide)
            $header = [regex]::Match($body, '(?s)^---\r?\n.*?\r?\n---').Value
            $entry = $header + [Environment]::NewLine + [Environment]::NewLine +
                "Read [the full skill](../../../$guide) and [the workspace instructions](../../../AGENTS.md) before proceeding."
            [IO.File]::WriteAllText($dest, $entry)
        } elseif ($path -like '*/references/*') {
            Copy-Item -LiteralPath (Join-Path $PSScriptRoot "../$path") -Destination $dest
        } else {
            Copy-Item -LiteralPath (Join-Path $PSScriptRoot "portable-ai/$path.in") -Destination $dest
        }
    }
    Test-PortableAi $Package
}
