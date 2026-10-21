function Resolve-Lo2cin4btLauncherSettings {
    param(
        [Parameter(Mandatory = $true)][string]$ProjectDataRoot,
        [string]$ExistingCargoTargetDir,
        [string]$StartupTimeoutRaw,
        [int]$RequestedWaitSeconds = 0
    )

    $rustTargetDir = if ([string]::IsNullOrWhiteSpace($ExistingCargoTargetDir)) {
        Join-Path $ProjectDataRoot ".cache\rust-target"
    } else {
        $ExistingCargoTargetDir
    }

    $rustStartupTimeoutSeconds = 600
    $parsedStartupTimeoutSeconds = 0
    if (
        [int]::TryParse($StartupTimeoutRaw, [ref]$parsedStartupTimeoutSeconds) -and
        $parsedStartupTimeoutSeconds -gt 0
    ) {
        $rustStartupTimeoutSeconds = $parsedStartupTimeoutSeconds
    }

    $startupGraceSeconds = 60
    $waitSeconds = if ($RequestedWaitSeconds -gt 0) {
        $RequestedWaitSeconds
    } else {
        $rustStartupTimeoutSeconds + $startupGraceSeconds
    }

    [pscustomobject]@{
        RustTargetDir = $rustTargetDir
        RustStartupTimeoutSeconds = $rustStartupTimeoutSeconds
        WaitSeconds = $waitSeconds
    }
}
