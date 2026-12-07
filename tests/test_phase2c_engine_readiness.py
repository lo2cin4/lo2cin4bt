import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]
LAUNCHER = REPO_ROOT / "scripts" / "start_lo2cin4bt.ps1"
CONTRACT = REPO_ROOT / "scripts" / "lo2cin4bt_launcher_contract.ps1"
DEFAULT_TARGET = (REPO_ROOT.parent / ".cache" / "rust-target").as_posix()


def _resolve_settings(existing_target, startup_timeout, requested_wait=0):
    existing_expr = "$null" if existing_target is None else repr(existing_target)
    timeout_expr = "$null" if startup_timeout is None else repr(startup_timeout)
    command = (
        f". {{ {CONTRACT.read_text(encoding='utf-8')} }}; "
        f"Resolve-Lo2cin4btLauncherSettings -ProjectDataRoot {str(REPO_ROOT.parent).replace(chr(92), '/').__repr__()} "
        f"-ExistingCargoTargetDir {existing_expr} -StartupTimeoutRaw {timeout_expr} "
        f"-RequestedWaitSeconds {requested_wait} | ConvertTo-Json -Compress"
    )
    shell = shutil.which("powershell.exe") or shutil.which("pwsh")
    assert shell, "PowerShell is required to test the Windows launcher"
    completed = subprocess.run(
        [shell, "-NoProfile", "-NonInteractive", "-Command", command],
        check=True,
        capture_output=True,
        text=True,
        env=os.environ.copy(),
    )
    return json.loads(completed.stdout)


@pytest.mark.parametrize(
    ("existing_target", "startup_timeout", "requested_wait", "expected_target", "expected_timeout", "expected_wait"),
    [
        (None, None, 0, DEFAULT_TARGET, 600, 660),
        (None, "0", 0, DEFAULT_TARGET, 600, 660),
        (None, "-1", 0, DEFAULT_TARGET, 600, 660),
        (None, "abc", 0, DEFAULT_TARGET, 600, 660),
        (None, "999999999999999999999", 0, DEFAULT_TARGET, 600, 660),
        ("D:/custom-target", "900", 0, "D:/custom-target", 900, 960),
        ("D:/custom-target", "900", 90, "D:/custom-target", 900, 90),
    ],
)
def test_launcher_contract_resolves_target_and_wait_values(
    existing_target,
    startup_timeout,
    requested_wait,
    expected_target,
    expected_timeout,
    expected_wait,
):
    settings = _resolve_settings(existing_target, startup_timeout, requested_wait)
    settings["RustTargetDir"] = settings["RustTargetDir"].replace("\\", "/")

    assert settings == {
        "RustTargetDir": expected_target,
        "RustStartupTimeoutSeconds": expected_timeout,
        "WaitSeconds": expected_wait,
    }


def test_launcher_wait_window_covers_rust_service_startup_handshake():
    source = LAUNCHER.read_text(encoding="utf-8")

    assert "[int]$WaitSeconds = 0" in source
    assert "Resolve-Lo2cin4btLauncherSettings" in source
    assert "LO2CIN4BT_RUST_STARTUP_TIMEOUT_SECONDS" in source


def test_launcher_injects_project_local_cargo_target_dir():
    source = LAUNCHER.read_text(encoding="utf-8")

    assert "$RustTargetDir" in source
    assert "CARGO_TARGET_DIR" in source
    assert "$env:CARGO_TARGET_DIR = $RustTargetDir" in source
