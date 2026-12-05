from datetime import datetime, timezone
from pathlib import Path
import subprocess
import sys

import psutil
import pytest

from app.runtime.process_owner import current_owner
from app.runtime.registry import AppRegistry


def test_reconcile_app_cli_and_legacy_without_touching_live_or_completed(tmp_path, monkeypatch):
    registry = AppRegistry(tmp_path)
    boot = 1_700_000_000
    monkeypatch.setattr("app.runtime.registry.current_boot_time", lambda: boot)
    before_boot = datetime.fromtimestamp(boot - 60, timezone.utc).isoformat()
    after_boot = datetime.fromtimestamp(boot + 60, timezone.utc).isoformat()
    owner = current_owner()
    with subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=subprocess.PIPE) as child:
        dead_owner = {"owner_pid": child.pid, "owner_process_started_at": psutil.Process(child.pid).create_time()}
        child.communicate(timeout=10)

    scenarios = [
        ("current", "app_server", "live", owner, "running", after_boot, None),
        ("other-live", "app_server", "other", owner, "running", after_boot, None),
        ("old-app", "app_server", "previous", dead_owner, "running", after_boot, "interrupted_orphan_session"),
        ("dead-cli", "direct_runtime", None, dead_owner, "running", after_boot, "interrupted_orphan_process"),
        ("reused-pid", "direct_runtime", None, {**owner, "owner_process_started_at": owner["owner_process_started_at"] - 1},
         "running", after_boot, "interrupted_orphan_process"),
        ("legacy-old", "direct_runtime", None, {}, "running", before_boot, "legacy_orphan_reconciled"),
        ("legacy-uncertain", "app_server", "unknown", {}, "running", after_boot, None),
        ("completed", "direct_runtime", None, dead_owner, "completed", before_boot, None),
    ]
    for run, owner_type, session, identity, status, created, _ in scenarios:
        path = registry.build_run_paths(run)["run_registry"]
        registry._write_json(path, dict(run_id=run, owner_type=owner_type, server_session_id=session,
                            status=status, created_at=created, **identity))
        registry.write_stage_status(run, {"run_id": run, "status": status, "stages": []})
    before = {run: [Path(registry.resolve_run_paths(run)[key]).read_bytes() for key in ("run_registry", "stage_status")]
              for run, *_ in scenarios}
    closed = registry.fail_interrupted_runs(completed_at=after_boot, message="interrupted", current_server_session_id="live")
    assert closed == 4
    for run, _, _, _, status, _, code in scenarios:
        if code is None:
            assert [Path(registry.resolve_run_paths(run)[key]).read_bytes() for key in ("run_registry", "stage_status")] == before[run]
        else:
            row = registry.load_registry_entry(run)
            stage = registry.load_stage_status(run)
            assert row["status"] == stage["status"] == "failed"
            assert row["failure"] == stage["failure"]
            assert row["failure"]["error_code"] == code
    assert registry.fail_interrupted_runs(completed_at=after_boot, message="interrupted", current_server_session_id="live") == 0


@pytest.mark.parametrize("entrypoint", ["app-run-center", "runtime-direct", "cli"])
def test_writer_binds_identity_once(tmp_path, entrypoint):
    registry = AppRegistry(tmp_path)
    row = {"run_id": "owned", "entrypoint": entrypoint, "status": "running"}
    registry.write_registry_entry(row)
    assert all(row[key] == value for key, value in current_owner().items())
    registry.write_registry_entry({"run_id": "owned", "entrypoint": entrypoint, "status": "completed"})
    saved = registry.load_registry_entry("owned")
    assert saved["status"] == "completed"
    assert all(saved[key] == value for key, value in current_owner().items())
