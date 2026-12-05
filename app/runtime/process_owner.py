"""OS process identities used to reconcile abandoned registry rows."""
from datetime import datetime
from math import isfinite

import psutil


def current_owner() -> dict[str, int | float]:
    owner = psutil.Process()
    return {"owner_pid": owner.pid, "owner_process_started_at": owner.create_time()}


def interruption_code(row: dict, current_session: str | None, boot_time: float | None) -> str | None:
    session = row.get("server_session_id")
    if session and session == current_session:
        return None
    app_session = row.get("owner_type") == "app_server" and bool(session)
    pid = row.get("owner_pid")
    started = row.get("owner_process_started_at")
    if pid is not None or started is not None:
        if type(pid) is not int or pid <= 0 or type(started) not in (int, float) or not isfinite(started) or started <= 0:
            return None
        try:
            current = psutil.Process(pid)
            if current.create_time() == started and current.is_running():
                return None
        except psutil.NoSuchProcess:
            pass
        except (psutil.AccessDenied, OSError):
            return None
        return "interrupted_orphan_session" if app_session else "interrupted_orphan_process"
    # A legacy timestamp after boot cannot establish whether another process is alive.
    if boot_time is None:
        return None
    try:
        created = datetime.fromisoformat(row["created_at"])
        if created.tzinfo is None or created.timestamp() >= boot_time:
            return None
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None
    return "interrupted_orphan_session" if app_session else "legacy_orphan_reconciled"


def current_boot_time() -> float | None:
    try:
        return psutil.boot_time()
    except (psutil.Error, OSError):
        return None
