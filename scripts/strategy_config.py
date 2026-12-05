"""Check or save an authored strategy_run using the formal preparation path."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import threading
from datetime import datetime
from pathlib import Path

from autorunner.StrategyPreparation_autorunner import prepare_strategy_run
from backtester.StrategyRunConfig_backtester import is_strategy_run_schema_version

REPO = Path(__file__).resolve().parents[1]
RUNS = (REPO / "workspace" / "runs").resolve()
_SAVE_LOCK = threading.RLock()


def _target(path: Path, *, runs_root: Path = RUNS) -> Path:
    if path.is_symlink():
        raise ValueError("CONFIG target must not be a symlink")
    target = path.resolve()
    if target.parent != runs_root.resolve() or target.suffix.lower() != ".json":
        raise ValueError("CONFIG target must be a JSON file directly in workspace/runs")
    return target


def _is_historical_weight_config(content: bytes | None) -> bool:
    if content is None:
        return False
    try:
        document = json.loads(content.decode("utf-8-sig"))
    except ValueError:
        return False
    if not isinstance(document, dict) or not is_strategy_run_schema_version(document.get("schema_version")):
        return False
    simulation = document.get("simulation")
    if not isinstance(simulation, dict):
        return False
    account = simulation.get("account")
    return (
        isinstance(account, dict)
        and account.get("balance_mode") == "normalized_equity"
        and "cash_quantity_capability" not in simulation
        and "perpetual_execution_config" not in simulation
    )


def check_content(target: Path, content: bytes) -> dict:
    existing = target.read_bytes() if target.is_file() else None
    return _check_content(target, content, existing)


def _check_content(target: Path, content: bytes, existing: bytes | None) -> dict:
    config, _ = prepare_strategy_run(
        str(target), content=content, new_account_only=not _is_historical_weight_config(existing),
    )
    request = config.engine_request
    return {"status":"static_preflight_passed_data_pending", "config_path":str(target),
        "content_sha256":hashlib.sha256(content).hexdigest(), "request_hash":request["request_hash"],
        "workflow":request["workflow"].get("workflow_id"), "window":request["workflow"].get("window")}


def save_content(target: Path, content: bytes, *, expected_current_sha256: str | None = None, runs_root: Path | None = None) -> dict:
    with _SAVE_LOCK:
        return _save_content(target, content, expected_current_sha256=expected_current_sha256, runs_root=runs_root)


def _save_content(target: Path, content: bytes, *, expected_current_sha256: str | None, runs_root: Path | None) -> dict:
    target = _target(target, runs_root=runs_root if runs_root is not None else RUNS)
    old_bytes = target.read_bytes() if target.exists() else None
    old_hash = hashlib.sha256(old_bytes).hexdigest() if old_bytes is not None else None
    if expected_current_sha256 is not None and old_hash != expected_current_sha256:
        raise ValueError("CONFIG changed since it was opened; reload before saving")
    # Classify the same bytes used by the optimistic concurrency and backup checks.
    result = _check_content(target, content, old_bytes)
    stage = target.with_name(f".{target.name}.{secrets.token_hex(8)}.pending")
    backup = None
    try:
        with stage.open("xb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        if hashlib.sha256(stage.read_bytes()).hexdigest() != result["content_sha256"]:
            raise ValueError("staged CONFIG changed during save")
        current_bytes = target.read_bytes() if target.exists() else None
        current_hash = (
            hashlib.sha256(current_bytes).hexdigest() if current_bytes is not None else None
        )
        if current_hash != old_hash or target.is_symlink():
            raise ValueError("CONFIG changed during validation; reload before saving")
        if current_bytes is not None:
            stamp = datetime.now().strftime("%Y%m%d-%H%M%S%f")[:-3] + secrets.token_hex(3)
            backup = target.with_name(f".{target.name}.{stamp}.backup")
            with backup.open("xb") as backup_stream:
                backup_stream.write(current_bytes)
                backup_stream.flush()
                os.fsync(backup_stream.fileno())
        os.replace(stage, target)
    except Exception:
        stage.unlink(missing_ok=True)
        raise
    if hashlib.sha256(target.read_bytes()).hexdigest() != result["content_sha256"]:
        raise ValueError(f"saved CONFIG differs from validated content; backup={backup}")
    return {**result, "status":"saved_static_preflight_passed_data_pending", "backup_path":str(backup) if backup else None}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    check = sub.add_parser("check", help="preflight an existing strategy_run JSON")
    check.add_argument("config", type=Path)
    save = sub.add_parser("save", help="preflight draft bytes for target, then save those exact bytes")
    save.add_argument("target", type=Path)
    save.add_argument("--draft", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "check":
        path = args.config.resolve(strict=True)
        result = check_content(path, path.read_bytes())
    else:
        result = save_content(args.target, args.draft.read_bytes())
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
