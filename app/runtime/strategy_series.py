"""Stable strategy-run series identity for read-side catalog projections.

The identity is derived from the immutable, normalized ``strategy_run`` snapshot.
Display labels and config filenames are deliberately not identities.  A missing or
invalid snapshot is isolated to its own run so catalog grouping can never merge
unverified records by guesswork.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

MAX_STRATEGY_RUN_SNAPSHOT_BYTES = 2 * 1024 * 1024
SERIES_ID_PREFIX = "strategy-run-sha256:"
ISOLATED_ID_PREFIX = "isolated-run-sha256:"
NON_EXECUTION_PLATFORM_FIELDS = {
    "created_at",
    "display_label",
    "is_default",
    "run_type",
}
NON_EXECUTION_METADATA_FIELDS = {"example", "local_research_only", "notes"}


@dataclass(frozen=True)
class StrategySeriesIdentity:
    series_id: str
    status: str
    workflow: str = ""


def strategy_series_id(payload: Any) -> str:
    """Return a deterministic identity for one normalized execution contract."""

    if not isinstance(payload, dict) or payload.get("schema_version") != "strategy_run":
        raise ValueError("Strategy series identity requires a strategy_run object")
    platform = payload.get("platform")
    if not isinstance(platform, dict) or not str(platform.get("workflow_id") or ""):
        raise ValueError("Strategy series identity requires platform.workflow_id")
    # These schema fields describe presentation/documentation, not calculations.
    # Keep every other current and future field fail-closed in the fingerprint.
    projected = dict(payload)
    projected["platform"] = {
        key: value
        for key, value in platform.items()
        if key not in NON_EXECUTION_PLATFORM_FIELDS
    }
    metadata = payload.get("metadata")
    if isinstance(metadata, dict):
        projected["metadata"] = {
            key: value
            for key, value in metadata.items()
            if key not in NON_EXECUTION_METADATA_FIELDS
        }
    encoded = json.dumps(
        projected,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return SERIES_ID_PREFIX + hashlib.sha256(encoded).hexdigest()


def _isolated(run_id: str) -> StrategySeriesIdentity:
    digest = hashlib.sha256(str(run_id).encode("utf-8")).hexdigest()
    return StrategySeriesIdentity(ISOLATED_ID_PREFIX + digest, "isolated")


def load_strategy_series_identity(registry: Any, run_id: str) -> StrategySeriesIdentity:
    """Read a bounded local snapshot, failing safe to a run-unique identity."""

    try:
        paths = registry.resolve_run_paths(run_id)
        root = Path(registry.app_paths["run_snapshots"]).resolve(strict=True)
        snapshot_dir = Path(paths["snapshot_dir"])
        expected_dir = root / str(run_id)
        if (
            snapshot_dir.is_symlink()
            or snapshot_dir.resolve(strict=True) != expected_dir
        ):
            return _isolated(run_id)
        path = snapshot_dir / "strategy_run.json"
        if path.is_symlink() or not path.is_file():
            return _isolated(run_id)
        resolved = path.resolve(strict=True)
        if not resolved.is_relative_to(expected_dir):
            return _isolated(run_id)
        size = resolved.stat().st_size
        if size < 2 or size > MAX_STRATEGY_RUN_SNAPSHOT_BYTES:
            return _isolated(run_id)
        raw = resolved.read_bytes()
        if len(raw) != size:
            return _isolated(run_id)

        def reject_constant(value: str) -> None:
            raise ValueError(f"Invalid JSON number: {value}")

        payload = json.loads(raw.decode("utf-8-sig"), parse_constant=reject_constant)
        series_id = strategy_series_id(payload)
        workflow = str(payload["platform"]["workflow_id"])
        return StrategySeriesIdentity(series_id, "verified", workflow)
    except (KeyError, OSError, UnicodeError, ValueError, TypeError, RecursionError):
        return _isolated(run_id)
