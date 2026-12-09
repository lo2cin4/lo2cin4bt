"""Publish bounded run projections for the desktop registry reader."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from app.api.shared_chart_series import SharedChartSeriesStore
from app.runtime.file_generation import FileGenerationPlan, FileGenerations
from app.runtime.result_package import ResultPackageError

_RUN_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,254}")
_DECORATION_ARTIFACTS = {"portfolio_metadata_json", "wfa_parquet"}


@dataclass(frozen=True)
class ReadEvidence:
    root: Path
    paths: tuple[Path, ...]
    plan: FileGenerationPlan
    generation: tuple

    @classmethod
    def capture(cls, root: Path, paths: set[Path], view: FileGenerations) -> ReadEvidence | None:
        ordered = tuple(sorted(paths))
        if any(not path.is_relative_to(root) or ".." in path.parts for path in ordered):
            return None
        plan = FileGenerationPlan(ordered, root)
        try:
            return cls(root, ordered, plan, plan.read(view))
        except OSError:
            return None

    def publish(self, view: FileGenerations, kind: str, run_id: str, value: Any) -> None:
        if not _RUN_ID.fullmatch(run_id) or run_id.endswith("."):
            return
        try:
            if self.generation != self.plan.read(view):
                return
            files = {
                path.relative_to(self.root).as_posix(): _wire_generation(entry)
                for path, entry in zip(self.paths, self.generation[1], strict=True)
            }
            directory = self.root / "outputs" / "app" / "read_side" / kind
            if directory.resolve() != directory:
                return
            destination = directory / f"{run_id}.json"
            if destination.is_file():
                previous = SharedChartSeriesStore.read_json(destination)
                if isinstance(previous, dict) and previous.get("evidence") == "result_package":
                    return
            SharedChartSeriesStore.write_json(destination, {
                "schema_version": "desktop_run_projection.v1",
                "run_id": run_id,
                "kind": kind,
                "files": files,
                "value": value,
            })
        except (OSError, ValueError):
            # Readers still return their fully validated Python result.
            return


def _wire_generation(entry: tuple | None) -> list[int] | None:
    if entry is None:
        return None
    if os.name == "nt":
        _, modified, size, changed, birth, file_id, attrs = entry
        return [size, birth, modified, changed, file_id % (1 << 64), attrs]
    _, modified, size, changed, _, inode, _ = entry
    mod_seconds, mod_ns = divmod(modified, 1_000_000_000)
    change_seconds, change_ns = divmod(changed, 1_000_000_000)
    return [size, inode, mod_seconds % (1 << 64), mod_ns, change_seconds % (1 << 64), change_ns]


def decoration_evidence(service: Any, run_id: str, view: FileGenerations) -> ReadEvidence | None:
    if not _RUN_ID.fullmatch(run_id) or run_id.endswith("."):
        return None
    locations = service.registry.resolve_run_paths(run_id)
    snapshot = locations["snapshot_dir"]
    run_snapshot = snapshot / "run_snapshot.json"
    paths = {
        locations["run_registry"], locations["result_package"], run_snapshot,
        snapshot / "strategy_run.json", snapshot / "backtest_result_index.json",
        service.payloads._mode_registry_path(),
    }
    try:
        # Record the files naming additional dependencies before discovering them.
        if ReadEvidence.capture(service.repo_root, paths, view) is None:
            return None
        if view.file(locations["result_package"]) is None:
            return None
        package = service.registry.result_packages.load_committed(
            run_id, artifact_types=frozenset(_DECORATION_ARTIFACTS),
        )
        paths.update(locations["app_root"] / record["relative_path"] for record in package["artifacts"])
        raw = service.payloads._load_json(run_snapshot, {})
        for section, key, field in (
            ("resolved_configs", "run_config", "config_path"),
            ("resolved_configs", "strategy_run", "config_path"),
            ("resolved_configs", "backtester_config", "strategy_contract_path"),
            ("contract_refs", "strategy_contract", "path"),
        ):
            reference = raw.get(section, {}).get(key, {}).get(field)
            if isinstance(reference, str) and reference.strip():
                paths.add(service.repo_root / reference.strip())
        return ReadEvidence.capture(service.repo_root, paths, view)
    except (AttributeError, OSError, ResultPackageError, ValueError):
        return None


def current_registry_row(service: Any, row: dict) -> bool:
    """Bind a projection to the registry row that the Python reader selected."""
    try:
        path = Path(row["registry_path"])
        raw = service.registry.load_registry_entry(row["run_id"])
        return service.registry._registry_summary(raw, path) == row
    except (KeyError, OSError, TypeError, ValueError):
        return False
