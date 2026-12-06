from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

from app.runtime.file_generation import FileGenerationPlan, FileGenerations
from app.runtime.result_package import ResultPackageError
from runtime_contracts.windows_path_io import read_bytes

# Only artifacts validated/read by the selector are dependencies here.
# Detail-only curves, ledgers, shard indexes and financial payloads have their
# own verification and are never served from this index.
_NAVIGATION_AUTHORITY_TYPES = {
    "canonical_result_bundle_json",
    "engine_request_collection.v2",
    "portfolio_matrix_summary_json",
    "portfolio_metadata_json",
}
_OVERVIEW_INDEX = "metrics_overview_payload.json"


@dataclass(frozen=True)
class SelectorEvidence:
    plan: FileGenerationPlan
    snapshot: Path
    version: tuple

    def matches(self, view: FileGenerations) -> bool:
        return self.version == (self.plan.read(view), view.directory(self.snapshot))

    @classmethod
    def inspect(cls, service: Any, row: dict, view: FileGenerations) -> SelectorEvidence | None:
        run_id = row["run_id"]
        paths = service.registry.resolve_run_paths(run_id)
        app_root = paths["app_root"]
        snapshot = paths["snapshot_dir"]
        marker_paths = (
            paths["run_registry"], paths["result_package"], paths["artifact_manifest"],
            snapshot / "run_snapshot.json", snapshot / "strategy_run.json",
            paths["chart_payload_dir"] / _OVERVIEW_INDEX,
        )
        # Discover committed locators and historical config references after
        # recording the generations of the files which name those dependencies.
        FileGenerationPlan(marker_paths, service.repo_root).read(view)
        view.directory(snapshot)
        deps = set(marker_paths)
        try:
            package = service.registry.result_packages.load_committed(
                run_id, artifact_types=frozenset(_NAVIGATION_AUTHORITY_TYPES),
                artifact_filenames=frozenset({_OVERVIEW_INDEX}),
            )
        except ResultPackageError as exc:
            if not exc.is_preverification_absence:
                raise
            package = {}
        records = package.get("artifacts", [])
        portfolio_paths = []
        for record in records:
            path = app_root / record["relative_path"]
            if record["artifact_type"] in _NAVIGATION_AUTHORITY_TYPES or path.name == _OVERVIEW_INDEX:
                deps.add(path)
            if record["artifact_type"] == "portfolio_matrix_summary_json" or (
                record["artifact_type"] == "portfolio_metadata_json"
                and any(tag in path.name.lower() for tag in ("portfolio_matrix_summary", "portfolio-matrix-summary"))
            ):
                portfolio_paths.append(path)

        for path in portfolio_paths:
            view.file(path)
            # Summary-only rows can verify additional nested locator files.
            # Keep them on the full reader until those proofs are also indexed.
            try:
                summary = json.loads(read_bytes(path))
            except (OSError, ValueError):
                return None
            if not isinstance(summary, dict) or not isinstance(summary.get("rows"), list):
                return None
            if any(isinstance(item, dict) and item.get("detail_available") is False for item in summary["rows"]):
                return None

        if portfolio_paths:
            # The historical portfolio summary also looks up display metadata
            # referenced by run_snapshot.json, including missing references.
            deps.add(service.payloads._mode_registry_path())
            payload = service.registry._read_json(snapshot / "run_snapshot.json", {})
            if isinstance(payload, dict):
                resolved = payload.get("resolved_configs")
                references = payload.get("contract_refs")
                for container, key, field in (
                    (resolved, "run_config", "config_path"),
                    (resolved, "strategy_run", "config_path"),
                    (references, "strategy_contract", "path"),
                    (resolved, "backtester_config", "strategy_contract_path"),
                ):
                    reference = container.get(key) if isinstance(container, dict) else None
                    value = reference.get(field) if isinstance(reference, dict) else None
                    if isinstance(value, str) and value.strip():
                        deps.add(service.repo_root / value.strip())

        if any(".." in path.parts or not path.is_relative_to(service.repo_root) for path in deps):
            return None
        plan = FileGenerationPlan(tuple(sorted(deps)), service.repo_root)
        return cls(plan, snapshot, (plan.read(view), view.directory(snapshot)))
