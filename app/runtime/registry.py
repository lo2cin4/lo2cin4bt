from __future__ import annotations

import json
import os
import shutil
import tempfile
import threading
from json import JSONDecodeError
from pathlib import Path
from typing import Any, Dict, List, Optional

from runtime_contracts.windows_path_io import io_path, is_file, read_text

from utils.path_resolver import (
    build_app_run_paths,
    ensure_app_outputs_structure,
)
from .artifact_coordination import coordinate
from .module_identity import canonical_module_id, module_matches
from .process_owner import current_boot_time, current_owner, interruption_code
from .file_generation import FileGenerations
from .result_package import ResultPackageStore
from .result_dependencies import ResultDependencies


class AppRegistry:
    """Filesystem-backed registry for app-managed runs."""

    _latest_runs_lock = threading.RLock()

    def __init__(self, repo_root: Path):
        self.repo_root = Path(repo_root).resolve()
        self.app_paths = ensure_app_outputs_structure(self.repo_root)
        self.result_packages = ResultPackageStore(self.app_paths["root"])
        self.result_dependencies = ResultDependencies(self.app_paths["root"])
        self._selector_registry_rows = {}

    def coordinate_benchmark(self, baseline_run_id: str):
        return coordinate(self.app_paths["root"], baseline_run_id, "projection")

    @staticmethod
    def _read_json(path: Path, default: Any) -> Any:
        if not is_file(path):
            return default
        try:
            text = read_text(path, encoding="utf-8-sig").strip()
            if not text:
                raise ValueError(f"JSON artifact is empty: {path}")
            return json.loads(text)
        except (OSError, JSONDecodeError) as exc:
            raise ValueError(f"Unable to read JSON artifact {path}: {exc}") from exc

    @staticmethod
    def _write_json(path: Path, payload: Any) -> None:
        parent = io_path(path.parent)
        os.makedirs(parent, exist_ok=True)
        encoded = json.dumps(payload, ensure_ascii=False, indent=2, default=str)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{path.name}.",
            suffix=".tmp",
            dir=parent,
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp_name, io_path(path))
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

    def build_run_paths(self, run_id: str) -> Dict[str, Path]:
        return build_app_run_paths(self.repo_root, run_id, create=True)

    def resolve_run_paths(self, run_id: str) -> Dict[str, Path]:
        """Resolve run paths for reads without creating an empty run shell."""
        return build_app_run_paths(self.repo_root, run_id, create=False)

    def write_registry_entry(self, payload: Dict[str, Any]) -> Path:
        run_id = str(payload["run_id"])
        paths = self.build_run_paths(run_id)
        if "owner_pid" not in payload and "owner_process_started_at" not in payload:
            if is_file(paths["run_registry"]):
                previous = self.load_registry_entry(run_id)
                payload.update({key: previous[key] for key in ("owner_pid", "owner_process_started_at") if key in previous})
            else:
                payload.update(current_owner())
        self._write_json(paths["run_registry"], payload)
        self._update_latest_runs(payload, paths["run_registry"])
        return paths["run_registry"]

    def write_stage_status(self, run_id: str, payload: Dict[str, Any]) -> Path:
        path = self.build_run_paths(run_id)["stage_status"]
        self._write_json(path, payload)
        return path

    def write_artifact_manifest(self, run_id: str, payload: Dict[str, Any]) -> Path:
        path = self.build_run_paths(run_id)["artifact_manifest"]
        self._write_json(path, payload)
        return path

    def write_snapshot_file(self, run_id: str, name: str, payload: Any) -> Path:
        path = self.build_run_paths(run_id)["snapshot_dir"] / name
        self._write_json(path, payload)
        return path

    def list_runs(
        self,
        *,
        module: Optional[str] = None,
        status: Optional[str] = None,
        selector_generations: FileGenerations | None = None,
    ) -> List[Dict[str, Any]]:
        latest_runs = (self._refresh_latest_runs_cache() if selector_generations is None
                       else self._read_selector_registry(selector_generations))
        rows: List[Dict[str, Any]] = []
        for item in latest_runs:
            if not isinstance(item, dict):
                continue
            if module and not module_matches(str(item.get("module", "")), module):
                continue
            if status and str(item.get("status", "")) != status:
                continue
            payload = dict(item)
            payload["module"] = canonical_module_id(str(payload.get("module", "")))
            rows.append(payload)
        return rows[:100]

    def list_benchmark_source_runs(self, *, provider: str, symbols: set[str]) -> List[Dict[str, Any]]:
        """Read source candidates without applying the UI's latest-100 limit.

        Missing metadata is not evidence of incompatibility; the benchmark
        resolver still verifies the committed package and complete source.
        """
        rows = []
        for path in self.app_paths["run_registry"].glob("*.json"):
            payload = self._read_json(path, {})
            if not isinstance(payload, dict) or not payload.get("run_id") or payload.get("status") != "completed":
                continue
            source_provider = payload.get("provider")
            source_symbols = payload.get("symbols")
            if source_provider and source_provider != provider:
                continue
            if isinstance(source_symbols, list) and source_symbols and not symbols.issubset(set(source_symbols)):
                continue
            rows.append(self._registry_summary(payload, path))
        rows.sort(key=lambda item: str(item.get("created_at", "")), reverse=True)
        return rows

    def load_registry_entry(self, run_id: str) -> Dict[str, Any]:
        path = self.resolve_run_paths(run_id)["run_registry"]
        return self._read_json(path, {})

    def load_stage_status(self, run_id: str) -> Dict[str, Any]:
        path = self.resolve_run_paths(run_id)["stage_status"]
        return self._read_json(path, {})

    def load_artifact_manifest(self, run_id: str, *, artifact_types: frozenset[str] | None = None, artifact_filenames: frozenset[str] | None = None) -> Dict[str, Any]:
        package = self.result_packages.load_committed(
            run_id, artifact_types=artifact_types, artifact_filenames=artifact_filenames,
        )
        artifacts = []
        for record in package["artifacts"]:
            relative = str(record["relative_path"])
            artifacts.append(
                {
                    **record,
                    "path": str((self.app_paths["root"] / relative).resolve()),
                    "status": "ready",
                }
            )
        return {
            "schema_version": package["schema_version"],
            "contract_id": package["contract_id"],
            "run_id": package["run_id"],
            "workflow": package["workflow"],
            "status": package["status"],
            "artifacts": artifacts,
        }

    def publish_result_package(
        self,
        *,
        run_id: str,
        workflow: str,
        candidates: Any,
        artifacts: Any,
    ) -> Dict[str, Any]:
        """Publish the sole committed locator after all artifacts are closed."""

        return self.result_packages.publish(
            run_id=run_id,
            workflow=workflow,
            candidates=candidates,
            artifacts=artifacts,
        )

    def append_result_package_artifacts(
        self,
        *,
        run_id: str,
        artifacts: Any,
        replace_artifact_types: Any = (),
    ) -> Dict[str, Any]:
        """Atomically add closed derived artifacts through the canonical writer."""

        return self.result_packages.append_artifacts(
            run_id=run_id,
            artifacts=artifacts,
            replace_artifact_types=replace_artifact_types,
        )

    def verified_artifact_path(self, run_id: str, item: Dict[str, Any]) -> Path:
        """Resolve and verify one artifact selected from the committed package."""

        path = Path(str(item.get("path") or ""))
        self.result_packages.verify_artifact_path(run_id, path)
        return path.resolve()

    def load_committed_result_package(self, run_id: str) -> Dict[str, Any]:
        return self.result_packages.list_metadata(run_id)

    def delete_run_artifacts(self, run_id: str) -> List[str]:
        """Remove app-managed files for a canceled run and unregister it."""
        run_id_text = str(run_id or "").strip()
        if not run_id_text:
            return []
        with self.result_dependencies.deletion_guard(run_id_text):
            return self._delete_unreferenced_run_artifacts(run_id_text)

    def _delete_unreferenced_run_artifacts(self, run_id_text: str) -> List[str]:
        paths = self.resolve_run_paths(run_id_text)
        removed: List[str] = []
        failures: List[str] = []
        for key in (
            "run_registry",
            "artifact_manifest",
            "stage_status",
            "snapshot_dir",
            "chart_payload_dir",
            "ai_review_dir",
            "screenshot_dir",
        ):
            path = paths[key]
            resolved = path.resolve()
            root = self.app_paths["root"].resolve()
            if resolved == root or not resolved.is_relative_to(root):
                raise ValueError("Run cleanup target escaped managed app output")
            try:
                if path.is_dir():
                    shutil.rmtree(path)
                    removed.append(str(path))
                elif path.exists():
                    path.unlink()
                    removed.append(str(path))
            except OSError:
                failures.append(str(path))
        package_path = self.result_packages.commit_path(run_id_text)
        try:
            if package_path.exists():
                package_path.unlink()
                removed.append(str(package_path))
        except OSError:
            failures.append(str(package_path))
        self._refresh_latest_runs_cache()
        if failures:
            raise OSError("Run cleanup incomplete; dependencies retained: " + ", ".join(failures))
        return removed

    def fail_interrupted_runs(
        self,
        *,
        completed_at: str,
        message: str,
        current_server_session_id: Optional[str] = None,
    ) -> int:
        closed = 0
        boot_time = current_boot_time()
        for item in self._registry_summaries():
            if not isinstance(item, dict):
                continue
            status = str(item.get("status", "")).lower()
            if status not in {"queued", "running"}:
                continue
            run_id = str(item.get("run_id", "")).strip()
            if not run_id:
                continue

            registry_payload = self.load_registry_entry(run_id)
            if not isinstance(registry_payload, dict) or not registry_payload:
                continue
            if str(registry_payload.get("status", "")).lower() not in {
                "queued",
                "running",
            }:
                continue
            reason = interruption_code(registry_payload, current_server_session_id, boot_time)
            if reason is None:
                continue

            registry_payload["status"] = "failed"
            registry_payload["completed_at"] = completed_at
            try:
                prior_error_count = int(registry_payload.get("error_count") or 0)
            except (TypeError, ValueError):
                prior_error_count = 0
            registry_payload["error_count"] = max(prior_error_count, 1)
            errors = registry_payload.get("errors")
            if not isinstance(errors, list):
                errors = []
            if message not in errors:
                errors.append(message)
            registry_payload["errors"] = errors

            stage_status = self.load_stage_status(run_id)
            stage_name = registry_payload.get("current_stage") or "config_validation"
            failure = {
                "schema_version": "run_failure.v1",
                "error_code": reason,
                "stage": stage_name,
                "message": message,
            }
            if not isinstance(stage_status, dict) or not stage_status:
                stage_status = {"run_id": run_id, "stages": []}
            if isinstance(stage_status, dict):
                stage_status["status"] = "failed"
                stages = stage_status.get("stages")
                if isinstance(stages, list):
                    failed_stage = None
                    for stage in stages:
                        if not isinstance(stage, dict):
                            continue
                        if str(stage.get("status", "")).lower() in {
                            "pending",
                            "running",
                            "queued",
                        }:
                            failed_stage = stage
                            break
                    if failed_stage is None:
                        for stage in stages:
                            if isinstance(stage, dict) and str(
                                stage.get("status", "")
                            ).lower() not in {"completed", "skipped"}:
                                failed_stage = stage
                                break
                    if isinstance(failed_stage, dict):
                        failed_stage["status"] = "failed"
                        failed_stage["message"] = message
                        failed_stage["failure"] = failure
                        stage_status["current_stage"] = failed_stage.get(
                            "stage", stage_status.get("current_stage")
                        )
                stage_name = stage_status.get("current_stage") or stage_name
                failure["stage"] = stage_name
                stage_status["current_stage"] = stage_name
                stage_status["failure"] = failure
                self.write_stage_status(run_id, stage_status)

            registry_payload["current_stage"] = stage_name
            registry_payload["current_stage_message"] = message
            registry_payload["failure"] = failure
            self.write_registry_entry(registry_payload)
            closed += 1
        return closed

    def _update_latest_runs(
        self, registry_payload: Dict[str, Any], registry_path: Path
    ) -> None:
        del registry_payload, registry_path
        self._refresh_latest_runs_cache()

    @staticmethod
    def _registry_summary(
        registry_payload: Dict[str, Any], registry_path: Path
    ) -> Dict[str, Any]:
        return {
            "run_id": registry_payload.get("run_id"),
            "module": canonical_module_id(str(registry_payload.get("module", ""))),
            "entrypoint": registry_payload.get("entrypoint"),
            "owner_type": registry_payload.get("owner_type"),
            "server_session_id": registry_payload.get("server_session_id"),
            "owner_pid": registry_payload.get("owner_pid"),
            "owner_process_started_at": registry_payload.get("owner_process_started_at"),
            "status": registry_payload.get("status"),
            "created_at": registry_payload.get("created_at"),
            "completed_at": registry_payload.get("completed_at"),
            "config_filename": registry_payload.get("config_filename"),
            "symbol": registry_payload.get("symbol"),
            "execution_stream_id": registry_payload.get("execution_stream_id"),
            "decision_stream_id": registry_payload.get("decision_stream_id"),
            "execution_bar_spec": registry_payload.get("execution_bar_spec"),
            "strategy_mode": registry_payload.get("strategy_mode"),
            "semantic_label": registry_payload.get("semantic_label"),
            "display_label": registry_payload.get("display_label"),
            "run_type": registry_payload.get("run_type"),
            "is_default": registry_payload.get("is_default") is True,
            "data_lineage_manifest_path": registry_payload.get(
                "data_lineage_manifest_path"
            ),
            "lineage_status": registry_payload.get("lineage_status"),
            "warning_count": registry_payload.get("warning_count", 0),
            "error_count": registry_payload.get("error_count", 0),
            "registry_path": str(registry_path),
        }

    def _read_selector_registry(self, generations: FileGenerations) -> List[Dict[str, Any]]:
        """Read the same authoritative rows without rewriting latest_runs.json."""
        root = self.app_paths["run_registry"]
        with self._latest_runs_lock:
            try:
                entries = generations.directory(root)
            except OSError:
                return self._registry_summaries()
            current = {}
            for entry in entries.values():
                name = entry[0]
                if not name.endswith(".json"):
                    continue
                cached = self._selector_registry_rows.get(name)
                if cached is not None and cached[0] == entry:
                    current[name] = cached
                    continue
                try:
                    generations.validate_entry(entry)
                except OSError:
                    return self._registry_summaries()
                path = root / name
                payload = self._read_json(path, {})
                if isinstance(payload, dict) and payload.get("run_id"):
                    current[name] = (entry, self._registry_summary(payload, path))
            self._selector_registry_rows = current
            return sorted(
                (item[1] for item in current.values()),
                key=lambda item: str(item.get("created_at") or ""), reverse=True,
            )

    def _registry_summaries(self) -> List[Dict[str, Any]]:
        summaries: List[Dict[str, Any]] = []
        registry_root = self.app_paths["run_registry"]
        for registry_path in registry_root.glob("*.json"):
            payload = self._read_json(registry_path, {})
            if not isinstance(payload, dict) or not payload.get("run_id"):
                continue
            summaries.append(self._registry_summary(payload, registry_path))
        summaries.sort(key=lambda item: str(item.get("created_at") or ""), reverse=True)
        return summaries

    def _refresh_latest_runs_cache(self) -> List[Dict[str, Any]]:
        with self._latest_runs_lock:
            summaries = self._registry_summaries()
            cache_path = self.app_paths["latest_runs"]
            try:
                cached = self._read_json(cache_path, None)
            except ValueError:
                cached = None
            if cached != summaries[:100]:
                self._write_json(cache_path, summaries[:100])
            return summaries
