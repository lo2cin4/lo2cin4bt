from __future__ import annotations

import math
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from app.api.shared_chart_series import SharedChartSeriesStore
from app.runtime.result_package import ResultPackageError
from .payload_support import (
    AI_READABLE_OUTPUT_SCHEMA_VERSION,
    AI_REVIEW_ARTIFACT_PROFILE_LIMIT_PER_TYPE,
    AI_REVIEW_LIST_SAMPLE_LIMIT,
    AI_REVIEW_NUMERIC_FIELD_LIMIT,
)

# Mixin attributes are supplied by AppPayloadService composition.
# mypy: disable-error-code="attr-defined"


class _AiReadableMixin:
    def ensure_ai_readable_output(
        self,
        run_id: str,
        *,
        module: Optional[str] = None,
        force: bool = False,
    ) -> Path:
        path = self.registry.build_run_paths(run_id)["ai_readable_output"]
        if path.exists() and not force:
            return path
        payload = self._build_ai_readable_output(run_id, module=module)
        self._write_json(path, payload)
        self._register_ai_readable_output_artifact(run_id, path)
        return path

    def _build_ai_readable_output(
        self,
        run_id: str,
        *,
        module: Optional[str] = None,
    ) -> Dict[str, Any]:
        paths = self.registry.build_run_paths(run_id)
        registry_entry = self.registry.load_registry_entry(run_id)
        stage_status = self.registry.load_stage_status(run_id)
        try:
            artifact_manifest = self.registry.load_artifact_manifest(run_id)
        except ResultPackageError as exc:
            if exc.is_preverification_absence:
                raise FileNotFoundError(
                    f"Committed result package is unavailable for run {run_id}"
                ) from exc
            raise
        source_payloads, payload_index = self._load_ai_payload_directory(
            run_id, paths["chart_payload_dir"], artifact_manifest
        )
        snapshot_payloads, snapshot_index = self._load_ai_snapshot_payloads(
            run_id, paths["snapshot_dir"], artifact_manifest
        )
        artifact_index, artifact_summary, table_profiles, json_profiles = (
            self._build_ai_artifact_profiles(run_id, artifact_manifest)
        )
        metric_field_catalog = self._build_ai_metric_field_catalog(
            {
                "source_payloads": source_payloads,
                "snapshot_payloads": snapshot_payloads,
                "artifact_table_profiles": table_profiles,
                "artifact_json_profiles": json_profiles,
            }
        )
        resolved_module = module or str(registry_entry.get("module", "") or "")
        return {
            "schema_version": AI_READABLE_OUTPUT_SCHEMA_VERSION,
            "contract_id": "lo2cin4bt-app-ai-readable-output-v1",
            "run_id": run_id,
            "module": resolved_module,
            "generated_at": self._now_iso(),
            "auto_inclusion_policy": {
                "chart_payloads": "Only direct committed chart payloads are embedded; indexed curves remain references and are fetched on demand.",
                "snapshots": "Only direct committed JSON snapshots for this run are embedded under snapshot_payloads.",
                "artifacts": "The full artifact manifest is included, and ready table artifacts are schema-profiled by artifact type.",
                "future_metrics": (
                    "New performance scores are automatically present when they appear "
                    "as JSON payload fields or artifact table columns."
                ),
            },
            "review_guidance": {
                "primary_inputs": [
                    "run_registry",
                    "stage_status",
                    "artifact_manifest",
                    "source_payloads",
                    "artifact_table_profiles",
                    "metric_field_catalog",
                ],
                "do_not_infer": (
                    "Do not treat absent metrics as zero. Report them as missing or not generated."
                ),
                "recommended_review_order": [
                    "data health and run status",
                    "strategy summary and execution plan",
                    "headline performance and benchmark comparison",
                    "parameter or WFA robustness evidence",
                    "risk diagnostics and trade/allocation diagnostics",
                    "missing artifacts, warnings, and unsupported views",
                ],
            },
            "source_paths": {
                "run_registry": str(paths["run_registry"]),
                "artifact_manifest": str(paths["result_package"]),
                "stage_status": str(paths["stage_status"]),
                "run_snapshots": str(paths["snapshot_dir"]),
                "chart_payloads": str(paths["chart_payload_dir"]),
                "ai_readable_output": str(paths["ai_readable_output"]),
            },
            "run_registry": registry_entry,
            "stage_status": stage_status,
            "artifact_manifest": artifact_manifest,
            "artifact_summary": artifact_summary,
            "artifact_index": artifact_index,
            "payload_index": payload_index,
            "snapshot_index": snapshot_index,
            "source_payloads": source_payloads,
            "snapshot_payloads": snapshot_payloads,
            "artifact_table_profiles": table_profiles,
            "artifact_json_profiles": json_profiles,
            "metric_field_catalog": metric_field_catalog,
        }

    def _load_ai_payload_directory(
        self, run_id: str, directory: Path, artifact_manifest: Dict[str, Any]
    ) -> tuple[Dict[str, Any], List[Dict[str, Any]]]:
        payloads: Dict[str, Any] = {}
        index: List[Dict[str, Any]] = []
        for path in self._committed_json_paths(run_id, directory, artifact_manifest):
            loaded = self._load_json(path, {})
            loaded = self._bounded_chart_payload(directory.name, loaded)
            key = path.stem
            payloads[key] = loaded
            index.append(self._json_payload_index_row(path, loaded))
        return payloads, index

    def _bounded_chart_payload(self, run_id: str, loaded: Any) -> Any:
        if not isinstance(loaded, dict):
            return loaded
        store = SharedChartSeriesStore(self.registry)
        schema_version = loaded.get("schema_version")
        if schema_version == "metrics_overview_index.v1":
            return store.materialize_metrics_overview_summary(run_id, loaded)
        if schema_version in {
            "plot_bundle_index.v1",
            "backtest_detail_index.v1",
            "backtest_detail_index.v2",
        }:
            return loaded
        return loaded

    def _load_ai_snapshot_payloads(
        self, run_id: str, snapshot_dir: Path, artifact_manifest: Dict[str, Any]
    ) -> tuple[Dict[str, Any], List[Dict[str, Any]]]:
        payloads: Dict[str, Any] = {}
        index: List[Dict[str, Any]] = []
        for path in self._committed_json_paths(run_id, snapshot_dir, artifact_manifest):
            loaded = self._load_json(path, {})
            key = path.stem
            payloads[key] = loaded
            index.append(self._json_payload_index_row(path, loaded))
        return payloads, index

    def _committed_json_paths(
        self,
        run_id: str,
        directory: Path,
        artifact_manifest: Dict[str, Any],
    ) -> List[Path]:
        directory_root = directory.resolve()
        paths: List[Path] = []
        for item in artifact_manifest.get("artifacts", []):
            if not isinstance(item, dict):
                continue
            path = Path(str(item.get("path") or ""))
            if path.suffix.lower() != ".json":
                continue
            try:
                candidate = path.resolve()
            except OSError:
                continue
            if candidate.parent != directory_root:
                continue
            try:
                verified = self.registry.verified_artifact_path(run_id, item)
            except ResultPackageError as exc:
                if exc.is_preverification_absence:
                    raise FileNotFoundError(
                        f"Committed result package is unavailable for run {run_id}"
                    ) from exc
                raise
            except (OSError, ValueError):
                continue
            paths.append(verified)
        return sorted(set(paths))

    def _json_payload_index_row(self, path: Path, loaded: Any) -> Dict[str, Any]:
        top_level_keys = sorted(loaded.keys()) if isinstance(loaded, dict) else []
        return {
            "name": path.name,
            "path": str(path),
            "size_bytes": self._file_size(path),
            "schema_version": loaded.get("schema_version")
            if isinstance(loaded, dict)
            else None,
            "contract_id": loaded.get("contract_id")
            if isinstance(loaded, dict)
            else None,
            "top_level_keys": top_level_keys,
        }

    def _build_ai_artifact_profiles(
        self,
        run_id: str,
        artifact_manifest: Dict[str, Any],
    ) -> tuple[
        List[Dict[str, Any]], Dict[str, Any], List[Dict[str, Any]], List[Dict[str, Any]]
    ]:
        artifacts = (
            artifact_manifest.get("artifacts", [])
            if isinstance(artifact_manifest, dict)
            else []
        )
        if not isinstance(artifacts, list):
            artifacts = []
        artifact_index: List[Dict[str, Any]] = []
        summary_by_type: Dict[str, Dict[str, Any]] = {}
        profile_counts: Dict[tuple[str, str], int] = {}
        table_profiles: List[Dict[str, Any]] = []
        json_profiles: List[Dict[str, Any]] = []

        for item in artifacts:
            if not isinstance(item, dict):
                continue
            artifact_type = str(item.get("artifact_type", "") or "unknown")
            status = str(item.get("status", "") or "")
            path_text = str(item.get("path", "") or "")
            path = Path(path_text) if path_text else None
            exists = status == "ready" and path is not None
            suffix = (
                path.suffix.lower()
                if path is not None
                else (Path(path_text).suffix.lower() if path_text else "")
            )
            size_bytes = item.get("size_bytes")
            artifact_index.append(
                {
                    "artifact_type": artifact_type,
                    "status": status,
                    "path": path_text,
                    "exists": exists,
                    "extension": suffix,
                    "size_bytes": size_bytes,
                    "content_contract": item.get("content_contract"),
                    "source_stage": item.get("source_stage"),
                }
            )
            bucket = summary_by_type.setdefault(
                artifact_type,
                {"count": 0, "ready": 0, "missing": 0, "failed": 0, "extensions": {}},
            )
            bucket["count"] += 1
            if status == "ready":
                bucket["ready"] += 1
            elif status == "missing":
                bucket["missing"] += 1
            elif status == "failed":
                bucket["failed"] += 1
            extensions = bucket["extensions"]
            extensions[suffix or "none"] = int(extensions.get(suffix or "none", 0)) + 1

            if (
                not exists
                or status != "ready"
                or artifact_type == "ai_readable_output_json"
            ):
                continue
            profile_key = (artifact_type, suffix)
            sampled = profile_counts.get(profile_key, 0)
            if sampled >= AI_REVIEW_ARTIFACT_PROFILE_LIMIT_PER_TYPE:
                continue
            if path is None:
                continue
            if "shared_series" in path.parts:
                continue
            try:
                path = self.registry.verified_artifact_path(run_id, item)
            except ResultPackageError as exc:
                if exc.is_preverification_absence:
                    raise FileNotFoundError(
                        f"Committed result package is unavailable for run {run_id}"
                    ) from exc
                raise
            except (OSError, ValueError):
                continue
            if suffix in {".parquet", ".csv"}:
                table_profiles.append(self._profile_table_artifact(path, item))
                profile_counts[profile_key] = sampled + 1
            elif suffix == ".json":
                json_profiles.append(self._profile_json_artifact(path, item))
                profile_counts[profile_key] = sampled + 1

        return (
            artifact_index,
            {
                "total": len(artifact_index),
                "by_type": summary_by_type,
                "profile_limit_per_type": AI_REVIEW_ARTIFACT_PROFILE_LIMIT_PER_TYPE,
            },
            table_profiles,
            json_profiles,
        )

    def _profile_table_artifact(
        self, path: Path, manifest_item: Dict[str, Any]
    ) -> Dict[str, Any]:
        profile: Dict[str, Any] = {
            "artifact_type": manifest_item.get("artifact_type"),
            "path": str(path),
            "extension": path.suffix.lower(),
            "status": "profiled",
        }
        try:
            if path.suffix.lower() == ".parquet":
                frame = pd.read_parquet(path)
            else:
                frame = pd.read_csv(path)
            profile.update(
                {
                    "row_count": int(len(frame)),
                    "column_count": int(len(frame.columns)),
                    "columns": [str(column) for column in frame.columns],
                    "dtypes": {
                        str(column): str(dtype)
                        for column, dtype in frame.dtypes.items()
                    },
                }
            )
            numeric_summary: Dict[str, Any] = {}
            for column in frame.columns:
                series = pd.to_numeric(frame[column], errors="coerce")
                if series.notna().sum() == 0:
                    continue
                finite = series.dropna()
                numeric_summary[str(column)] = {
                    "count": int(finite.count()),
                    "min": self._finite_or_none(finite.min()),
                    "max": self._finite_or_none(finite.max()),
                    "mean": self._finite_or_none(finite.mean()),
                    "last": self._finite_or_none(finite.iloc[-1])
                    if not finite.empty
                    else None,
                }
            profile["numeric_summary"] = numeric_summary
        except Exception as exc:
            profile.update({"status": "profile_failed", "error": str(exc)})
        return profile

    def _profile_json_artifact(
        self, path: Path, manifest_item: Dict[str, Any]
    ) -> Dict[str, Any]:
        loaded = self._load_json(path, {})
        numeric_fields = self._build_ai_metric_field_catalog(loaded)
        return {
            "artifact_type": manifest_item.get("artifact_type"),
            "path": str(path),
            "extension": path.suffix.lower(),
            "status": "profiled" if loaded else "empty_or_unreadable",
            "top_level_keys": sorted(loaded.keys()) if isinstance(loaded, dict) else [],
            "numeric_field_catalog": numeric_fields,
        }

    def _build_ai_metric_field_catalog(self, payload: Any) -> Dict[str, Any]:
        fields: Dict[str, Any] = {}
        self._collect_ai_numeric_fields(payload, "", fields)
        rows = [
            {"path": path, "sample_value": value}
            for path, value in list(fields.items())[:AI_REVIEW_NUMERIC_FIELD_LIMIT]
        ]
        return {
            "numeric_field_count": len(fields),
            "included_count": len(rows),
            "truncated": len(fields) > AI_REVIEW_NUMERIC_FIELD_LIMIT,
            "fields": rows,
        }

    def _collect_ai_numeric_fields(
        self,
        value: Any,
        prefix: str,
        fields: Dict[str, Any],
    ) -> None:
        if len(fields) >= AI_REVIEW_NUMERIC_FIELD_LIMIT:
            return
        if isinstance(value, dict):
            for key, child in value.items():
                child_key = str(key)
                child_prefix = f"{prefix}.{child_key}" if prefix else child_key
                self._collect_ai_numeric_fields(child, child_prefix, fields)
                if len(fields) >= AI_REVIEW_NUMERIC_FIELD_LIMIT:
                    return
        elif isinstance(value, list):
            for child in value[:AI_REVIEW_LIST_SAMPLE_LIMIT]:
                child_prefix = f"{prefix}[]" if prefix else "[]"
                self._collect_ai_numeric_fields(child, child_prefix, fields)
                if len(fields) >= AI_REVIEW_NUMERIC_FIELD_LIMIT:
                    return
        elif isinstance(value, bool):
            return
        elif isinstance(value, (int, float)):
            if math.isfinite(float(value)) and prefix and prefix not in fields:
                fields[prefix] = value

    def _register_ai_readable_output_artifact(self, run_id: str, path: Path) -> None:
        package = self.registry.append_result_package_artifacts(
            run_id=run_id,
            artifacts=[
                {
                    "artifact_type": "ai_readable_output_json",
                    "path": path,
                    "schema_version": AI_READABLE_OUTPUT_SCHEMA_VERSION,
                    "row_count": 1,
                }
            ],
            replace_artifact_types={"ai_readable_output_json"},
        )

        registry_entry = self.registry.load_registry_entry(run_id)
        if isinstance(registry_entry, dict) and registry_entry:
            registry_entry["artifacts_total"] = len(package["artifacts"])
            registry_entry["artifacts_ready"] = len(package["artifacts"])
            self.registry.write_registry_entry(registry_entry)

    def _build_pcp_dimensions(
        self,
        rows: List[Dict[str, Any]],
        param_axes: List[str],
        metric_axes: List[str],
    ) -> List[Dict[str, Any]]:
        dimensions: List[Dict[str, Any]] = []
        for axis in [*param_axes, *metric_axes]:
            values = [row.get(axis) for row in rows]
            numeric_values = [
                self._as_float(value) for value in values if value is not None
            ]
            numeric_values = [
                value for value in numeric_values if not math.isnan(value)
            ]
            dimension: Dict[str, Any] = {
                "key": axis,
                "label": axis,
                "values": values,
                "kind": "metric" if axis in metric_axes else "parameter",
            }
            if numeric_values:
                dimension["range"] = [min(numeric_values), max(numeric_values)]
            dimensions.append(dimension)
        return dimensions

    def _strategy_profile_label(self, profile_id: str) -> str:
        if not profile_id:
            return ""
        registry = self._load_json(self._mode_registry_path(), {})
        profiles = (
            registry.get("strategy_profiles", []) if isinstance(registry, dict) else []
        )
        for profile in profiles:
            if not isinstance(profile, dict):
                continue
            if str(profile.get("id", "")).strip() == profile_id:
                return self._humanize_strategy_tokens(str(profile_id).split("_"))
        return profile_id.replace("_", " ").title()
