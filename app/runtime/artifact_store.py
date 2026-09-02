from __future__ import annotations

import json
import re
import secrets
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from backtester.EngineRequest_backtester import validate_canonical_candidate_id

from backtester.StrategyRunConfig_backtester import (
    normalize_strategy_run_config,
    normalize_wfa_run_config,
    plan_strategy_execution,
    validate_repo_relative_json_path,
)
from app.api.labels import (
    build_trading_identity,
    canonical_artifact_filename,
)

from runtime_contracts.candidate_detail_locator import (
    LOCATOR_READER,
    LOCATOR_SCHEMA_VERSION,
    build_candidate_detail_locator,
    load_candidate_detail_index,
)
from .module_identity import VALIDATION_WORKFLOW_CANONICAL, module_matches
from .result_package import ResultPackageStore

# Mixin attributes are supplied by AppRuntimeService composition.
# mypy: disable-error-code="attr-defined"


class _ArtifactStoreMixin:
    @staticmethod
    def _read_json_artifact(path: Path) -> Any:
        try:
            return json.loads(Path(path).read_text(encoding="utf-8-sig"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Unable to read JSON artifact {path}: {exc}") from exc

    def _prepare_managed_autorunner_outputs(
        self, run_id: str, config_data: Any
    ) -> None:
        managed_root = (
            self.registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
        )
        metric_dir = managed_root / "metricstracker"
        portfolio_dir = managed_root / "portfolio"
        stat_dir = managed_root / "statanalyser"
        metric_dir.mkdir(parents=True, exist_ok=True)
        portfolio_dir.mkdir(parents=True, exist_ok=True)
        stat_dir.mkdir(parents=True, exist_ok=True)

        backtester_cfg = getattr(config_data, "backtester_config", {})
        if isinstance(backtester_cfg, dict):
            export_cfg = backtester_cfg.setdefault("export_config", {})
            if isinstance(export_cfg, dict):
                export_cfg["output_dir"] = str(portfolio_dir)

        stat_cfg = getattr(config_data, "statanalyser_config", {})
        if isinstance(stat_cfg, dict):
            report_cfg = stat_cfg.setdefault("report", {})
            if isinstance(report_cfg, dict):
                report_cfg["output_dir"] = str(stat_dir)

    def _prepare_managed_statanalyser_outputs(
        self, run_id: str, config_data: Any
    ) -> None:
        managed_root = (
            self.registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
        )
        stat_dir = managed_root / "statanalyser"
        stat_dir.mkdir(parents=True, exist_ok=True)
        stat_cfg = getattr(config_data, "statanalyser_config", {})
        if isinstance(stat_cfg, dict):
            report_cfg = stat_cfg.setdefault("report", {})
            if isinstance(report_cfg, dict):
                report_cfg["output_dir"] = str(stat_dir)

    @staticmethod
    def _existing_paths(paths: Sequence[Optional[Path]]) -> List[Path]:
        rows: List[Path] = []
        seen: set[str] = set()
        for path in paths:
            if path is None:
                continue
            resolved = Path(path)
            if not resolved.exists():
                continue
            key = str(resolved.resolve())
            if key in seen:
                continue
            seen.add(key)
            rows.append(resolved)
        return rows

    def _artifact_sidecars(self, primary: Path) -> List[Path]:
        base = primary.with_suffix("")
        candidates = [
            base.with_name(base.name + "_metadata.json"),
            base.with_name(base.name + "_audit.json"),
            base.with_name(base.name + "_audit.parquet"),
        ]
        return [item for item in candidates if item.exists()]

    def _collect_autorunner_artifacts(
        self,
        *,
        backtest_results: Dict[str, Any],
        metrics_summary: Optional[Dict[str, Any]],
        stat_summary: Optional[Dict[str, Any]],
    ) -> List[Path]:
        rows: List[Path] = []
        exported_files = [
            Path(item)
            for item in backtest_results.get("exported_files", [])
            if isinstance(item, str) and item.strip()
        ]
        metric_roots_seen: set[Path] = set()
        audit_row_dirs_seen: set[Path] = set()
        for path in exported_files:
            rows.append(path)
            rows.extend(self._artifact_sidecars(path))
            if path.parent not in audit_row_dirs_seen:
                audit_row_dirs_seen.add(path.parent)
                rows.extend(sorted(path.parent.glob("*_audit_rows_*.jsonl")))
            managed_root = path.parent.parent
            metric_root = managed_root / "metricstracker"
            if metric_root not in metric_roots_seen:
                metric_roots_seen.add(metric_root)
                rows.extend(self._collect_directory_artifacts(metric_root))

        if isinstance(metrics_summary, dict):
            for task in metrics_summary.get("tasks", []):
                if not isinstance(task, dict):
                    continue
                output_path = task.get("output_path")
                if isinstance(output_path, str) and output_path.strip():
                    metric_path = Path(output_path)
                    rows.append(metric_path)
                    rows.extend(self._artifact_sidecars(metric_path))
                    if metric_path.parent not in audit_row_dirs_seen:
                        audit_row_dirs_seen.add(metric_path.parent)
                        rows.extend(
                            sorted(metric_path.parent.glob("*_audit_rows_*.jsonl"))
                        )

        if isinstance(stat_summary, dict):
            rows.extend(self._collect_statanalyser_artifacts(stat_summary))

        return self._existing_paths(rows)

    def _write_portfolio_matrix_summary(
        self,
        run_id: str,
        backtest_results: Dict[str, Any],
    ) -> Optional[Path]:
        summary = backtest_results.get("portfolio_matrix_summary")
        if not isinstance(summary, dict):
            return None
        rows = summary.get("rows")
        if not isinstance(rows, list) or not rows:
            return None
        payload = dict(summary)
        payload["run_id"] = run_id
        payload["generated_at"] = self._now_iso()
        shared_metadata = payload.get("shared_artifact_metadata")
        # Every new matrix row carries the same versioned locator.  The detail
        # package is materialized by the shared reader from the immutable Rust
        # tables, so no strategy/provider-specific path is persisted here.
        normalized_rows: List[Dict[str, Any]] = []
        for raw_row in rows:
            if not isinstance(raw_row, dict):
                raise ValueError("portfolio matrix summary rows must be objects")
            row = dict(raw_row)
            candidate_id = str(row.get("backtest_id") or "").strip()
            if candidate_id:
                descriptor = row.get("candidate_detail_artifact")
                if (
                    not isinstance(descriptor, dict)
                    and isinstance(shared_metadata, dict)
                    and shared_metadata.get("schema_version")
                    == "shared_matrix_artifact_metadata.v2"
                ):
                    descriptor = {
                        "schema_version": "candidate_artifact_descriptor.v1",
                        "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                        "artifact_type": "backtest_candidate_detail",
                        "storage_mode": "shared_columnar",
                        "run_id": run_id,
                        "storage_run_id": shared_metadata.get("storage_run_id"),
                        "candidate_id": candidate_id,
                        "index_schema": "candidate_detail_index.v1",
                        "index_ref": {"candidate_id": candidate_id},
                    }
                if isinstance(descriptor, dict) and descriptor.get(
                    "storage_mode"
                ) == "shared_columnar":
                    descriptor = dict(descriptor)
                    storage_run_id = str(
                        descriptor.get("storage_run_id")
                        or descriptor.get("artifact_run_id")
                        or descriptor.get("run_id")
                        or ""
                    ).strip()
                    if not storage_run_id:
                        raise ValueError(
                            "shared candidate artifact is missing storage run identity"
                        )
                    descriptor["storage_run_id"] = storage_run_id
                    descriptor["run_id"] = run_id
                    if descriptor.get("index_schema") == "candidate_detail_index.v1":
                        descriptor.pop("locator_path", None)
                        descriptor.pop("locator_schema", None)
                    row["candidate_detail_artifact"] = descriptor
                row["candidate_detail_locator"] = build_candidate_detail_locator(
                    run_id, candidate_id
                )
            normalized_rows.append(row)
        payload["rows"] = normalized_rows
        payload["candidate_detail_contract"] = {
            "schema_version": LOCATOR_SCHEMA_VERSION,
            "reader": LOCATOR_READER,
            "materialization": "on_demand_atomic_cache",
        }
        output_dir = (
            self.registry.build_run_paths(run_id)["snapshot_dir"]
            / "managed_artifacts"
            / "portfolio"
        )
        output_dir.mkdir(parents=True, exist_ok=True)
        path = output_dir / "portfolio_matrix_summary.json"
        path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return path

    def _collect_statanalyser_artifacts(
        self,
        stat_summary: Optional[Dict[str, Any]],
    ) -> List[Path]:
        rows: List[Path] = []
        if not isinstance(stat_summary, dict):
            return rows
        for report_path in stat_summary.get("report_paths", []):
            if isinstance(report_path, str) and report_path.strip():
                rows.append(Path(report_path))
        return self._existing_paths(rows)

    def _collect_directory_artifacts(self, directory: Path) -> List[Path]:
        if not directory.exists():
            return []
        return self._existing_paths(
            [path for path in directory.rglob("*") if path.is_file()]
        )

    def _identity_for_config_data(
        self,
        run_id: str,
        module: str,
        config_file: Path,
        config_data: Any,
    ) -> Dict[str, str]:
        return build_trading_identity(
            module=module,
            config_filename=config_file.name,
            semantic_label=self._semantic_label_from_config(config_file),
            run_id=run_id,
            raw_config=getattr(config_data, "raw_config", {}),
            dataloader_config=getattr(config_data, "dataloader_config", {}),
            backtester_config=getattr(config_data, "backtester_config", {}),
            wfa_config=getattr(config_data, "wfa_config", {}),
        )

    def _normalize_managed_artifact_names(
        self,
        *,
        run_id: str,
        module: str,
        config_file: Path,
        config_data: Any,
        artifacts: List[Path],
    ) -> List[Path]:
        identity = self._identity_for_config_data(
            run_id, module, config_file, config_data
        )
        rows: List[Path] = []
        rename_map: Dict[Path, Path] = {}
        planned_targets: set[Path] = set()
        for path in artifacts:
            # Shared candidate indexes persist these content-addressed names.
            # Renaming them after index publication makes every detail locator stale.
            if path.parent.name.endswith("_shared_parts"):
                rows.append(path)
                continue
            artifact_type, _, _ = self._classify_artifact(path)
            if not artifact_type:
                rows.append(path)
                continue
            suffix = self._artifact_suffix(path)
            target_name = canonical_artifact_filename(
                identity=identity,
                artifact_type=artifact_type,
                source_name=path.name,
                suffix=suffix,
            )
            target = path.with_name(target_name)
            if target == path:
                rows.append(path)
                continue
            target = self._dedupe_target_path(target, planned_targets=planned_targets)
            planned_targets.add(target)
            rename_map[path] = target

        for source, target in rename_map.items():
            if not source.exists():
                continue
            source.replace(target)
            rows.append(target)

        renamed_sources = set(rename_map.keys())
        for path in artifacts:
            if path not in renamed_sources:
                rows.append(path)
        return self._existing_paths(rows)

    @staticmethod
    def _dedupe_target_path(
        target: Path, *, planned_targets: Optional[set[Path]] = None
    ) -> Path:
        planned_targets = planned_targets or set()
        if not target.exists() and target not in planned_targets:
            return target
        stem = target.stem
        suffix = target.suffix
        for index in range(2, 10000):
            candidate = target.with_name(f"{stem}_{index}{suffix}")
            if not candidate.exists() and candidate not in planned_targets:
                return candidate
        return target.with_name(f"{stem}_{secrets.token_hex(3)}{suffix}")

    @staticmethod
    def _artifact_suffix(path: Path) -> str:
        name = path.name.lower()
        objective = ""
        if "_ranking_sharpe" in name:
            objective = "ranking-sharpe"
        elif "_ranking_calmar" in name:
            objective = "ranking-calmar"
        elif "_wfa_candidate_diagnostics_sharpe" in name:
            objective = "candidate-diagnostics-sharpe"
        elif "_wfa_candidate_diagnostics_calmar" in name:
            objective = "candidate-diagnostics-calmar"
        elif "_wfa_sharpe" in name:
            objective = "wfa-sharpe"
        elif "_wfa_calmar" in name:
            objective = "wfa-calmar"
        sidecar = ""
        if "_metadata" in name:
            sidecar = "metadata"
        elif "_audit_rows" in name:
            sidecar = "audit-rows"
        elif "calendar_signal_audit" in name:
            sidecar = "calendar-signal-audit"
        elif "_equity_curve" in name:
            sidecar = "equity-curve"
        elif "_holdings" in name:
            sidecar = "holdings"
        elif "_rebalance_trades" in name:
            sidecar = "rebalance-trades"
        elif "_rebalance_audit" in name:
            sidecar = "rebalance-audit"
        elif "_audit" in name:
            sidecar = "audit"
        if objective and sidecar:
            return f"{objective}-{sidecar}"
        if objective:
            return objective
        if sidecar:
            return sidecar
        for suffix in [
            "_metrics",
            "_backtests",
        ]:
            if suffix in name:
                return suffix.strip("_").replace("_", "-")
        return path.stem

    def _write_run_snapshot(
        self,
        run_id: str,
        *,
        config_data: Any,
        module: str,
        execution_plan_path: Optional[str],
    ) -> None:
        config_file = Path(config_data.file_path).resolve()
        raw_config = json.loads(config_file.read_text(encoding="utf-8-sig"))
        self.registry.write_snapshot_file(run_id, "run_config.json", raw_config)
        normalized_contract = self._write_normalized_contract_snapshot(
            run_id=run_id,
            module=module,
            raw_config=raw_config,
            config_file=config_file,
        )
        if hasattr(config_data, "dataloader_config"):
            self.registry.write_snapshot_file(
                run_id, "dataloader_config.json", config_data.dataloader_config
            )
        if hasattr(config_data, "backtester_config"):
            self.registry.write_snapshot_file(
                run_id, "backtester_config.json", config_data.backtester_config
            )

        strategy_contract = self._resolve_contract_ref(
            getattr(config_data, "backtester_config", {}).get("strategy_contract_path"),
            config_data.file_path,
        )
        feature_contract = self._resolve_contract_ref(
            getattr(config_data, "backtester_config", {}).get("feature_contract_path"),
            config_data.file_path,
        )

        execution_plan_snapshot: Dict[str, Optional[str]] = {"path": None, "hash": None}
        if isinstance(execution_plan_path, str) and execution_plan_path.strip():
            execution_plan_source = Path(execution_plan_path)
            if execution_plan_source.exists():
                target = self.registry.build_run_paths(run_id)[
                    "execution_plan_snapshot"
                ]
                shutil.copy2(execution_plan_source, target)
                execution_plan_snapshot = {
                    "path": str(target),
                    "hash": self._hash_file(target),
                }

        snapshot_payload = {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-run-snapshot-v1",
            "run_id": run_id,
            "resolved_configs": {
                "run_config": {"config_path": str(config_file)},
                "strategy_run": normalized_contract.get("strategy_run"),
                "wfa_run": normalized_contract.get("wfa_run"),
                "dataloader_config": getattr(config_data, "dataloader_config", {}),
                "backtester_config": getattr(config_data, "backtester_config", {}),
                "metricstracker_config": getattr(
                    config_data, "metricstracker_config", None
                ),
                "statanalyser_config": getattr(
                    config_data, "statanalyser_config", None
                ),
                "wfa_config": getattr(config_data, "wfa_config", None),
            },
            "contract_refs": {
                "strategy_contract": strategy_contract,
                "feature_contract": feature_contract,
            },
            "execution_plan": normalized_contract.get("execution_plan")
            or execution_plan_snapshot,
            "app_runtime": {
                "app_version": "v1-foundation-review",
                "server_mode": "browser_first",
                "registry_mode": "new_results_only",
                "entry_thread": None,
                "python_version": None,
                "module": module,
            },
        }
        self.registry.write_snapshot_file(run_id, "run_snapshot.json", snapshot_payload)

    def _write_normalized_contract_snapshot(
        self,
        *,
        run_id: str,
        module: str,
        raw_config: Dict[str, Any],
        config_file: Path,
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {
            "strategy_run": None,
            "wfa_run": None,
            "execution_plan": None,
        }
        if module_matches(module, VALIDATION_WORKFLOW_CANONICAL):
            wfa_contract = normalize_wfa_run_config(
                raw_config,
                source_path=config_file,
                repo_root=self.repo_root,
            )
            wfa_path = self.registry.write_snapshot_file(
                run_id, "wfa_run.json", wfa_contract
            )
            result["wfa_run"] = {
                "config_path": str(wfa_path),
                "schema_version": "wfa_run",
            }
            strategy_contract = None
            source = ""
            strategy_run_path = str(wfa_contract.get("strategy_run_path") or "").strip()
            if strategy_run_path:
                resolved_strategy = self._resolve_optional_config_path(
                    strategy_run_path,
                    config_file=config_file,
                )
                if resolved_strategy is None or not resolved_strategy.exists():
                    raise FileNotFoundError(
                        f"WFA strategy_run_path does not exist: {strategy_run_path}"
                    )
                strategy_contract = normalize_strategy_run_config(
                    self._load_json_config(resolved_strategy),
                    source_path=resolved_strategy,
                    repo_root=self.repo_root,
                )
                source = "workflow_strategy_run_path"
            if isinstance(strategy_contract, dict):
                strategy_path = self.registry.write_snapshot_file(
                    run_id,
                    "strategy_run.json",
                    strategy_contract,
                )
                result["strategy_run"] = {
                    "config_path": str(strategy_path),
                    "schema_version": "strategy_run",
                    "source": source,
                }
                plan_path = self.registry.write_snapshot_file(
                    run_id,
                    "execution_plan.json",
                    plan_strategy_execution(strategy_contract),
                )
                result["execution_plan"] = {
                    "path": str(plan_path),
                    "schema_version": "execution_plan.v1",
                }
        else:
            strategy_contract = normalize_strategy_run_config(
                raw_config,
                source_path=config_file,
                repo_root=self.repo_root,
            )
            strategy_path = self.registry.write_snapshot_file(
                run_id,
                "strategy_run.json",
                strategy_contract,
            )
            result["strategy_run"] = {
                "config_path": str(strategy_path),
                "schema_version": "strategy_run",
            }
            plan_path = self.registry.write_snapshot_file(
                run_id,
                "execution_plan.json",
                plan_strategy_execution(strategy_contract),
            )
            result["execution_plan"] = {
                "path": str(plan_path),
                "schema_version": "execution_plan.v1",
            }
        return result

    def _resolve_optional_config_path(
        self, path_text: str, *, config_file: Path
    ) -> Optional[Path]:
        validate_repo_relative_json_path(path_text, field_name="strategy_run_path")
        candidates = []
        candidates.append(config_file.parent / path_text)
        candidates.append(self.repo_root / path_text)
        for candidate in candidates:
            if candidate.exists():
                return candidate.resolve()
        return None

    def _write_backtest_result_index(
        self,
        run_id: str,
        backtest_results: Dict[str, Any],
    ) -> None:
        rows: List[Dict[str, Any]] = []
        for item in backtest_results.get("results", []):
            params = item.get("params", {}) if isinstance(item, dict) else {}
            backtest_id = validate_canonical_candidate_id(
                item.get("Backtest_id") if isinstance(item, dict) else ""
            )
            strategy_id = validate_canonical_candidate_id(
                item.get("strategy_id") if isinstance(item, dict) else ""
            )
            if backtest_id != strategy_id:
                raise ValueError(
                    "Backtest result index strategy_id does not match Backtest_id"
                )
            rows.append(
                {
                    "backtest_id": backtest_id,
                    "strategy_id": strategy_id,
                    "strategy_display_label": self._build_strategy_display_label(
                        semantic_combo=dict(params.get("semantic_combo", {}) or {}),
                        semantic_run_label=params.get("semantic_run_label"),
                        strategy_id=strategy_id,
                        backtest_id=backtest_id,
                    ),
                    "predictor": params.get("predictor"),
                    "semantic_fields": list(params.get("semantic_fields", []) or []),
                    "semantic_combo": dict(params.get("semantic_combo", {}) or {}),
                    "semantic_run_label": params.get("semantic_run_label"),
                    "signal_kernel_backend": params.get("signal_kernel_backend"),
                    "execution_backend": params.get("execution_backend"),
                    "strategy_contract_path": params.get("strategy_contract_path"),
                    "feature_contract_path": params.get("feature_contract_path"),
                    "feature_contract_hash": params.get("feature_contract_hash"),
                    "execution_plan_hash": params.get("execution_plan_hash"),
                    "source_audit_id": params.get("source_audit_id"),
                }
            )
        for item in backtest_results.get("portfolio_results", []) or []:
            config = getattr(item, "config", {}) if item is not None else {}
            if not isinstance(config, dict):
                config = {}
            params = (
                config.get("resolved_params", {})
                if isinstance(config.get("resolved_params"), dict)
                else {}
            )
            backtest_id = validate_canonical_candidate_id(
                getattr(item, "strategy_id", "")
            )
            if str(config.get("strategy_id") or "") != backtest_id:
                raise ValueError(
                    "Portfolio result Python strategy_id does not match result config"
                )
            semantic_combo = {str(key): value for key, value in params.items()}
            rows.append(
                {
                    "backtest_id": backtest_id,
                    "strategy_id": backtest_id,
                    "strategy_display_label": self._build_strategy_display_label(
                        semantic_combo=semantic_combo,
                        semantic_run_label=None,
                        strategy_id=backtest_id,
                        backtest_id=backtest_id,
                    ),
                    "predictor": None,
                    "semantic_fields": list(semantic_combo.keys()),
                    "semantic_combo": semantic_combo,
                    "semantic_run_label": None,
                    "signal_kernel_backend": None,
                    "execution_backend": "portfolio_accounting",
                    "strategy_contract_path": None,
                    "feature_contract_path": None,
                    "feature_contract_hash": None,
                    "execution_plan_hash": None,
                    "source_audit_id": None,
                    "result_type": "portfolio",
                }
            )
        payload = {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-backtest-result-index-v1",
            "run_id": run_id,
            "requested_engine_mode": backtest_results.get("requested_engine_mode"),
            "resolved_engine_mode": backtest_results.get("resolved_engine_mode"),
            "strategy_mode": backtest_results.get("strategy_mode"),
            "execution_plan_path": backtest_results.get("execution_plan_path"),
            "field_symbol_table": list(
                backtest_results.get("field_symbol_table", []) or []
            ),
            "backtests": rows,
        }
        self.registry.write_snapshot_file(run_id, "backtest_result_index.json", payload)

    def _build_artifact_manifest(
        self,
        run_id: str,
        artifacts: List[Path],
    ) -> Dict[str, Any]:
        rows = []
        for path in artifacts:
            artifact_type, required_pages, optional = self._classify_artifact(path)
            if not artifact_type:
                continue
            rows.append(
                {
                    "artifact_type": artifact_type,
                    "path": str(path),
                    "required_by_pages": required_pages,
                    "status": "ready",
                    "generated_at": self._now_iso(),
                    "content_contract": self._content_contract_for_artifact(
                        artifact_type
                    ),
                    "source_stage": self._source_stage_for_artifact(artifact_type),
                    "optional": optional,
                    "notes": None,
                }
            )
        return {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-artifact-manifest-v1",
            "run_id": run_id,
            "artifacts": rows,
        }

    def _publish_result_package(
        self,
        *,
        run_id: str,
        workflow: str,
        artifacts: List[Path],
        backtest_results: Dict[str, Any],
        artifact_manifest: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Commit one bounded locator after every output has been closed."""

        candidates: List[Dict[str, str]] = []
        seen: set[str] = set()

        def add_candidate(value: Any) -> None:
            candidate_id = str(value or "").strip()
            if not candidate_id or candidate_id in seen:
                return
            seen.add(candidate_id)
            candidates.append({"candidate_id": candidate_id})

        for item in backtest_results.get("results", []) or []:
            if isinstance(item, dict):
                add_candidate(item.get("Backtest_id") or item.get("backtest_id"))
        for item in backtest_results.get("portfolio_results", []) or []:
            add_candidate(getattr(item, "strategy_id", None))
        matrix = backtest_results.get("portfolio_matrix_summary")
        if isinstance(matrix, dict):
            for item in matrix.get("rows", []) or []:
                if isinstance(item, dict):
                    add_candidate(item.get("backtest_id") or item.get("strategy_id"))
        wfa_results = backtest_results.get("results_by_objective")
        if isinstance(wfa_results, dict):
            for rows in wfa_results.values():
                for item in rows if isinstance(rows, list) else []:
                    if isinstance(item, dict):
                        add_candidate(
                            item.get("candidate_id")
                            or item.get("backtest_id")
                            or item.get("strategy_id")
                        )
        if not candidates:
            add_candidate(run_id)

        package_specs: List[Dict[str, Any]] = []
        all_paths = list(artifacts)
        candidate_by_path: Dict[Path, str] = {}
        artifact_type_by_path: Dict[Path, str] = {}
        if isinstance(matrix, dict):
            shared = matrix.get("shared_artifact_metadata")
            if isinstance(shared, dict):
                if shared.get("schema_version") == "shared_matrix_artifact_metadata.v2":
                    managed_root = (
                        self.registry.resolve_run_paths(run_id)["snapshot_dir"]
                        / "managed_artifacts"
                    ).resolve()
                    indexed = load_candidate_detail_index(
                        shared,
                        managed_root=managed_root,
                    )
                    for values in indexed.get("table_paths", {}).values():
                        for value in values if isinstance(values, list) else [values]:
                            if value:
                                all_paths.append(Path(str(value)))
                for key in ("locator_path", "index_path", "canonical_metrics_path"):
                    if shared.get(key):
                        all_paths.append(Path(str(shared[key])))
                for values in (shared.get("table_paths") or {}).values():
                    for value in values if isinstance(values, list) else [values]:
                        if value:
                            all_paths.append(Path(str(value)))
                for candidate_key, candidate_ref in (
                    shared.get("candidate_refs") or {}
                ).items():
                    if not isinstance(candidate_ref, dict):
                        continue
                    for table_name, table_ref in (
                        candidate_ref.get("tables") or {}
                    ).items():
                        refs = table_ref if isinstance(table_ref, list) else [table_ref]
                        for ref in refs:
                            value = ref.get("path") if isinstance(ref, dict) else ref
                            if value:
                                resolved = Path(str(value)).resolve()
                                all_paths.append(resolved)
                                candidate_by_path[resolved] = str(candidate_key)
                                safe_table = re.sub(
                                    r"[^a-z0-9_]+", "_", str(table_name).lower()
                                ).strip("_")
                                artifact_type_by_path[resolved] = (
                                    f"candidate_{safe_table}_{resolved.suffix.lower().lstrip('.')}"
                                )
        for item in artifact_manifest.get("artifacts", []):
            if isinstance(item, dict) and item.get("path"):
                all_paths.append(Path(str(item["path"])))
        shared_series_dir = self.registry.resolve_run_paths(run_id)["shared_series_dir"]
        if shared_series_dir.is_dir():
            all_paths.extend(shared_series_dir.rglob("*.json"))
        seen_paths: set[str] = set()
        store = ResultPackageStore(self.registry.app_paths["root"])
        for path in all_paths:
            resolved = Path(path).resolve()
            key = str(resolved)
            if key in seen_paths or not resolved.is_file():
                continue
            seen_paths.add(key)
            artifact_type, _, _ = self._classify_artifact(resolved)
            artifact_type = artifact_type_by_path.get(
                resolved, artifact_type or "managed_artifact"
            )
            try:
                resolved.relative_to(shared_series_dir.resolve())
                artifact_type = "chart_shared_series_json"
            except ValueError:
                pass
            candidate_id = candidate_by_path.get(resolved)
            if resolved.name.startswith("backtest_detail_") and resolved.suffix.lower() == ".json":
                artifact_type = "backtest_detail_bundle_json"
                token = resolved.stem[len("backtest_detail_") :]
                matches = [
                    item["candidate_id"]
                    for item in candidates
                    if re.sub(r"[^A-Za-z0-9._-]+", "_", item["candidate_id"]).strip("._-")
                    == token
                ]
                if len(matches) == 1:
                    candidate_id = matches[0]
                elif len(candidates) == 1:
                    candidate_id = candidates[0]["candidate_id"]
            schema_version = self._result_artifact_schema(resolved, artifact_type)
            row_count = store.count_rows(resolved)
            package_specs.append(
                {
                    "path": resolved,
                    "artifact_type": artifact_type,
                    "schema_version": schema_version,
                    "row_count": int(row_count if row_count is not None else 1),
                    **({"candidate_id": candidate_id} if candidate_id else {}),
                }
            )
        return self.registry.publish_result_package(
            run_id=run_id,
            workflow=workflow,
            candidates=candidates,
            artifacts=package_specs,
        )

    @staticmethod
    def _result_artifact_schema(path: Path, fallback: str) -> str:
        if path.suffix.lower() == ".json":
            try:
                payload = json.loads(path.read_text(encoding="utf-8-sig"))
            except (OSError, UnicodeError, json.JSONDecodeError):
                return fallback
            if isinstance(payload, dict) and isinstance(payload.get("schema_version"), str):
                return payload["schema_version"]
        return fallback

    def _classify_artifact(
        self,
        path: Path,
    ) -> tuple[Optional[str], List[str], bool]:
        name = path.name.lower()
        parent = path.parent.name.lower()
        if name == "data_lineage_manifest.json":
            return "data_lineage_manifest_json", ["results_library"], True
        if name == "canonical_result_bundle.json":
            return (
                "canonical_result_bundle_json",
                ["metrics_explorer", "results_library"],
                False,
            )
        if (
            name == "portfolio_matrix_summary.json"
            or "_portfolio-matrix-summary" in name
            or "_portfolio_matrix_summary" in name
        ):
            return (
                "portfolio_matrix_summary_json",
                ["metrics_explorer", "results_library"],
                True,
            )
        if (
            name.endswith("_execution_equity_curve.parquet")
            or "_portfolio-execution-equity_" in name
        ):
            return (
                "portfolio_execution_equity_curve_parquet",
                ["metrics_explorer", "results_library"],
                False,
            )
        if name.endswith("_equity_curve.parquet") or "_portfolio-equity_" in name:
            return (
                "portfolio_equity_curve_parquet",
                ["metrics_explorer", "results_library"],
                False,
            )
        if name.endswith("_holdings.parquet") or "_portfolio-holdings_" in name:
            return "portfolio_holdings_parquet", ["metrics_explorer"], False
        if (
            name.endswith("_rebalance_audit.parquet")
            or "_portfolio-rebalance-audit_" in name
        ):
            return "portfolio_rebalance_audit_parquet", ["metrics_explorer"], False
        if (
            name.endswith("_rebalance_trades.parquet")
            or "_portfolio-rebalance-trades_" in name
            or "_rebalance-trades_" in name
        ):
            return "portfolio_rebalance_trades_parquet", ["metrics_explorer"], False
        if "_run_validation_report" in name or "_portfolio-run-validation_" in name:
            return (
                "portfolio_run_validation_json",
                ["metrics_explorer", "results_library"],
                False,
            )
        if (
            name.endswith("_metadata.json") or "_portfolio-metadata_" in name
        ) and parent == "portfolio":
            return (
                "portfolio_metadata_json",
                ["metrics_explorer", "results_library"],
                False,
            )
        if parent == "backtester":
            if ("audit" in name or "metadata" in name) and name.endswith(".parquet"):
                return "audit_sidecar", ["backtest_explorer"], True
            if ("audit" in name or "metadata" in name) and name.endswith(".json"):
                return "audit_sidecar", ["backtest_explorer", "results_library"], True
            if name.endswith(".parquet"):
                return (
                    "backtester_parquet",
                    ["backtest_explorer", "results_library"],
                    False,
                )
            if name.endswith(".csv"):
                return "backtester_csv", ["backtest_explorer"], True
            if name.endswith(".xlsx"):
                return "backtester_excel", ["backtest_explorer"], True
        if parent == "metricstracker":
            if "_metrics" in name and name.endswith(".parquet"):
                return "metricstracker_parquet", ["metrics_explorer"], False
            if "metadata" in name and name.endswith(".json"):
                return (
                    "metricstracker_metadata",
                    ["metrics_explorer", "backtest_explorer"],
                    True,
                )
        if parent == VALIDATION_WORKFLOW_CANONICAL:
            if (
                ("metadata" in name and name.endswith(".json"))
                or ("audit" in name and name.endswith(".json"))
                or ("audit" in name and name.endswith(".parquet"))
            ):
                return "audit_sidecar", ["wfa_studio", "results_library"], True
            if (
                "candidate_diagnostics" in name or "candidate-diagnostics" in name
            ) and name.endswith(".parquet"):
                return "wfa_candidate_diagnostics_parquet", ["wfa_studio"], True
            if (
                "candidate_diagnostics" in name or "candidate-diagnostics" in name
            ) and name.endswith(".csv"):
                return "wfa_candidate_diagnostics_csv", ["wfa_studio"], True
            if ("_ranking_" in name or "_ranking-" in name) and name.endswith(
                ".parquet"
            ):
                return "wfa_ranking_parquet", ["wfa_studio"], True
            if name.endswith(".parquet"):
                return "wfa_parquet", ["wfa_studio", "results_library"], False
            if name.endswith(".csv") and ("_ranking_" in name or "_ranking-" in name):
                return "wfa_ranking_csv", ["wfa_studio"], True
            if name.endswith(".csv"):
                return "wfa_csv", ["wfa_studio"], True
        if parent == "statanalyser":
            if "summary" in name and name.endswith(".json"):
                return "statanalyser_summary_json", ["statanalyser_studio"], False
            if name.endswith(".csv"):
                return "statanalyser_tabular_output", ["statanalyser_studio"], True
            if name.endswith(".md") or name.endswith(".txt") or name.endswith(".json"):
                return "statanalyser_report_file", ["statanalyser_studio"], True
        if parent == "chart_payloads":
            return (
                "chart_payload",
                ["backtest_explorer", "metrics_explorer", "wfa_studio"],
                True,
            )
        return None, [], True

    def _source_stage_for_artifact(self, artifact_type: str) -> str:
        if artifact_type.startswith("portfolio"):
            return "backtester"
        if artifact_type.startswith("backtester") or artifact_type == "audit_sidecar":
            return "backtester"
        if artifact_type.startswith("metricstracker"):
            return "metricstracker"
        if artifact_type.startswith("wfa"):
            return VALIDATION_WORKFLOW_CANONICAL
        if artifact_type.startswith("statanalyser"):
            return "statanalyser"
        if artifact_type == "data_lineage_manifest_json":
            return "app_export"
        return "app_export"

    @staticmethod
    def _content_contract_for_artifact(artifact_type: str) -> str:
        if artifact_type == "data_lineage_manifest_json":
            return "data-lineage-manifest-v1"
        return artifact_type

    def _portfolio_detail_equity_artifact(
        self,
        run_id: str,
        artifacts: List[Path],
    ) -> Optional[Path]:
        registry_entry = self.registry.load_registry_entry(run_id)
        execution_bar_spec = self._dict_or_empty(
            registry_entry.get("execution_bar_spec")
        )
        if execution_bar_spec.get("unit") in {"minute", "hour"}:
            path = self._select_primary_artifact(
                artifacts,
                "portfolio_execution_equity_curve_parquet",
            )
            if path is None:
                raise ValueError(
                    "intraday backtest detail requires "
                    "portfolio_execution_equity_curve_parquet"
                )
            return path
        return self._select_primary_artifact(
            artifacts,
            "portfolio_equity_curve_parquet",
        )

    def _select_primary_artifact(
        self,
        artifacts: List[Path],
        artifact_type: str,
    ) -> Optional[Path]:
        candidates = []
        for path in artifacts:
            kind, _, _ = self._classify_artifact(path)
            if kind == artifact_type:
                candidates.append(path)
        if not candidates:
            return None
        return sorted(candidates, key=lambda item: item.stat().st_mtime, reverse=True)[
            0
        ]

    @staticmethod
    def _snapshot_output_files(
        directories: List[Path],
    ) -> Dict[str, Dict[str, int]]:
        snapshot: Dict[str, Dict[str, int]] = {}
        for directory in directories:
            snapshot[str(directory)] = {}
            if not directory.exists():
                continue
            for file_path in directory.rglob("*"):
                if file_path.is_file():
                    snapshot[str(directory)][str(file_path.resolve())] = (
                        file_path.stat().st_mtime_ns
                    )
        return snapshot

    @staticmethod
    def _discover_new_artifacts(
        before: Dict[str, Dict[str, int]],
        after: Dict[str, Dict[str, int]],
    ) -> List[Path]:
        rows: List[Path] = []
        for directory, after_files in after.items():
            before_files = before.get(directory, {})
            for file_path, mtime in after_files.items():
                if file_path not in before_files or before_files[file_path] != mtime:
                    rows.append(Path(file_path))
        rows.sort(key=lambda item: item.stat().st_mtime, reverse=True)
        return rows

    def _freeze_artifacts(
        self,
        run_id: str,
        artifacts: List[Path],
    ) -> List[Path]:
        managed_dir = (
            self.registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
        )
        managed_dir.mkdir(parents=True, exist_ok=True)
        frozen: List[Path] = []
        for path in artifacts:
            target_dir = managed_dir / path.parent.name
            target_dir.mkdir(parents=True, exist_ok=True)
            target = target_dir / path.name
            if path.resolve() == target.resolve():
                frozen.append(target)
                continue
            if target.exists():
                target.unlink()
            try:
                path.replace(target)
            except OSError:
                shutil.copy2(path, target)
            frozen.append(target)
        return frozen
