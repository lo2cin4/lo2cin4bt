from __future__ import annotations

import copy
import json
import logging
import os
import re
import shlex
import shutil
import subprocess
import sys
import zipfile
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List
from uuid import uuid4
from urllib.parse import urlparse

import pandas as pd
from app.runtime.registry import AppRegistry
from app.runtime.strategy_series import load_strategy_series_identity
from app.runtime.result_package import ResultPackageError
from app.runtime.runtime import AppRuntimeService
from app.runtime.module_identity import VALIDATION_WORKFLOW_CANONICAL, module_matches
from backtester.EngineRequest_backtester import validate_canonical_candidate_id
from runtime_contracts.candidate_detail_locator import (
    CandidateDetailLocatorError,
    validate_candidate_detail_locator,
)

from .labels import decorate_run_label
from .backtest_detail_contract import (
    BacktestDetailContractService,
    BacktestDetailUnavailableError,
)
from .candidate_detail_contract import (
    CandidateDetailContractError,
    CandidateDetailContractService,
)
from .metrics_contract_payload import MetricsContractPayloadService
from .static_result_projections import (
    build_benchmark_projection,
    project_candidate_artifact_detail,
)
from .payloads import AppPayloadService
from .scheduler import AppBatchScheduler


LOGGER = logging.getLogger(__name__)


class AppAPIService:
    def __init__(self, repo_root: Path):
        self.repo_root = Path(repo_root).resolve()
        self.server_session_id = f"app-{uuid4().hex[:12]}"
        self.server_started_at = (
            datetime.now().astimezone().isoformat(timespec="seconds")
        )
        self.registry = AppRegistry(self.repo_root)
        self.runtime = AppRuntimeService(
            self.repo_root,
            close_interrupted_runs=True,
            app_server_session_id=self.server_session_id,
        )
        self.payloads = AppPayloadService(self.repo_root, self.registry)
        self.metrics_contract_payload = MetricsContractPayloadService(self.registry)
        self.backtest_detail_contract = BacktestDetailContractService(self.registry)
        self.candidate_detail_contract = CandidateDetailContractService(self.registry)
        self.scheduler = AppBatchScheduler(
            self.runtime,
            self.registry,
            self.payloads,
            server_session_id=self.server_session_id,
        )
        self.rust_batch_services = self._prewarm_rust_batch_services()

    def _prewarm_rust_batch_services(self) -> Dict[str, Any]:
        service_names = [
            "signal_timeline_batch",
            "calendar_same_session_batch",
            "calendar_overlay_batch",
            "reset_timer_batch",
            "daily_rank_batch",
            "metrics_parquet",
        ]
        try:
            from runtime_transport.rust_core_bridge import prewarm_rust_batch_services

            states = prewarm_rust_batch_services(service_names)
            missing = sorted(set(service_names).difference(states))
            unhealthy = {
                name: state for name, state in states.items() if state != "ready"
            }
            if missing or unhealthy:
                raise RuntimeError(f"missing={missing}; unhealthy={unhealthy}")
        except Exception as exc:
            LOGGER.warning("Rust batch service prewarm failed: %s", exc)
            return {
                "status": "failed",
                "error": f"{type(exc).__name__}: {exc}",
                "services": {},
            }
        return {"status": "ready", "error": "", "services": states}

    def command_center(self) -> Dict[str, Any]:
        runs = self.registry.list_runs()
        visible_runs = [
            row
            for row in runs
            if str(row.get("config_filename", "")).strip()
            or str(row.get("status", "")) in {"completed", "partial"}
        ]
        autorunner_runs = [row for row in runs if row.get("module") == "autorunner"]
        latest_metrics_run = autorunner_runs[0]["run_id"] if autorunner_runs else None
        active_batches = self.scheduler.list_active_batches()
        completed_runs = [row for row in runs if row.get("status") == "completed"]
        failed_runs = [row for row in runs if row.get("status") == "failed"]
        completed_by_module: Dict[str, int] = {}
        failed_by_module: Dict[str, int] = {}
        for row in completed_runs:
            module_name = str(row.get("module", "") or "unknown")
            completed_by_module[module_name] = (
                completed_by_module.get(module_name, 0) + 1
            )
        for row in failed_runs:
            module_name = str(row.get("module", "") or "unknown")
            failed_by_module[module_name] = failed_by_module.get(module_name, 0) + 1
        latest_result = visible_runs[0] if visible_runs else {}
        return {
            "server_session_id": self.server_session_id,
            "server_started_at": self.server_started_at,
            "rust_batch_services": self.rust_batch_services,
            "active_batches": active_batches,
            "successful_runs": [self._decorate_run(row) for row in completed_runs],
            "resource_snapshot": {
                "cpu_count": os.cpu_count() or 1,
                "scheduler_capacity": self.scheduler.capacity,
                "active_batch_count": len(active_batches),
                "successful_runs": len(completed_runs),
                "failed_runs": len(failed_runs),
                "completed_by_module": completed_by_module,
                "failed_by_module": failed_by_module,
                "latest_result_time": str(
                    latest_result.get("completed_at")
                    or latest_result.get("created_at")
                    or ""
                ),
            },
            "latest_metrics_run_id": latest_metrics_run,
        }

    def run_center_configs(self) -> Dict[str, Any]:
        return {
            "autorunner": self.runtime.list_run_configs(),
            "wfa": self.runtime.list_wfa_configs(),
            "statanalyser": self.runtime.list_statanalyser_configs(),
        }

    def capture_screenshot_bundle(
        self,
        *,
        run_id: str,
        backtest_id: str,
        base_url: str,
        mosaic: bool,
    ) -> Dict[str, Any]:
        run_id = str(run_id or "").strip()
        backtest_id = str(backtest_id or "").strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
            raise ValueError("run_id contains unsupported characters")
        if not backtest_id or len(backtest_id) > 500:
            raise ValueError("backtest_id is required")
        parsed_base_url = urlparse(str(base_url or ""))
        if parsed_base_url.scheme not in {
            "http",
            "https",
        } or parsed_base_url.hostname not in {
            "127.0.0.1",
            "localhost",
            "::1",
            "testserver",
        }:
            raise ValueError("base_url must target the local app server")
        self.registry.load_registry_entry(run_id)

        contract_path = (
            self.repo_root / "app" / "contracts" / "screenshot-bundle-v1.contract.json"
        )
        runner_path = self.repo_root / "scripts" / "capture_screenshot_bundle.mjs"
        if not contract_path.exists() or not runner_path.exists():
            raise FileNotFoundError("Screenshot bundle contract or runner is missing")
        contract = json.loads(contract_path.read_text(encoding="utf-8"))
        expected_filenames = [
            str(item.get("filename", ""))
            for item in contract.get("captures", [])
            if isinstance(item, dict) and item.get("filename")
        ]
        if len(expected_filenames) != 10 or len(set(expected_filenames)) != 10:
            raise ValueError(
                "Screenshot bundle contract must define exactly 10 unique PNG files"
            )

        node_executable = shutil.which("node")
        if not node_executable:
            raise RuntimeError("Node.js is required to capture screenshot bundles")
        capture_id = (
            f"{datetime.now().astimezone().strftime('%Y%m%d_%H%M%S')}_{uuid4().hex[:6]}"
        )
        run_root = self.registry.build_run_paths(run_id)["screenshot_dir"]
        final_dir = run_root / capture_id
        staging_dir = run_root / f".{capture_id}.tmp"
        run_root.mkdir(parents=True, exist_ok=True)
        command = [
            node_executable,
            str(runner_path),
            "--base-url",
            str(base_url).rstrip("/"),
            "--run-id",
            run_id,
            "--backtest-id",
            backtest_id,
            "--output-dir",
            str(staging_dir),
            "--mosaic",
            "true" if mosaic else "false",
        ]
        try:
            completed = subprocess.run(
                command,
                cwd=self.repo_root,
                capture_output=True,
                text=True,
                timeout=180,
                check=False,
            )
            if completed.returncode != 0:
                detail = (
                    completed.stderr
                    or completed.stdout
                    or "unknown screenshot runner failure"
                ).strip()
                raise RuntimeError(f"Screenshot bundle capture failed: {detail}")
            missing = [
                name
                for name in expected_filenames
                if not (staging_dir / name).is_file()
            ]
            if missing:
                raise RuntimeError(
                    f"Screenshot bundle is incomplete: {', '.join(missing)}"
                )
            manifest = {
                "schema_version": str(
                    contract.get("schema_version", "screenshot_bundle.v1")
                ),
                "capture_id": capture_id,
                "run_id": run_id,
                "backtest_id": backtest_id,
                "mosaic": bool(mosaic),
                "created_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                "files": expected_filenames,
            }
            (staging_dir / "manifest.json").write_text(
                json.dumps(manifest, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            staging_dir.rename(final_dir)
        except Exception:
            if staging_dir.exists():
                shutil.rmtree(staging_dir, ignore_errors=True)
            raise
        return {
            **manifest,
            "output_dir": str(final_dir),
            "files": [str(final_dir / name) for name in expected_filenames],
        }

    def local_folder_target_path(self, target: str) -> Path:
        workspace_targets = {
            "autorunner": "runs",
            "backtest": "runs",
            "backtests": "runs",
            "wfa": "wfa",
            "walk-forward": "wfa",
            "statanalyser": "statanalyser",
            "factor": "statanalyser",
            "datasets": "datasets",
            "features": "features",
            "strategies": "strategies",
        }
        output_targets = {
            "output": "outputs/app",
            "outputs": "outputs/app",
            "app-output": "outputs/app",
            "app-outputs": "outputs/app",
        }
        normalized = str(target or "").strip().lower()
        if normalized in workspace_targets:
            path = (
                self.repo_root / "workspace" / workspace_targets[normalized]
            ).resolve()
        elif normalized in {"autorunner-output", "backtest-output", "backtests-output"}:
            path = self._latest_run_artifact_folder("autorunner")
        elif normalized in {
            "wfa-output",
            "walk-forward-output",
            "validation-workflow-output",
        }:
            path = self._latest_run_artifact_folder(VALIDATION_WORKFLOW_CANONICAL)
        elif normalized in output_targets:
            path = (self.repo_root / output_targets[normalized]).resolve()
        else:
            raise ValueError(f"Unknown local folder target: {target}")
        try:
            path.relative_to(self.repo_root)
        except ValueError as exc:
            raise ValueError(f"Local folder target escaped repo: {target}") from exc
        path.mkdir(parents=True, exist_ok=True)
        return path

    def _latest_run_artifact_folder(self, module: str) -> Path:
        for row in self.registry.list_runs(module=module):
            if str(row.get("status", "")).lower() not in {"completed", "partial"}:
                continue
            run_id = str(row.get("run_id", "")).strip()
            if not run_id:
                continue
            preferred = self._preferred_artifact_folder(run_id, module)
            if preferred is not None:
                return preferred
        snapshots_root = (
            self.repo_root / "outputs" / "app" / "run_snapshots"
        ).resolve()
        snapshots_root.mkdir(parents=True, exist_ok=True)
        return snapshots_root

    def _preferred_artifact_folder(self, run_id: str, module: str) -> Path | None:
        manifest = self._artifact_manifest_if_published(run_id)
        if manifest is None:
            return None
        if not isinstance(manifest, dict):
            raise ValueError(f"Artifact manifest must contain a JSON object: {run_id}")
        artifacts = manifest.get("artifacts", [])
        if not isinstance(artifacts, list):
            raise ValueError(f"Artifact manifest requires an artifacts list: {run_id}")

        def artifact_priority(item: Dict[str, Any]) -> int:
            artifact_type = str(item.get("artifact_type", "")).lower()
            source_stage = str(item.get("source_stage", "")).lower()
            path_suffix = Path(str(item.get("path", ""))).suffix.lower()
            if path_suffix != ".parquet":
                return 50
            if module == "autorunner":
                if artifact_type.startswith("portfolio_"):
                    return 0
                if artifact_type.startswith("backtester"):
                    return 1
                if source_stage == "backtester":
                    return 2
            if module_matches(module, VALIDATION_WORKFLOW_CANONICAL):
                if source_stage == VALIDATION_WORKFLOW_CANONICAL:
                    return 0
                if artifact_type.startswith("wfa"):
                    return 1
            return 20

        for artifact in sorted(
            [item for item in artifacts if isinstance(item, dict)],
            key=artifact_priority,
        ):
            raw_path = str(artifact.get("path", "")).strip()
            if not raw_path:
                continue
            artifact_path = Path(raw_path).resolve()
            artifact_dir = artifact_path.parent
            try:
                artifact_dir.relative_to(self.repo_root)
            except ValueError:
                continue
            if artifact_dir.exists() or artifact_path.exists():
                return artifact_dir
        return None

    def workspace_target_path(self, target: str) -> Path:
        normalized = str(target or "").strip().lower()
        workspace_aliases = {
            "autorunner",
            "backtest",
            "backtests",
            "wfa",
            "walk-forward",
            "statanalyser",
            "factor",
            "datasets",
            "features",
            "strategies",
        }
        if normalized not in workspace_aliases:
            raise ValueError(f"Unknown workspace target: {target}")
        return self.local_folder_target_path(normalized)

    def open_local_folder_target(self, target: str) -> Dict[str, Any]:
        path = self.local_folder_target_path(target)
        opener = self._open_local_path(path)
        return {
            "status": "opened",
            "target": str(target or "").strip().lower(),
            "path": str(path),
            "opener": opener,
        }

    def open_workspace_target(self, target: str) -> Dict[str, Any]:
        self.workspace_target_path(target)
        return self.open_local_folder_target(target)

    def _open_local_path(self, path: Path) -> str:
        editor = os.environ.get("LO2CIN4BT_FILE_EDITOR", "").strip()
        if editor:
            command = [*shlex.split(editor), str(path)]
            subprocess.Popen(
                command,
                cwd=str(self.repo_root),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            return command[0]

        code_command = shutil.which("code")
        if code_command:
            subprocess.Popen(
                [code_command, str(path)],
                cwd=str(self.repo_root),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            return "code"

        if sys.platform.startswith("win"):
            os.startfile(str(path))  # type: ignore[attr-defined]
            return "file-explorer"
        if sys.platform == "darwin":
            subprocess.Popen(
                ["open", str(path)],
                cwd=str(self.repo_root),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            return "finder"
        subprocess.Popen(
            ["xdg-open", str(path)],
            cwd=str(self.repo_root),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return "xdg-open"

    def metrics_runs(self) -> List[Dict[str, Any]]:
        autorunner_runs: List[Dict[str, Any]] = []
        for row in self.registry.list_runs(module="autorunner"):
            if (
                row.get("status") not in {"completed", "partial"}
                or not str(row.get("config_filename", "")).strip()
                or self._is_hidden_sample_run(row)
            ):
                continue
            current = self._current_metrics_run_projection(row)
            if current is not None:
                autorunner_runs.append(current)
                continue
            run_id = str(row.get("run_id", ""))
            try:
                overview = self.metrics_contract_payload.load(run_id)
            except (FileNotFoundError, OSError, TypeError, ValueError):
                continue
            strategy_summary = overview.get("strategy_summary")
            annualization = overview.get("annualization")
            if not self._metrics_header_is_current(strategy_summary, annualization):
                continue
            manifest = self._artifact_manifest_if_published(run_id)
            autorunner_runs.append(
                self._metrics_selector_run(
                    row,
                    strategy_summary=strategy_summary,
                    manifest=manifest,
                )
            )
        return self._dedupe_preferred_runs(autorunner_runs)

    def _current_metrics_run_projection(
        self, row: Dict[str, Any]
    ) -> Dict[str, Any] | None:
        """Build a selector row from one validated overview header and manifest."""

        run_id = str(row.get("run_id", ""))
        if not run_id:
            return None
        manifest = self._artifact_manifest_if_published(run_id)
        if manifest is None:
            return None
        path = self._verified_artifact_named_from_manifest(
            run_id, manifest, "metrics_overview_payload.json"
        )
        if path is None:
            return None
        index = AppPayloadService._load_json(path, {})
        header = self.metrics_contract_payload.shared_series.materialize_metrics_overview_header(
            run_id, index
        )
        strategy_summary = header.get("strategy_summary")
        annualization = header.get("annualization")
        if not self._metrics_header_is_current(strategy_summary, annualization):
            return None
        return self._metrics_selector_run(
            row,
            strategy_summary=strategy_summary,
            manifest=manifest,
        )

    @staticmethod
    def _metrics_header_is_current(strategy_summary: Any, annualization: Any) -> bool:
        time_context = (
            strategy_summary.get("time_context")
            if isinstance(strategy_summary, dict)
            else None
        )
        if not (
            isinstance(strategy_summary, dict)
            and isinstance(time_context, dict)
            and isinstance(time_context.get("execution"), dict)
            and isinstance(time_context.get("decision"), dict)
            and isinstance(annualization, dict)
        ):
            return False
        try:
            MetricsContractPayloadService._annualization_contract(
                [{"Annualization": annualization}]
            )
        except ValueError:
            return False
        return True

    def _metrics_selector_run(
        self,
        row: Dict[str, Any],
        *,
        strategy_summary: Dict[str, Any],
        manifest: Dict[str, Any] | None,
    ) -> Dict[str, Any]:
        decorated = self._decorate_run(
            row,
            strategy_summary=strategy_summary,
            manifest=manifest,
        )
        for key in ("dataloader_config", "backtester_config", "wfa_config"):
            decorated.pop(key, None)
        return decorated

    def wfa_runs(self) -> List[Dict[str, Any]]:
        return [
            self._decorate_run(row)
            for row in self.registry.list_runs(module=VALIDATION_WORKFLOW_CANONICAL)
            if row.get("status") in {"completed", "partial"}
            and self._has_renderable_wfa(str(row.get("run_id", "")))
            and self._has_current_time_context(str(row.get("run_id", "")))
        ]

    def _has_current_time_context(self, run_id: str) -> bool:
        try:
            summary = self.payloads._strategy_summary(run_id)
        except (FileNotFoundError, OSError, TypeError, ValueError):
            return False
        context = summary.get("time_context") if isinstance(summary, dict) else None
        return bool(
            isinstance(context, dict)
            and isinstance(context.get("execution"), dict)
            and isinstance(context.get("decision"), dict)
        )

    def _has_current_metrics_annualization(self, run_id: str) -> bool:
        path = self._artifact_existing_path(run_id, "metricstracker_metadata")
        if path is None:
            return False
        try:
            rows = json.loads(path.read_text(encoding="utf-8-sig"))
            MetricsContractPayloadService._annualization_contract(rows)
        except (OSError, UnicodeError, json.JSONDecodeError, TypeError, ValueError):
            return False
        return True

    def stat_runs(self) -> List[Dict[str, Any]]:
        return [
            self._decorate_run(row)
            for row in self.registry.list_runs(module="statanalyser")
            if row.get("status") in {"completed", "partial"}
            and (
                self._has_artifact_type(
                    str(row.get("run_id", "")), "statanalyser_summary_json"
                )
                or self.registry.resolve_run_paths(str(row.get("run_id", "")))[
                    "snapshot_dir"
                ]
                .joinpath("statanalyser_summary.json")
                .exists()
            )
        ]

    def metrics_overview(self, run_id: str) -> Dict[str, Any]:
        return self._metrics_overview_api_projection(
            self.metrics_contract_payload.load(run_id)
        )

    def metrics_portfolio_run(self, run_id: str, candidate_id: str) -> Dict[str, Any]:
        payload = self.metrics_contract_payload.load(run_id)
        portfolio = payload.get("portfolio")
        runs = portfolio.get("runs") if isinstance(portfolio, dict) else None
        if not isinstance(runs, list):
            raise FileNotFoundError(
                f"Portfolio details are unavailable for run {run_id}"
            )
        selected = next(
            (
                item
                for item in runs
                if isinstance(item, dict)
                and str(item.get("summary", {}).get("backtest_id") or "")
                == str(candidate_id)
            ),
            None,
        )
        if selected is None:
            raise FileNotFoundError(
                f"Portfolio candidate {candidate_id} was not found for run {run_id}"
            )
        return {
            "schema_version": "metrics_portfolio_run.v1",
            "contract_id": "lo2cin4bt.metrics_portfolio_run.v1",
            "run_id": run_id,
            "portfolio_run": selected,
        }

    @staticmethod
    def _metrics_overview_api_projection(payload: Dict[str, Any]) -> Dict[str, Any]:
        """Return the complete ranking with candidate-only details loaded on demand."""

        internal_row_fields = {
            "result_validation",
            "candidate_detail_artifact",
            "candidate_detail_locator",
        }
        rows = [
            {key: value for key, value in row.items() if key not in internal_row_fields}
            for row in payload.get("rows", [])
            if isinstance(row, dict)
        ]
        projected = {
            key: value
            for key, value in payload.items()
            if key not in {"rows", "portfolio"}
        }
        projected["rows"] = rows
        portfolio = payload.get("portfolio")
        if isinstance(portfolio, dict):
            runs = portfolio.get("runs")
            projected_portfolio = {
                key: value for key, value in portfolio.items() if key != "runs"
            }
            summary_id = str(
                projected_portfolio.get("summary", {}).get("backtest_id") or ""
            )
            projected_portfolio["summary"] = next(
                (
                    row
                    for row in rows
                    if str(row.get("backtest_id") or "") == summary_id
                ),
                rows[0] if rows else {},
            )
            projected_portfolio["run_count"] = (
                len(runs) if isinstance(runs, list) else len(rows)
            )
            projected_portfolio["run_detail_endpoint_template"] = (
                f"/api/app/metrics/{payload.get('run_id', '')}"
                "/portfolio-runs/{candidate_id}"
            )
            projected["portfolio"] = projected_portfolio
        delivery = dict(projected.get("data_delivery") or {})
        delivery["candidate_details_included"] = False
        delivery["candidate_details_available"] = isinstance(portfolio, dict)
        projected["data_delivery"] = delivery
        return projected

    def metrics_series(
        self,
        run_id: str,
        *,
        candidate_ids: list[str] | None = None,
        include_benchmark: bool = True,
        point_limit: int = 2000,
    ) -> Dict[str, Any]:
        return self.metrics_contract_payload.load_series(
            run_id,
            candidate_ids=candidate_ids,
            include_benchmark=include_benchmark,
            point_limit=point_limit,
        )

    def parameter_matrix(self, run_id: str) -> Dict[str, Any]:
        default_overrides = self._default_parameter_review_overrides()
        return self.payloads.build_parameter_matrix_payload(
            run_id,
            force=True,
            ranking_config_override=default_overrides["ranking"],
            acceptance_config_override=default_overrides["acceptance"],
        )

    def parameter_matrix_candidate_detail(
        self, run_id: str, candidate_id: str
    ) -> Dict[str, Any]:
        matrix = self.payloads.load_persisted_parameter_matrix_payload(run_id)
        locator = next(
            (
                row.get("candidate_detail_locator")
                for row in matrix.get("rows", [])
                if isinstance(row, dict)
                and str(row.get("backtest_id") or "") == str(candidate_id)
            ),
            None,
        )
        if locator is not None:
            try:
                validate_candidate_detail_locator(
                    locator,
                    run_id=run_id,
                    candidate_id=candidate_id,
                )
            except CandidateDetailLocatorError as exc:
                raise CandidateDetailContractError(exc.code, str(exc)) from exc
        try:
            return self.candidate_detail_contract.load(run_id, candidate_id, matrix)
        except CandidateDetailContractError as exc:
            raise CandidateDetailContractError(
                "result_package_required",
                "candidate detail is unavailable until its committed result package is published",
            ) from exc

    def parameter_matrix_candidate_detail_download(
        self, run_id: str, candidate_id: str
    ) -> tuple[Path, Dict[str, Any]]:
        matrix = self.payloads.load_persisted_parameter_matrix_payload(run_id)
        try:
            return self.candidate_detail_contract.resolve_download(
                run_id, candidate_id, matrix
            )
        except CandidateDetailContractError as exc:
            raise CandidateDetailContractError(
                "result_package_required",
                "candidate detail download requires a committed result package",
            ) from exc

    def parameter_matrix_review_preview(
        self,
        run_id: str,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        defaults = self._default_parameter_review_overrides()
        ranking = copy.deepcopy(defaults["ranking"])
        acceptance = copy.deepcopy(defaults["acceptance"])
        if isinstance(payload, dict):
            incoming_ranking = payload.get("ranking", {})
            incoming_acceptance = payload.get("acceptance", {})
            if isinstance(incoming_ranking, dict):
                ranking.update(incoming_ranking)
            if isinstance(incoming_acceptance, dict):
                acceptance.update(incoming_acceptance)
        return self.payloads.build_parameter_matrix_payload(
            run_id,
            force=True,
            ranking_config_override=ranking,
            acceptance_config_override=acceptance,
        )

    def list_parameter_review_templates(self) -> Dict[str, Any]:
        store = self._load_parameter_review_template_store()
        templates = store.get("templates", []) if isinstance(store, dict) else []
        default_name = str(store.get("default_template_name", "") or "").strip()
        output_templates = []
        for item in templates:
            normalized = dict(item) if isinstance(item, dict) else {}
            normalized["is_default"] = (
                str(normalized.get("name", "")).strip() == default_name
            )
            output_templates.append(normalized)
        return {
            "schema_version": "1.1",
            "default_template_name": default_name,
            "templates": output_templates,
        }

    def save_parameter_review_template(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        name = str(payload.get("name", "") or "").strip()
        if not name:
            raise ValueError("template name is required")
        ranking = payload.get("ranking", {}) if isinstance(payload, dict) else {}
        acceptance = payload.get("acceptance", {}) if isinstance(payload, dict) else {}
        store = self._load_parameter_review_template_store()
        templates = store.get("templates", []) if isinstance(store, dict) else []
        templates = [
            item
            for item in templates
            if str(item.get("name", "")).strip().lower() != name.lower()
        ]
        templates.append(
            {
                "name": name,
                "acceptance": acceptance if isinstance(acceptance, dict) else {},
                "ranking": ranking if isinstance(ranking, dict) else {},
                "updated_at": pd.Timestamp.now(tz="UTC").isoformat(),
            }
        )
        templates.sort(key=lambda item: str(item.get("name", "")).lower())
        store["templates"] = templates
        default_name = str(store.get("default_template_name", "") or "").strip()
        if not default_name:
            store["default_template_name"] = name
        self._write_parameter_review_template_store(store)
        return {
            "status": "saved",
            "name": name,
            "default_template_name": str(
                store.get("default_template_name", "") or ""
            ).strip(),
            "template_count": len(templates),
        }

    def delete_parameter_review_template(self, name: str) -> Dict[str, Any]:
        normalized_name = str(name or "").strip()
        if not normalized_name:
            raise ValueError("template name is required")
        store = self._load_parameter_review_template_store()
        templates = store.get("templates", []) if isinstance(store, dict) else []
        filtered = [
            item
            for item in templates
            if str(item.get("name", "")).strip().lower() != normalized_name.lower()
        ]
        if len(filtered) == len(templates):
            raise ValueError(f"template not found: {normalized_name}")
        store["templates"] = filtered
        default_name = str(store.get("default_template_name", "") or "").strip()
        if default_name and default_name.lower() == normalized_name.lower():
            store["default_template_name"] = (
                str(filtered[0].get("name", "")) if filtered else ""
            )
        self._write_parameter_review_template_store(store)
        return {
            "status": "deleted",
            "name": normalized_name,
            "default_template_name": str(
                store.get("default_template_name", "") or ""
            ).strip(),
            "template_count": len(filtered),
        }

    def set_default_parameter_review_template(self, name: str) -> Dict[str, Any]:
        normalized_name = str(name or "").strip()
        if not normalized_name:
            raise ValueError("template name is required")
        store = self._load_parameter_review_template_store()
        templates = store.get("templates", []) if isinstance(store, dict) else []
        matched = next(
            (
                item
                for item in templates
                if str(item.get("name", "")).strip().lower() == normalized_name.lower()
            ),
            None,
        )
        if not matched:
            raise ValueError(f"template not found: {normalized_name}")
        store["default_template_name"] = str(matched.get("name", "")).strip()
        self._write_parameter_review_template_store(store)
        return {
            "status": "default_set",
            "name": str(matched.get("name", "")).strip(),
            "template_count": len(templates),
        }

    def _candidate_backtest_detail(
        self, run_id: str, backtest_id: str
    ) -> Dict[str, Any]:
        matrix = self.payloads.load_persisted_parameter_matrix_payload(run_id)
        candidate_payload = self.candidate_detail_contract.load(
            run_id, backtest_id, matrix
        )
        return self._project_candidate_detail_payload(
            run_id, backtest_id, matrix, candidate_payload
        )

    def _candidate_benchmark_projection(
        self, run_id: str, strategy_config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Load the bounded, persisted benchmark used by the metrics page."""

        series_payload = self.metrics_contract_payload.load_series(
            run_id,
            candidate_ids=[],
            include_benchmark=True,
            point_limit=2000,
        )
        benchmark_series = series_payload.get("benchmark_series")
        plot_series = []
        if isinstance(benchmark_series, dict):
            plot_series.append({**benchmark_series, "series_id": "benchmark"})
        return build_benchmark_projection(strategy_config, plot_series)

    def _candidate_backtest_detail_initial(
        self, run_id: str, backtest_id: str,
        *, section_page: tuple[str, int, int] | None = None,
    ) -> Dict[str, Any]:
        matrix = self.payloads.load_persisted_parameter_matrix_payload(run_id)
        candidate_payload = self.candidate_detail_contract.load_sections(
            run_id,
            backtest_id,
            matrix,
            section_limits={
                # Rust produces the rich scalar/calendar/contribution contract
                # from the complete selected curve.  The response is bounded
                # again before it reaches the browser.
                "equity_curve": None,
                "execution_equity_curve": None,
                "holdings": None,
                "rebalance_audit": None,
                "rebalance_trades": None,
                "risk_gate_events": None,
            },
        )
        return self._project_candidate_detail_payload(
            run_id, backtest_id, matrix, candidate_payload, section_page=section_page
        )

    def _candidate_backtest_detail_section(
        self,
        run_id: str,
        backtest_id: str,
        section: str,
        *,
        page: int,
        page_size: int,
    ) -> Dict[str, Any]:
        matrix = self.payloads.load_persisted_parameter_matrix_payload(run_id)
        table_by_section = {
            "equity_series": "equity_curve",
            "execution_equity_series": "execution_equity_curve",
            "holding_rows": "holdings",
            "rebalance_rows": "rebalance_audit",
            "allocation_change_rows": "rebalance_trades",
            "risk_gate_rows": "risk_gate_events",
        }
        table_name = table_by_section.get(section)
        if table_name is None:
            # Derived rows must use the same selected-candidate Rust projection
            # as the initial view, never a different source or a strategy rerun.
            return self._candidate_backtest_detail_initial(
                run_id, backtest_id, section_page=(section, page, page_size)
            )
        start = (page - 1) * page_size
        candidate_payload = self.candidate_detail_contract.load_sections(
            run_id,
            backtest_id,
            matrix,
            section_ranges={table_name: (start, start + page_size)},
        )
        projected = self._project_candidate_detail_payload(
            run_id,
            backtest_id,
            matrix,
            candidate_payload,
            include_rich=False,
        )
        values = projected.get(section)
        if not isinstance(values, list):
            raise ValueError(f"detail section is unavailable: {section}")
        total_rows = candidate_payload.get("table_row_counts", {}).get(table_name)
        if total_rows is None:
            return self._candidate_backtest_detail_initial(
                run_id, backtest_id, section_page=(section, page, page_size)
            )
        return {
            "rows": values,
            "total_rows": total_rows,
            "page": page,
            "page_size": page_size,
            "total_pages": max(1, (total_rows + page_size - 1) // page_size),
            "has_next": start + len(values) < total_rows,
        }

    def _project_candidate_detail_payload(
        self,
        run_id: str,
        backtest_id: str,
        matrix: Dict[str, Any],
        candidate_payload: Dict[str, Any],
        *,
        include_rich: bool = True,
        section_page: tuple[str, int, int] | None = None,
    ) -> Dict[str, Any]:
        matching_row = next(
            (
                row
                for row in matrix.get("rows", [])
                if isinstance(row, dict)
                and str(row.get("backtest_id") or "") == str(backtest_id)
            ),
            None,
        )
        if not isinstance(matching_row, dict):
            raise FileNotFoundError(
                f"Backtest {backtest_id} is not present in parameter matrix {run_id}"
            )
        registry_entry = self.registry.load_registry_entry(run_id)
        strategy_summary = self.metrics_contract_payload._strategy_summary(
            run_id, registry_entry
        )
        strategy_path = (
            self.registry.resolve_run_paths(run_id)["snapshot_dir"]
            / "strategy_run.json"
        )
        strategy_config = self.metrics_contract_payload._read_json(strategy_path, {})
        benchmark_projection = self._candidate_benchmark_projection(
            run_id, strategy_config
        )
        rich_detail_payload = None
        if include_rich:
            overview = self.metrics_contract_payload.load(run_id)
            overview_row = next(
                (
                    row
                    for row in overview.get("rows", [])
                    if isinstance(row, dict)
                    and str(row.get("backtest_id") or "") == str(backtest_id)
                ),
                None,
            )
            enriched_row = dict(matching_row)
            if isinstance(overview_row, dict):
                enriched_row.update(overview_row)
            rich_detail_payload = self.runtime.project_candidate_detail_bundle(
                run_id=run_id,
                candidate_id=backtest_id,
                candidate_api_payload=candidate_payload,
                matrix_row=enriched_row,
                strategy_summary=strategy_summary,
                source_hashes=[
                    str(value) for value in overview.get("source_hashes", [])
                ],
                artifact_source_refs=[
                    str(value) for value in overview.get("artifact_source_refs", [])
                ],
                generated_at=str(
                    overview.get("generated_at") or self.server_started_at
                ),
            )
        return project_candidate_artifact_detail(
            run_id=run_id,
            candidate_id=backtest_id,
            candidate_api_payload=candidate_payload,
            matrix_row=matching_row,
            strategy_summary=strategy_summary,
            benchmark_series=benchmark_projection["benchmark_series"],
            benchmark_status=benchmark_projection["benchmark_status"],
            rich_detail_payload=rich_detail_payload,
            section_page=section_page,
        )

    @staticmethod
    def _read_identity_object(path: Path) -> Dict[str, Any]:
        try:
            payload = json.loads(path.read_text(encoding="utf-8-sig"))
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            return {}
        return payload if isinstance(payload, dict) else {}

    @classmethod
    def _identity_values(cls, payload: Any, *, keys: frozenset[str]) -> list[str]:
        values: list[str] = []
        if isinstance(payload, dict):
            for key, value in payload.items():
                if key in keys and isinstance(value, str) and value.strip():
                    values.append(value.strip())
                values.extend(cls._identity_values(value, keys=keys))
        elif isinstance(payload, list):
            for item in payload:
                values.extend(cls._identity_values(item, keys=keys))
        return values

    def _canonical_backtest_id(self, run_id: str, backtest_id: str) -> str:
        """Resolve a legacy result ID only through one run's stored identities.

        Older snapshots kept ``Backtest_id`` as the base strategy ID while the
        result index and metrics row stored the canonical candidate ID.  This
        resolver accepts that mismatch only when the same run has exactly one
        canonical candidate and an authoritative snapshot/config field equals
        the requested legacy ID.  It never edits the string or chooses a
        candidate from another run.
        """
        requested = str(backtest_id or "").strip()
        if not requested:
            raise BacktestDetailUnavailableError.for_contract(
                "identity_unavailable",
                "detail_unavailable: requested backtest identity is empty",
            )
        try:
            return validate_canonical_candidate_id(requested)
        except ValueError:
            pass

        paths = self.registry.resolve_run_paths(run_id)
        snapshot_dir = paths["snapshot_dir"]
        result_index = self._read_identity_object(
            snapshot_dir / "backtest_result_index.json"
        )
        run_snapshot = self._read_identity_object(snapshot_dir / "run_snapshot.json")
        strategy_snapshot = self._read_identity_object(
            snapshot_dir / "strategy_run.json"
        )
        backtester_snapshot = self._read_identity_object(
            snapshot_dir / "backtester_config.json"
        )
        run_config = self._read_identity_object(snapshot_dir / "run_config.json")
        metrics_payload = self._read_identity_object(
            paths["chart_payload_dir"] / "metrics_overview_payload.json"
        )

        canonical_values = self._identity_values(
            result_index, keys=frozenset({"backtest_id", "strategy_id"})
        )
        canonical_values.extend(
            self._identity_values(
                metrics_payload, keys=frozenset({"backtest_id", "strategy_id"})
            )
        )
        canonical_ids: set[str] = set()
        for value in canonical_values:
            try:
                canonical_ids.add(validate_canonical_candidate_id(value))
            except ValueError:
                continue

        authoritative_aliases = set(
            self._identity_values(
                run_snapshot,
                keys=frozenset({"Backtest_id", "backtest_id", "strategy_id"}),
            )
        )
        authoritative_aliases.update(
            self._identity_values(
                strategy_snapshot,
                keys=frozenset({"Backtest_id", "backtest_id", "strategy_id"}),
            )
        )
        authoritative_aliases.update(
            self._identity_values(
                backtester_snapshot,
                keys=frozenset({"Backtest_id", "backtest_id", "strategy_id"}),
            )
        )
        authoritative_aliases.update(
            self._identity_values(
                run_config,
                keys=frozenset({"Backtest_id", "backtest_id", "strategy_id"}),
            )
        )
        strategy_summary = metrics_payload.get("payload", metrics_payload)
        authoritative_aliases.update(
            self._identity_values(
                strategy_summary,
                keys=frozenset({"strategy_id"}),
            )
        )
        matches = {
            candidate
            for candidate in canonical_ids
            if requested in authoritative_aliases
            and candidate.split(":", 1)[0] in authoritative_aliases
        }
        if len(matches) == 1:
            return next(iter(matches))
        if len(matches) > 1:
            raise BacktestDetailUnavailableError.for_contract(
                "identity_ambiguous",
                f"detail_unavailable: legacy backtest identity maps to multiple candidates: {requested}",
            )
        raise BacktestDetailUnavailableError.for_contract(
            "identity_unavailable",
            f"detail_unavailable: no verified canonical identity mapping for {requested}",
        )

    def _matrix_detail_state(self, run_id: str, backtest_id: str) -> tuple[bool, bool]:
        """Return (is_matrix_candidate, has_persisted_candidate_descriptor)."""
        try:
            matrix = self.payloads.load_persisted_parameter_matrix_payload(run_id)
        except ResultPackageError:
            raise
        except (FileNotFoundError, ValueError):
            return False, False
        rows = matrix.get("rows", []) if isinstance(matrix, dict) else []
        row = next(
            (
                item
                for item in rows
                if isinstance(item, dict)
                and str(item.get("backtest_id") or "") == str(backtest_id)
            ),
            None,
        )
        if not isinstance(row, dict):
            return False, False
        return True, isinstance(row.get("candidate_detail_artifact"), dict)

    def _materialize_canonical_detail(
        self, run_id: str, backtest_id: str
    ) -> Dict[str, Any]:
        """Materialize through the shared canonical runtime path.

        This is also the migration point for old cached detail indexes: a
        stale generated file is replaced atomically by the current Rust
        projection from the immutable source artifacts.
        """
        try:
            self.runtime.materialize_backtest_detail(run_id, backtest_id)
            return self.backtest_detail_contract.load(run_id, backtest_id)
        except ResultPackageError:
            raise
        except (FileNotFoundError, ValueError, OSError) as exc:
            raise BacktestDetailUnavailableError.for_contract(
                "detail_unavailable",
                f"detail_unavailable: Backtest detail is unavailable for {backtest_id}: {exc}",
            ) from exc

    def backtest_detail(self, run_id: str, backtest_id: str) -> Dict[str, Any]:
        backtest_id = self._canonical_backtest_id(run_id, backtest_id)
        try:
            payload = self.backtest_detail_contract.load(run_id, backtest_id)
        except ResultPackageError:
            raise
        except (FileNotFoundError, ValueError):
            is_matrix_candidate, has_descriptor = self._matrix_detail_state(
                run_id, backtest_id
            )
            if is_matrix_candidate and has_descriptor:
                try:
                    return self._candidate_backtest_detail(run_id, backtest_id)
                except CandidateDetailContractError:
                    raise
            try:
                payload = self._materialize_canonical_detail(run_id, backtest_id)
            except ResultPackageError:
                raise
            except BacktestDetailUnavailableError:
                raise
            except (FileNotFoundError, ValueError, OSError) as exc:
                raise BacktestDetailUnavailableError.for_contract(
                    "detail_unavailable",
                    f"detail_unavailable: Backtest detail is unavailable for {backtest_id}: {exc}",
                ) from exc
        return self._decorate_backtest_detail(run_id, backtest_id, payload)

    def _decorate_backtest_detail(
        self, run_id: str, backtest_id: str, payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        overview = self.metrics_contract_payload.load(run_id)
        matching_row = next(
            (
                row
                for row in overview.get("rows", [])
                if isinstance(row, dict)
                and str(row.get("backtest_id") or "") == str(backtest_id)
            ),
            None,
        )
        if not isinstance(matching_row, dict):
            raise ValueError(
                f"Backtest detail has no matching metrics row: {backtest_id}"
            )
        strategy_summary = copy.deepcopy(overview.get("strategy_summary"))
        annualization = copy.deepcopy(overview.get("annualization"))
        time_context = (
            strategy_summary.get("time_context")
            if isinstance(strategy_summary, dict)
            else None
        )
        if (
            not isinstance(strategy_summary, dict)
            or not isinstance(time_context, dict)
            or not time_context
            or not isinstance(annualization, dict)
        ):
            raise ValueError(
                "Backtest detail requires typed time_context and annualization"
            )
        payload["api_projection_schema_version"] = "backtest_detail_api.v2"
        payload["strategy_summary"] = strategy_summary
        payload["time_context"] = copy.deepcopy(time_context)
        payload["annualization"] = annualization
        payload["projected_session_count"] = matching_row.get("projected_session_count")
        payload["projected_return_interval_count"] = matching_row.get(
            "projected_return_interval_count"
        )
        return payload

    def backtest_detail_initial(self, run_id: str, backtest_id: str) -> Dict[str, Any]:
        """Serve a bounded selected-candidate view without loading all sections."""

        canonical_id = self._canonical_backtest_id(run_id, backtest_id)
        try:
            payload = self.backtest_detail_contract.load_initial(run_id, canonical_id)
        except ResultPackageError:
            raise
        except (FileNotFoundError, ValueError):
            is_matrix_candidate, has_descriptor = self._matrix_detail_state(
                run_id, canonical_id
            )
            if not (is_matrix_candidate and has_descriptor):
                try:
                    self.runtime.materialize_backtest_detail(run_id, canonical_id)
                    payload = self.backtest_detail_contract.load_initial(
                        run_id, canonical_id
                    )
                except ResultPackageError:
                    raise
                except (
                    BacktestDetailUnavailableError,
                    FileNotFoundError,
                    ValueError,
                    OSError,
                ) as exc:
                    if isinstance(exc, BacktestDetailUnavailableError):
                        raise
                    raise BacktestDetailUnavailableError.for_contract(
                        "detail_unavailable",
                        f"detail_unavailable: Backtest detail is unavailable for {canonical_id}: {exc}",
                    ) from exc
            else:
                payload = self._candidate_backtest_detail_initial(run_id, canonical_id)
        return self._decorate_backtest_detail(run_id, canonical_id, payload)

    def backtest_detail_section(
        self,
        run_id: str,
        backtest_id: str,
        section: str,
        *,
        page: int = 1,
        page_size: int = 50,
    ) -> Dict[str, Any]:
        """Read one heavy section explicitly, with stable page metadata."""

        if page < 1 or page_size < 1 or page_size > 500:
            raise ValueError(
                "detail section page must be positive and page_size <= 500"
            )
        canonical_id = self._canonical_backtest_id(run_id, backtest_id)
        try:
            page_payload = self.backtest_detail_contract.load_section_page(
                run_id,
                canonical_id,
                section,
                page=page,
                page_size=page_size,
            )
        except ResultPackageError:
            raise
        except (FileNotFoundError, ValueError):
            is_matrix_candidate, has_descriptor = self._matrix_detail_state(
                run_id, canonical_id
            )
            if not (is_matrix_candidate and has_descriptor):
                self.runtime.materialize_backtest_detail(run_id, canonical_id)
                page_payload = self.backtest_detail_contract.load_section_page(
                    run_id, canonical_id, section, page=page, page_size=page_size,
                )
            else:
                page_payload = self._candidate_backtest_detail_section(
                    run_id, canonical_id, section, page=page, page_size=page_size,
                )
        return {
            "schema_version": "backtest_detail_section.v1",
            "contract_id": "lo2cin4bt.backtest_detail_section.v1",
            "run_id": run_id,
            "backtest_id": canonical_id,
            "section": section,
            "rows": page_payload["rows"],
            "pagination": {
                "page": page,
                "page_size": page_size,
                "total_rows": page_payload["total_rows"],
                "total_pages": page_payload["total_pages"],
                "has_next": page_payload["has_next"],
            },
            "data_delivery": {
                "schema_version": "metrics_response_budget.v1",
                "mode": "section_page",
                "raw_data_available": True,
            },
        }

    def backtest_detail_raw_download(
        self, run_id: str, backtest_id: str
    ) -> tuple[Path, str, bool]:
        """Return a file bundle for download without parsing it in the browser."""

        canonical_id = self._canonical_backtest_id(run_id, backtest_id)
        detail_path = self.backtest_detail_contract.artifact_path(run_id, canonical_id)
        if detail_path.is_file():
            index = self.backtest_detail_contract._read_json(detail_path)
            if index.get("schema_version") != "backtest_detail_index.v2":
                return detail_path, f"{canonical_id}.detail.json", False
            download_dir = (
                self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "downloads"
            )
            download_dir.mkdir(parents=True, exist_ok=True)
            bundle_path = download_dir / f"{canonical_id}.detail.bundle.zip"
            with zipfile.ZipFile(
                bundle_path, "w", compression=zipfile.ZIP_DEFLATED
            ) as bundle:
                bundle.write(detail_path, "backtest_detail.index.json")
                refs: list[tuple[str, dict[str, Any]]] = []

                def collect(value: Any, label: str) -> None:
                    if isinstance(value, dict) and value.get("series_id"):
                        refs.append((label, value))
                        return
                    if isinstance(value, dict):
                        for child_label, child in value.items():
                            collect(child, f"{label}-{child_label}")

                collect(index.get("shared_series_refs", {}), "shared")
                collect(index.get("section_refs", {}), "sections")
                for field, descriptor in refs:
                    series_id = str(descriptor.get("series_id") or "")
                    if not re.fullmatch(r"[0-9a-f]{64}", series_id):
                        raise ValueError(
                            f"detail download reference is invalid: {field}"
                        )
                    source = (
                        self.registry.resolve_run_paths(run_id)["shared_series_dir"]
                        / f"{series_id}.json"
                    )
                    if not source.is_file():
                        raise FileNotFoundError(
                            f"detail download section is missing: {field}"
                        )
                    bundle.write(source, f"sections/{field}-{series_id}.json")
            return bundle_path, f"{canonical_id}.detail.bundle.zip", True

        is_matrix_candidate, has_descriptor = self._matrix_detail_state(
            run_id, canonical_id
        )
        if is_matrix_candidate and has_descriptor:
            matrix = self.payloads.load_persisted_parameter_matrix_payload(run_id)
            path, _descriptor = self.candidate_detail_contract.resolve_download(
                run_id, canonical_id, matrix
            )
            return path, f"{canonical_id}.detail.json", False
        raise FileNotFoundError(f"backtest detail artifact not found: {canonical_id}")

    def backtest_detail_path(self, run_id: str, backtest_id: str) -> Path:
        backtest_id = self._canonical_backtest_id(run_id, backtest_id)
        try:
            return self.backtest_detail_contract.path(run_id, backtest_id)
        except ResultPackageError:
            raise
        except (FileNotFoundError, ValueError):
            is_matrix_candidate, has_descriptor = self._matrix_detail_state(
                run_id, backtest_id
            )
            if is_matrix_candidate and has_descriptor:
                matrix = self.payloads.load_persisted_parameter_matrix_payload(run_id)
                try:
                    path, _descriptor = self.candidate_detail_contract.resolve_download(
                        run_id, backtest_id, matrix
                    )
                    return path
                except CandidateDetailContractError:
                    raise
            self._materialize_canonical_detail(run_id, backtest_id)
            try:
                return self.backtest_detail_contract.path(run_id, backtest_id)
            except ResultPackageError:
                raise
            except (FileNotFoundError, ValueError) as exc:
                raise BacktestDetailUnavailableError.for_contract(
                    "detail_unavailable",
                    f"detail_unavailable: Backtest detail is unavailable for {backtest_id}: {exc}",
                ) from exc

    def export_backtest_csv(
        self, run_id: str, backtest_id: str
    ) -> tuple[pd.DataFrame, str]:
        artifact_path = self._artifact_existing_path(run_id, "backtester_parquet")
        if artifact_path is None:
            artifact_path = self._artifact_existing_path(
                run_id, "portfolio_equity_curve_parquet"
            )
        if artifact_path is None:
            raise FileNotFoundError(
                f"Backtest result parquet not found for run {run_id}"
            )

        records = pd.read_parquet(
            artifact_path,
            filters=[("Backtest_id", "==", str(backtest_id))],
        )

        if records.empty:
            raise FileNotFoundError(f"Backtest {backtest_id} not found in run {run_id}")

        label = str(self.backtest_detail(run_id, backtest_id).get("label", backtest_id))
        safe_label = "".join(
            ch if ch.isalnum() or ch in {"-", "_"} else "_" for ch in label
        ).strip("_") or str(backtest_id)
        filename = f"{safe_label}_{backtest_id}.csv"
        return records, filename

    def wfa_dashboard(self, run_id: str) -> Dict[str, Any]:
        path = self.payloads.ensure_wfa_dashboard_payload(run_id)
        return AppPayloadService._load_json(path, {})

    def statanalyser_summary(self, run_id: str) -> Dict[str, Any]:
        path = self.payloads.ensure_statanalyser_summary_payload(run_id)
        return AppPayloadService._load_json(path, {})

    def ai_readable_output(self, run_id: str) -> Dict[str, Any]:
        path = self.payloads.ensure_ai_readable_output(run_id)
        return AppPayloadService._load_json(path, {})

    def _dedupe_preferred_runs(
        self, rows: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for row in rows:
            run_id = str(row.get("run_id", ""))
            identity = load_strategy_series_identity(self.registry, run_id)
            grouped.setdefault(identity.series_id, []).append(
                {**row, "series_id": identity.series_id, "series_status": identity.status}
            )

        def score(item: Dict[str, Any]) -> tuple[str, str]:
            return (str(item.get("created_at", "")), str(item.get("run_id", "")))

        selected = []
        for group in grouped.values():
            latest = max(group, key=score)
            selected.append(
                {
                    **latest,
                    "history_count": len(group),
                    "is_latest": True,
                }
            )
        selected.sort(key=lambda item: str(item.get("created_at", "")), reverse=True)
        return selected

    def _decorate_run(
        self,
        row: Dict[str, Any],
        *,
        strategy_summary: Dict[str, Any] | None = None,
        manifest: Dict[str, Any] | None = None,
    ) -> Dict[str, Any]:
        payload = dict(row)
        run_id = str(row.get("run_id", ""))
        snapshot_dir = self.registry.resolve_run_paths(run_id)["snapshot_dir"]
        snapshot = snapshot_dir / "run_snapshot.json"
        if snapshot.exists():
            snapshot_payload = AppPayloadService._load_json(snapshot, None)
            if not isinstance(snapshot_payload, dict):
                raise ValueError(f"Run snapshot must be a JSON object: {snapshot}")
            resolved = snapshot_payload.get("resolved_configs", {})
            if not isinstance(resolved, dict):
                raise ValueError(
                    f"Run snapshot resolved_configs must be an object: {snapshot}"
                )
            payload["dataloader_config"] = resolved.get("dataloader_config", {})
            payload["backtester_config"] = resolved.get("backtester_config", {})
            payload["wfa_config"] = resolved.get("wfa_config", {})
        strategy_snapshot = snapshot_dir / "strategy_run.json"
        if strategy_snapshot.exists():
            strategy_run_config = AppPayloadService._load_json(
                strategy_snapshot,
                None,
            )
            if not isinstance(strategy_run_config, dict):
                raise ValueError(
                    f"Strategy snapshot must be a JSON object: {strategy_snapshot}"
                )
            if (
                str(strategy_run_config.get("schema_version", "")).strip().lower()
                != "strategy_run"
            ):
                raise ValueError(
                    f"Strategy snapshot must use canonical strategy_run schema: "
                    f"{strategy_snapshot}"
                )
            backtester_config = copy.deepcopy(
                payload.get("backtester_config", {})
                if isinstance(payload.get("backtester_config"), dict)
                else {}
            )
            backtester_config["strategy_run_config"] = strategy_run_config
            payload["backtester_config"] = backtester_config
        if str(row.get("module", "")) == "autorunner":
            index_path = (
                self.registry.resolve_run_paths(run_id)["snapshot_dir"]
                / "backtest_result_index.json"
            )
            payload["semantic_index_complete"] = index_path.exists()
            if not index_path.exists():
                payload["strategy_label_mode"] = "internal_id_fallback"
            payload["strategy_summary"] = (
                copy.deepcopy(strategy_summary)
                if strategy_summary is not None
                else self.payloads._strategy_summary(run_id)
            )
        payload = decorate_run_label(payload)
        resolved_manifest = (
            manifest
            or self._artifact_manifest_if_published(run_id)
            or {"artifacts": []}
        )
        artifacts = (
            resolved_manifest.get("artifacts", [])
            if isinstance(resolved_manifest, dict)
            else []
        )
        if str(row.get("module", "")) == "autorunner" and strategy_summary is None:
            for artifact in artifacts:
                if artifact.get("artifact_type") != "portfolio_metadata_json":
                    continue
                try:
                    metadata_path = self.registry.verified_artifact_path(
                        run_id, artifact
                    )
                except ResultPackageError as exc:
                    if not exc.is_preverification_absence:
                        raise
                except ValueError:
                    continue
                if metadata_path.is_file():
                    metadata = AppPayloadService._load_json(metadata_path, {})
                    if isinstance(metadata, dict):
                        payload["strategy_summary"] = (
                            self.payloads._portfolio_strategy_summary(run_id, metadata)
                        )
                    break
        preferred_types = {
            "autorunner": "metricstracker_parquet",
            VALIDATION_WORKFLOW_CANONICAL: "wfa_parquet",
            "statanalyser": "statanalyser_summary_json",
        }
        artifact_name = None
        preferred = preferred_types.get(str(row.get("module", "")))
        preferred_candidates = [preferred] if preferred else []
        if str(row.get("module", "")) == "autorunner":
            preferred_candidates.extend(
                ["portfolio_metadata_json", "portfolio_equity_curve_parquet"]
            )
        if preferred_candidates:
            for artifact in artifacts:
                if artifact.get("artifact_type") not in preferred_candidates:
                    continue
                path = Path(str(artifact.get("path", "")))
                name = path.name.lower()
                if "_audit" in name or "_metadata" in name:
                    if artifact.get("artifact_type") != "portfolio_metadata_json":
                        continue
                if artifact.get("artifact_type") == "portfolio_metadata_json":
                    artifact_name = path.name
                    break
                if "_audit" in name or "_metadata" in name:
                    continue
                artifact_name = path.name
                break
        payload["primary_artifact_name"] = artifact_name
        if module_matches(str(row.get("module", "")), VALIDATION_WORKFLOW_CANONICAL):
            payload["selector_label"] = str(
                payload.get("display_label", "")
            ).strip() or str(artifact_name or run_id)
        return payload

    def _has_artifact_type(self, run_id: str, artifact_type: str) -> bool:
        if not run_id:
            return False
        manifest = self._artifact_manifest_if_published(run_id)
        if manifest is None:
            return False
        artifacts = manifest.get("artifacts", []) if isinstance(manifest, dict) else []
        for artifact in artifacts:
            if artifact.get("artifact_type") != artifact_type:
                continue
            try:
                self.registry.verified_artifact_path(run_id, artifact)
                return True
            except ResultPackageError as exc:
                if not exc.is_preverification_absence:
                    raise
            except ValueError:
                continue
        return False

    def _has_metrics_renderable_output(self, run_id: str) -> bool:
        if not run_id:
            return False
        projected = self._verified_artifact_named(
            run_id, "metrics_overview_payload.json"
        )
        if self._json_header_has_contract(
            projected,
            '"schema_version":"metrics_overview_index.v1"',
            '"contract_id":"lo2cin4bt.metrics_overview_index.v1"',
        ):
            return True

        plot_bundle = self._verified_artifact_named(run_id, "asset_curve_compare.json")
        return self._json_header_has_contract(
            plot_bundle,
            '"schema_version":"plot_bundle_index.v1"',
            '"contract_id":"lo2cin4bt.plot_bundle_index.v1"',
        ) and self._has_artifact_type(run_id, "metricstracker_parquet")

    @staticmethod
    def _json_header_has_contract(path: Path | None, *markers: str) -> bool:
        if path is None or not path.is_file():
            return False
        try:
            with path.open("r", encoding="utf-8-sig") as handle:
                header = handle.read(8192)
        except (OSError, UnicodeError):
            return False
        return all(marker in header for marker in markers)

    def _verified_artifact_named(self, run_id: str, filename: str) -> Path | None:
        manifest = self._artifact_manifest_if_published(run_id)
        if manifest is None:
            return None
        return self._verified_artifact_named_from_manifest(run_id, manifest, filename)

    def _verified_artifact_named_from_manifest(
        self,
        run_id: str,
        manifest: Dict[str, Any],
        filename: str,
    ) -> Path | None:
        for artifact in manifest.get("artifacts", []):
            if not isinstance(artifact, dict):
                continue
            if Path(str(artifact.get("path") or "")).name != filename:
                continue
            try:
                return self.registry.verified_artifact_path(run_id, artifact)
            except ResultPackageError as exc:
                if not exc.is_preverification_absence:
                    raise
            except ValueError:
                return None
        return None

    @staticmethod
    def _is_hidden_sample_run(row: Dict[str, Any]) -> bool:
        config_name = str(row.get("config_filename", "")).lower()
        label = str(row.get("display_label", "")).lower()
        semantic = str(row.get("semantic_label", "")).lower()
        sample_markers = ("multi_asset_sample", "sample-monthly-top2", "aaa-bbb-ccc")
        return any(
            marker in value
            for marker in sample_markers
            for value in (config_name, label, semantic)
        )

    def _artifact_existing_path(self, run_id: str, artifact_type: str) -> Path | None:
        if not run_id:
            return None
        manifest = self._artifact_manifest_if_published(run_id)
        if manifest is None:
            return None
        artifacts = manifest.get("artifacts", []) if isinstance(manifest, dict) else []
        for artifact in artifacts:
            if artifact.get("artifact_type") != artifact_type:
                continue
            try:
                return self.registry.verified_artifact_path(run_id, artifact)
            except ResultPackageError as exc:
                if not exc.is_preverification_absence:
                    raise
            except ValueError:
                continue
        return None

    def _artifact_manifest_if_published(self, run_id: str) -> Dict[str, Any] | None:
        """Return absence only before a committed package exists; propagate damage."""

        try:
            return self.registry.load_artifact_manifest(run_id)
        except ResultPackageError as exc:
            if exc.is_preverification_absence:
                return None
            raise

    @staticmethod
    def _sanitize_generated_config_block(payload: Dict[str, Any]) -> Dict[str, Any]:
        if not isinstance(payload, dict):
            return {}
        sanitized = copy.deepcopy(payload)
        sanitized.pop("__config_file_path", None)
        return sanitized

    def _has_renderable_wfa(self, run_id: str) -> bool:
        return self._has_artifact_type(run_id, "wfa_parquet")

    def _has_heatmap_axes(self, run_id: str) -> bool:
        snapshot_dir = self.registry.resolve_run_paths(run_id)["snapshot_dir"]
        execution_plan_path = snapshot_dir / "execution_plan.json"
        if not execution_plan_path.exists():
            return False
        try:
            payload = json.loads(execution_plan_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"Unable to read {execution_plan_path}: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError(
                f"Execution plan must contain a JSON object: {execution_plan_path}"
            )
        param_axes = payload.get("param_axes", [])
        if not isinstance(param_axes, list):
            raise ValueError(
                f"Execution plan param_axes must be a list: {execution_plan_path}"
            )
        axes = [
            axis.get("name")
            for axis in param_axes
            if isinstance(axis, dict) and axis.get("name")
        ]
        return len(axes) >= 2

    def _parameter_review_templates_path(self) -> Path:
        return self.repo_root / "workspace" / "wfa" / "parameter-review-templates.json"

    def _load_parameter_review_template_store(self) -> Dict[str, Any]:
        path = self._parameter_review_templates_path()
        payload = (
            json.loads(path.read_text(encoding="utf-8"))
            if path.exists()
            else {"schema_version": "1.1", "default_template_name": "", "templates": []}
        )
        if not isinstance(payload, dict):
            raise ValueError(
                f"Parameter review template store requires a JSON object: {path}"
            )
        payload.setdefault("schema_version", "1.1")
        payload.setdefault("default_template_name", "")
        payload.setdefault("templates", [])
        return payload

    def _write_parameter_review_template_store(self, payload: Dict[str, Any]) -> None:
        path = self._parameter_review_templates_path()
        path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
        )

    def _default_parameter_review_overrides(self) -> Dict[str, Dict[str, Any]]:
        store = self._load_parameter_review_template_store()
        default_name = str(store.get("default_template_name", "") or "").strip().lower()
        templates = store.get("templates", []) if isinstance(store, dict) else []
        default_template = next(
            (
                item
                for item in templates
                if str(item.get("name", "")).strip().lower() == default_name
            ),
            None,
        )
        if not isinstance(default_template, dict):
            return {"acceptance": {}, "ranking": {}}
        acceptance = default_template.get("acceptance", {})
        ranking = default_template.get("ranking", {})
        return {
            "acceptance": acceptance if isinstance(acceptance, dict) else {},
            "ranking": ranking if isinstance(ranking, dict) else {},
        }
