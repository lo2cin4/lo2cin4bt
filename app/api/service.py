from __future__ import annotations

import copy
from contextvars import ContextVar
from contextlib import contextmanager
import math
import hashlib
import tempfile
import threading
from collections import OrderedDict
import json
import logging
import os
import re
import shlex
import shutil
import subprocess
import sys
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List
from uuid import uuid4
from urllib.parse import urlparse

import pandas as pd
from app.runtime.file_generation import FileGenerations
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
from runtime_contracts.windows_path_io import io_path

from .labels import decorate_run_label
from .backtest_detail_contract import (
    BacktestDetailContractService,
    BacktestDetailUnavailableError,
)
from .cash_financial_detail_contract import (
    CashFinancialDetailContractService,
    CashFinancialDetailError,
)
from .cash_valuation_detail_contract import CashValuationDetailContractService
from .perpetual_detail_contract import PerpetualDetailContractService
from .candidate_detail_contract import (
    CandidateDetailContractError,
    CandidateDetailContractService,
)
from .metrics_contract_payload import MetricsContractPayloadService
from .metrics_selector_index import SelectorEvidence
from .read_side_projection import ReadEvidence, current_registry_row, decoration_evidence
from .shared_chart_series import ResponseBudgetExceededError, SharedChartSeriesStore
from app.runtime.artifact_coordination import registry_scope, serialized_projection
from .static_result_projections import (
    build_benchmark_projection,
    project_candidate_artifact_detail,
)
from .payloads import AppPayloadService
from .scheduler import AppBatchScheduler


LOGGER = logging.getLogger(__name__)

_SELECTOR_ARTIFACT_TYPES = frozenset({"metricstracker_parquet", "portfolio_metadata_json", "portfolio_equity_curve_parquet"})

_matrix_executable_scope = ContextVar("matrix_executable_scope", default=None)
_matrix_canonical_scope = ContextVar("matrix_canonical_scope", default=None)

@contextmanager
def _matrix_executable_read_scope():
    token = _matrix_executable_scope.set({})
    canonical_token = _matrix_canonical_scope.set({})
    try:
        yield
    finally:
        _matrix_canonical_scope.reset(canonical_token)
        _matrix_executable_scope.reset(token)

def _verified_matrix_canonical(package, run_id: str, path: Path):
    record, raw = package.read_verified_json_bytes(run_id, path)
    scope = _matrix_canonical_scope.get()
    key = (package, run_id, str(path))
    cached = scope.get(key) if scope is not None else None
    if cached is not None and cached[0] == raw:
        return record, cached[1]
    payload = json.loads(raw.decode("utf-8"))
    if scope is not None:
        scope[key] = (raw, payload)
    return record, payload

def _matrix_executable_hash(process, path: Path) -> str:
    """Reuse only within one synchronous request while the same executable is running."""
    scope = _matrix_executable_scope.get()
    args = process.args
    launched = args[0] if isinstance(args, (list, tuple)) and args else None
    # Windows holds the running image against replacement; do not assume that on
    # another platform or when this process was launched through a wrapper.
    if os.name != "nt" or not launched or Path(launched).resolve() != path.resolve():
        return hashlib.sha256(path.read_bytes()).hexdigest()
    stat = path.stat()
    identity = (process, process.pid, str(path.resolve(strict=True)), stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
    if process.poll() is not None:
        raise ResultPackageError("engine_identity_changed", "native process exited during matrix read")
    if scope is not None and scope:
        if scope["identity"] != identity:
            raise ResultPackageError("engine_identity_changed", "native executable or process changed during matrix read")
        return scope["sha256"]
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    after = path.stat()
    if process.poll() is not None or (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns) != (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns):
        raise ResultPackageError("engine_identity_changed", "native executable changed during hashing")
    if scope is not None:
        scope.update(identity=identity, sha256=digest)
    return digest


def _resolve_screenshot_node(repo_root: Path, *, windows: bool = os.name == "nt") -> str:
    def is_executable(path: Path) -> bool:
        return path.is_file() and (windows or os.access(path, os.X_OK))

    override = os.getenv("LO2CIN4BT_NODE_EXE")
    if override:
        path = Path(override).expanduser()
        if is_executable(path):
            return str(path.resolve())

    if node := shutil.which("node"):
        return node

    portable = Path("env/tools/nodejs") / ("node.exe" if windows else "bin/node")
    for parent in (repo_root, *repo_root.parents):
        if is_executable(path := parent / portable):
            return str(path)

    if windows:
        for variable, relative in (
            ("ProgramFiles", "nodejs/node.exe"),
            ("ProgramFiles(x86)", "nodejs/node.exe"),
            ("LOCALAPPDATA", "Programs/nodejs/node.exe"),
        ):
            if directory := os.getenv(variable):
                if is_executable(path := Path(directory) / relative):
                    return str(path)

    raise RuntimeError(
        "Node.js is required to capture screenshot bundles. Install Node.js or set "
        "LO2CIN4BT_NODE_EXE to its executable."
    )


class AppAPIService:
    def __init__(self, repo_root: Path, *, product_root: Path | None = None):
        self.repo_root = Path(repo_root).resolve()
        self.product_root = Path(product_root).resolve() if product_root is not None else self.repo_root
        self.server_session_id = f"app-{uuid4().hex[:12]}"
        self.server_started_at = (
            datetime.now().astimezone().isoformat(timespec="seconds")
        )
        desktop_worker = os.getenv("LO2CIN4BT_DESKTOP_WORKER") == "1"
        if desktop_worker:
            self.server_session_id = os.getenv("LO2CIN4BT_DESKTOP_SESSION", self.server_session_id)
            self.server_started_at = os.getenv("LO2CIN4BT_DESKTOP_STARTED_AT", self.server_started_at)
        self._parameter_review_templates_lock = threading.RLock()
        self._metrics_selector_lock = threading.Lock()
        self._metrics_selector_entries = {}
        self.registry = AppRegistry(self.repo_root)
        self.runtime = AppRuntimeService(
            self.repo_root,
            close_interrupted_runs=True,
            app_server_session_id=self.server_session_id,
            product_root=self.product_root,
        )
        self.payloads = AppPayloadService(self.repo_root, self.registry)
        self.payloads.cash_trade_summary_reader = self._matrix_cash_trade_summary
        self.payloads.complete_matrix_projection = self._complete_matrix_projection
        # Load the existing research builder before advertising API readiness.
        _ = self.payloads.heatmap_builder
        self.metrics_contract_payload = MetricsContractPayloadService(self.registry)
        self.backtest_detail_contract = BacktestDetailContractService(self.registry)
        self.cash_financial_detail_contract = CashFinancialDetailContractService(
            self.registry
        )
        self.cash_valuation_detail_contract = CashValuationDetailContractService(
            self.registry
        )
        self.perpetual_detail_contract = PerpetualDetailContractService(self.registry)
        self.candidate_detail_contract = CandidateDetailContractService(self.registry)
        self.scheduler = AppBatchScheduler(
            self.runtime,
            self.registry,
            self.payloads,
            server_session_id=self.server_session_id,
            publish_run_read_side=self._publish_completed_run_read_side,
        )
        self.rust_batch_services = self._prewarm_rust_batch_services()
        if desktop_worker:
            print(f"LO2CIN4BT_WORKER_SERVICES={json.dumps(self.rust_batch_services)}", flush=True)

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

    def live_status(self, *, include_rust_batch_services: bool = False) -> Dict[str, Any]:
        active_batches = self.scheduler.list_active_batches()
        status = {
            "server_session_id": self.server_session_id,
            "server_started_at": self.server_started_at,
            "active_batches": active_batches,
            "resource_snapshot": {
                "cpu_count": os.cpu_count() or 1,
                "scheduler_capacity": self.scheduler.capacity,
                "active_batch_count": len(active_batches),
            },
        }
        if include_rust_batch_services:
            status["rust_batch_services"] = self.rust_batch_services
        return status

    def command_center(self, *, publish_read_side: bool = False) -> Dict[str, Any]:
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
            "successful_runs": self._command_center_completed(completed_runs, publish_read_side),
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

    def _command_center_completed(self, rows: List[Dict[str, Any]], publish: bool) -> List[Dict[str, Any]]:
        if not publish:
            return [self._decorate_run(row) for row in rows]
        before, after = FileGenerations(), FileGenerations()
        output = []
        for row in rows:
            evidence = decoration_evidence(self, row["run_id"], before)
            result = self._decorate_run(row)
            if evidence is not None and current_registry_row(self, row):
                evidence.publish(after, "decorated", row["run_id"], result)
            output.append(result)
        return output

    def _publish_completed_run_read_side(self, run_id: str) -> None:
        """Prepare desktop selector metadata when postprocessing closes a run."""
        try:
            paths = self.registry.resolve_run_paths(run_id)
            row = self.registry._registry_summary(
                self.registry.load_registry_entry(run_id), paths["run_registry"],
            )
            before, after = FileGenerations(), FileGenerations()
            status = row["status"]
            module = row["module"]
            evidence = decoration_evidence(self, run_id, before)
            if evidence is not None and current_registry_row(self, row):
                if module == VALIDATION_WORKFLOW_CANONICAL:
                    if self._has_renderable_wfa(run_id) and self._has_current_time_context(run_id):
                        evidence.publish(after, "wfa", run_id, self._decorate_run(row))
                    else:
                        evidence.publish(after, "wfa", run_id, None)
                if status == "completed" and module != VALIDATION_WORKFLOW_CANONICAL:
                    evidence.publish(after, "decorated", run_id, self._decorate_run(row))
            if module == "statanalyser" and status in {"completed", "partial"}:
                self._stat_run_entry(row, publish_read_side=True)
            if module == "autorunner" and status in {"completed", "partial"} and not self._is_hidden_sample_run(row):
                with self.registry.result_packages.read_scope():
                    selector = SelectorEvidence.inspect(self, row, before)
                    if selector is not None:
                        metrics = self._metrics_selector_entry(row)
                        if selector.matches(after):
                            self._publish_metrics_read_side({run_id: (row, selector, metrics)}, before)
        except (OSError, ValueError, TypeError, KeyError, ResultPackageError):
            LOGGER.debug("Desktop read projection unavailable for %s", run_id, exc_info=True)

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
        backtest_id = self._canonical_backtest_id(run_id, backtest_id)
        detail = self.backtest_detail(run_id, backtest_id)
        result_type = detail.get('result_type') or 'single_asset'
        if detail.get('contract_id') == 'lo2cin4bt-app-portfolio-detail-payload-v1':
            result_type = 'portfolio'
        if (detail.get('run_id', run_id) != run_id
            or detail.get('backtest_id', detail.get('candidate_id', backtest_id)) != backtest_id):
            raise ValueError('Screenshot detail identity differs from selected candidate')
        native = result_type == 'usdt_perpetual'
        materialization = detail.get('result_materialization', 'full')
        if native and materialization not in {'full', 'summary_only'}:
            raise ValueError('Screenshot materialization is unsupported')
        contract_path = (
            self.product_root / "app" / "contracts" / (
                'perpetual-screenshot-bundle-v1.contract.json' if native else 'screenshot-bundle-v1.contract.json')
        )
        runner_path = self.product_root / "scripts" / "capture_screenshot_bundle.mjs"
        if not contract_path.exists() or not runner_path.exists():
            raise FileNotFoundError("Screenshot bundle contract or runner is missing")
        contract = json.loads(contract_path.read_text(encoding="utf-8"))
        capture_definitions = contract.get('captures', [])
        if native:
            captures = [item for item in capture_definitions if materialization in item.get('materializations', [])]
        else:
            captures = [item for item in capture_definitions if 'result_types' not in item or result_type in item['result_types']]
        expected_filenames = [
            str(item.get("filename", ""))
            for item in captures
            if isinstance(item, dict) and item.get("filename")
        ]
        if (not expected_filenames or len(set(expected_filenames)) != len(expected_filenames)
            or any(not re.fullmatch(r'[A-Za-z0-9_-]+\.png', name) for name in expected_filenames)):
            raise ValueError(
                "Screenshot bundle contract has invalid or duplicate PNG files"
            )

        node_executable = _resolve_screenshot_node(self.repo_root)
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
        if final_dir.exists() or staging_dir.exists():
            raise FileExistsError('Screenshot destination already exists')
        if not native:
            command.extend(['--result-type', result_type])
        try:
            if native:
                staging_dir.mkdir()
                plan = {key: value for key, value in contract.items() if key != 'captures'}
                plan.update(schema_version=contract['plan_schema_version'], contract_schema_version=contract['schema_version'],
                    run_id=run_id, backtest_id=backtest_id, result_type=result_type,
                    result_materialization=materialization, captures=captures)
                plan_path = staging_dir / 'capture-plan.json'
                plan_path.write_text(json.dumps(plan, ensure_ascii=False, indent=2), encoding='utf-8')
                command.extend(['--capture-plan', str(plan_path)])
            completed = subprocess.run(
                command,
                cwd=self.repo_root,
                capture_output=True,
                encoding="utf-8",
                errors="replace",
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
            captured = expected_filenames
            skipped = []
            if native:
                outcome = json.loads(completed.stdout)
                identity = dict(schema_version=contract['runner_result_schema_version'], run_id=run_id,
                    backtest_id=backtest_id, contract_schema_version=contract['schema_version'])
                if not isinstance(outcome, dict) or any(outcome.get(key) != value for key, value in identity.items()):
                    raise RuntimeError('Screenshot runner plan/identity echo differs')
                captured, skipped = outcome.get('captured'), outcome.get('skipped')
                if (not isinstance(captured, list) or any(not isinstance(name, str) for name in captured)
                    or not isinstance(skipped, list) or any(not isinstance(item, dict) or item.get('state') != 'unavailable'
                        or not isinstance(item.get('reason'), str) or not item['reason'].strip()
                        or not isinstance(item.get('filename'), str) for item in skipped)):
                    raise RuntimeError('Screenshot runner captured/skipped result is malformed')
                accounted = captured + [item['filename'] for item in skipped]
                required = {item['filename'] for item in captures if item['required']}
                if (len(accounted) != len(set(accounted)) or set(accounted) != set(expected_filenames)
                    or not required.issubset(captured)):
                    raise RuntimeError('Screenshot runner result does not account for the selected plan')
            missing = [
                name
                for name in captured
                if not (staging_dir / name).is_file() or (staging_dir / name).is_symlink() or (staging_dir / name).stat().st_size == 0
            ]
            if missing:
                raise RuntimeError(
                    f"Screenshot bundle is incomplete: {', '.join(missing)}"
                )
            actual_pngs = {path.name for path in staging_dir.glob('*.png') if path.is_file()}
            if actual_pngs != set(captured):
                raise RuntimeError('Screenshot files differ from runner captured result')
            manifest = {
                "schema_version": str(
                    contract.get("schema_version", "screenshot_bundle.v1")
                ),
                "capture_id": capture_id,
                "run_id": run_id,
                "backtest_id": backtest_id,
                "mosaic": bool(mosaic),
                "created_at": datetime.now().astimezone().isoformat(timespec="seconds"),
                "files": captured,
            }
            if native:
                manifest.update(result_type=result_type, result_materialization=materialization,
                    plan_schema_version=contract['plan_schema_version'], skipped=skipped,
                    captures=[dict(filename=item['filename'], sections=item['sections'],
                        status='captured' if item['filename'] in captured else 'skipped',
                        reason=next((row['reason'] for row in skipped if row['filename'] == item['filename']), None)) for item in captures])
            if (staging_dir / 'manifest.json').exists() or final_dir.exists():
                raise FileExistsError('Screenshot manifest or destination already exists')
            (staging_dir / "manifest.json").write_text(
                json.dumps(manifest, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            staging_dir.rename(final_dir)
        except Exception as exc:
            if staging_dir.exists():
                recovery = self._preserve_screenshot_staging(staging_dir, run_root)
                exc.add_note(f'Screenshot staging recovery: {recovery}')
            raise
        return {
            **manifest,
            "output_dir": str(final_dir),
            "files": [str(final_dir / name) for name in captured],
        }

    @staticmethod
    def _preserve_screenshot_staging(staging_dir: Path, run_root: Path) -> Path:
        source, expected_root = staging_dir.resolve(), run_root.resolve()
        if staging_dir.is_symlink() or source.parent != expected_root or not source.name.startswith('.') or not source.name.endswith('.tmp'):
            raise ValueError('Screenshot staging recovery path is outside the expected root')
        company = Path('C:/Company').resolve()
        if staging_dir.absolute().is_relative_to(company) and not source.is_relative_to(company):
            raise ValueError('Screenshot staging resolves outside Company')
        if source.is_relative_to(company):
            timestamp = datetime.now()
            timestamp = timestamp.replace(microsecond=timestamp.microsecond // 1000 * 1000)
            while True:
                slot = company / '.trash' / timestamp.strftime('%Y%m%d-%H%M%S%f')[:-3]
                try:
                    slot.mkdir(parents=True, exist_ok=False)
                    break
                except FileExistsError:
                    timestamp += timedelta(milliseconds=1)
            destination = slot / source.relative_to(company)
        else:
            # Portable tests/non-Company installations still preserve failures.
            destination = expected_root / ('.failed-' + source.name[1:])
        if destination.exists():
            raise FileExistsError('Screenshot recovery destination already exists')
        destination.parent.mkdir(parents=True, exist_ok=True)
        source.rename(destination)
        return destination

    def local_folder_target_path(self, target: str) -> Path:
        workspace_targets = {
            "configs": "",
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
            parts = shlex.split(editor, posix=os.name != "nt")
            if os.name == "nt":
                parts = [
                    part[1:-1]
                    if len(part) >= 2 and part[0] == part[-1] and part[0] in {'"', "'"}
                    else part
                    for part in parts
                ]
            command = [*parts, str(path)]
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

    def prewarm_metrics_selector(self) -> None:
        try:
            self.metrics_runs()
        except Exception:
            # Startup remains independent of saved results. The HTTP reader
            # will retry validation and preserve the original rejection.
            LOGGER.debug("Metrics selector prewarm did not finish", exc_info=True)

    def metrics_runs(self, *, publish_read_side: bool = False) -> List[Dict[str, Any]]:
        with self.registry.result_packages.read_scope():
            if publish_read_side:
                return self._metrics_runs_scoped(publish_read_side=True)
            return self._metrics_runs_scoped()

    def _metrics_runs_scoped(self, *, publish_read_side: bool = False) -> List[Dict[str, Any]]:
        with self._metrics_selector_lock:
            generations = FileGenerations()
            current = {}
            projected = []
            refreshed = []
            for row in self.registry.list_runs(module="autorunner", selector_generations=generations):
                if (
                    row.get("status") not in {"completed", "partial"}
                    or not str(row.get("config_filename", "")).strip()
                    or self._is_hidden_sample_run(row)
                ):
                    continue
                run_id = row["run_id"]
                cached = self._metrics_selector_entries.get(run_id)
                try:
                    if cached is not None:
                        previous_row, evidence, result = cached
                        if previous_row == row and evidence.matches(generations):
                            current[run_id] = cached
                            projected.append(result)
                            continue
                    evidence = SelectorEvidence.inspect(self, row, generations)
                except OSError:
                    # A filesystem without trustworthy generations is read
                    # through the original validators on every request.
                    evidence = None
                self._metrics_selector_entries.pop(run_id, None)
                result = self._metrics_selector_entry(row)
                if evidence is not None:
                    refreshed.append((run_id, row, evidence, result))
                projected.append(result)
            verified = FileGenerations()
            for run_id, row, evidence, result in refreshed:
                if not evidence.matches(verified):
                    raise ResultPackageError("artifact_changed", run_id)
                current[run_id] = (row, evidence, result)
            self._metrics_selector_entries = current
            if publish_read_side:
                self._publish_metrics_read_side(current, generations)
            return self._metrics_runs_with_history(copy.deepcopy(projected))

    def _publish_metrics_read_side(self, entries: dict, before: FileGenerations) -> None:
        after = FileGenerations()
        for run_id, (row, selector, result) in entries.items():
            paths = set(selector.plan.paths)
            paths.update(selector.snapshot / name for name in (
                "cash_ledger_validation.json", "backtest_result_index.json",
            ))
            evidence = ReadEvidence.capture(self.repo_root, paths, before)
            if evidence is not None and current_registry_row(self, row):
                evidence.publish(after, "metrics", run_id, result)

    def _metrics_selector_entry(self, row: Dict[str, Any]) -> Dict[str, Any]:
        run_id = row["run_id"]
        projected = self._cash_ledger_run_projection(row)
        candidates = []
        if projected is None:
            header = self._metrics_navigation_catalog(run_id)
            # The manifest name is not part of the dropdown contract. The
            # catalog above still authenticates its canonical inputs.
            projected = self._metrics_selector_run(row, strategy_summary=header["strategy_summary"], manifest={"artifacts": []})
            candidates = header["candidates"]
        else:
            # Older cash ledger-only runs may have no committed package. If
            # one was published, never cache a row over damaged signed inputs.
            authorities = self._artifact_manifest_if_published(
                run_id, artifact_types=frozenset({"canonical_result_bundle_json", "engine_request_collection.v2"}),
            )
            for record in (authorities or {}).get("artifacts", []):
                self.registry.result_packages.read_verified_json_bytes(run_id, Path(record["path"]))
        result = {
            key: projected[key]
            for key in (
                "run_id", "created_at", "completed_at", "status", "display_label",
                "config_filename", "result_type", "candidate_id", "performance_claims",
                "metrics_status", "strategy_display_label",
            )
            if key in projected
        }
        summary = projected.get("strategy_summary") or {}
        result["strategy_summary"] = {
            key: summary[key]
            for key in (
                "display_label", "asset_label", "strategy_profile_id", "workflow_id",
                "workflow_label", "parameter_domains", "start_date", "end_date",
            )
            if key in summary
        }
        if projected.get("result_type") == "cash_ledger_only":
            result["candidate_count"] = 1
            result["single_candidate_parameters"] = {}
            result["strategy_summary"].setdefault(
                "display_label", projected.get("strategy_display_label") or projected["display_label"],
            )
        else:
            result["candidate_count"] = len(candidates)
            if len(candidates) == 1:
                result["single_candidate_parameters"] = candidates[0]["parameters"]
        identity = load_strategy_series_identity(self.registry, run_id)
        result.update(series_id=identity.series_id, series_status=identity.status)
        return result

    def _metrics_runs_with_history(self, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for row in rows:
            if "series_id" not in row:
                identity = load_strategy_series_identity(self.registry, str(row.get("run_id", "")))
                row = {**row, "series_id": identity.series_id, "series_status": identity.status}
            grouped.setdefault(row["series_id"], []).append(row)
        output = []
        for group in grouped.values():
            latest = max(group, key=lambda item: (str(item.get("created_at", "")), str(item.get("run_id", ""))))
            output.extend({**item, "history_count": len(group), "is_latest": item["run_id"] == latest["run_id"]} for item in group)
        output.sort(key=lambda item: str(item.get("created_at", "")), reverse=True)
        return output

    def _cash_ledger_run_projection(
        self, row: Dict[str, Any]
    ) -> Dict[str, Any] | None:
        run_id = str(row.get("run_id") or "")
        snapshot = self.registry.resolve_run_paths(run_id)["snapshot_dir"]
        validation_path = snapshot / "cash_ledger_validation.json"
        index_path = snapshot / "backtest_result_index.json"
        if not validation_path.is_file() or not index_path.is_file():
            return None
        validation = AppPayloadService._load_json(validation_path, {})
        index = AppPayloadService._load_json(index_path, {})
        if not (
            isinstance(validation, dict)
            and validation.get("schema_version") == "cash_ledger_validation.v1"
            and validation.get("status") == "valid"
            and validation.get("performance_claims") is False
            and isinstance(index, dict)
        ):
            return None
        candidate_id = str(validation.get("candidate_id") or "")
        candidate = next(
            (
                item
                for item in index.get("backtests", [])
                if isinstance(item, dict)
                and item.get("result_type") == "cash_ledger_only"
                and item.get("performance_claims") is False
                and str(item.get("backtest_id") or "") == candidate_id
            ),
            None,
        )
        if not candidate_id or candidate is None:
            return None
        saved_header = self._current_metrics_header(row, allow_runtime_projection=True)
        payload = (self._decorate_run(row, strategy_summary=saved_header[0], manifest=saved_header[1])
            if saved_header is not None else self._decorate_run(row, selector_only=True))
        payload.update(
            {
                "result_type": "cash_ledger_only",
                "candidate_id": candidate_id,
                "performance_claims": False,
                "metrics_status": validation.get("metrics_status")
                or {"status": "unavailable", "reason": "cash_ledger_only_no_performance"},
                "strategy_display_label": candidate.get("strategy_display_label")
                or candidate_id,
            }
        )
        return payload

    def _current_metrics_run_projection(
        self, row: Dict[str, Any]
    ) -> Dict[str, Any] | None:
        """Build a selector row from one validated overview header and manifest."""
        saved_header = self._current_metrics_header(row)
        if saved_header is None:
            return None
        return self._metrics_selector_run(row, strategy_summary=saved_header[0], manifest=saved_header[1])

    def _current_metrics_header(self, row: Dict[str, Any], *, allow_runtime_projection: bool = False):
        """Reuse published display facts; selector reads must not rebuild calendars."""
        run_id = str(row.get("run_id", ""))
        if not run_id:
            return None
        with registry_scope(self.registry, run_id, "metrics"):
            manifest = self._artifact_manifest_if_published(
                run_id, artifact_types=_SELECTOR_ARTIFACT_TYPES,
                artifact_filenames=frozenset({"metrics_overview_payload.json"}),
            )
            if manifest is None:
                return None
            path = self._verified_artifact_named_from_manifest(
                run_id, manifest, "metrics_overview_payload.json"
            )
            if path is None:
                if not allow_runtime_projection:
                    return None
                # Existing control-plane projection: use the same run/schema reader
                # as metrics.load(), without materializing rows or normalizing CONFIG.
                path = self.registry.resolve_run_paths(run_id)["chart_payload_dir"] / "metrics_overview_payload.json"
                if not path.is_file():
                    return None
            index = AppPayloadService._load_json(path, {})
            if (index.get("schema_version") != "metrics_overview_index.v1"
                or index.get("contract_id") != "lo2cin4bt.metrics_overview_index.v1"
                or index.get("run_id") != run_id):
                return None
            header = self.metrics_contract_payload.shared_series.materialize_metrics_overview_header(
                run_id, index
            )
        strategy_summary = header.get("strategy_summary")
        annualization = header.get("annualization")
        if not self._metrics_header_is_current(strategy_summary, annualization):
            return None
        return strategy_summary, manifest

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

    def wfa_runs(self, *, publish_read_side: bool = False) -> List[Dict[str, Any]]:
        before, after = FileGenerations(), FileGenerations()
        rows = []
        for row in self.registry.list_runs(module=VALIDATION_WORKFLOW_CANONICAL):
            if row.get("status") not in {"completed", "partial", "failed"}:
                continue
            run_id = str(row.get("run_id", ""))
            evidence = decoration_evidence(self, run_id, before) if publish_read_side else None
            entry = (
                self._decorate_run(row)
                if self._has_renderable_wfa(run_id) and self._has_current_time_context(run_id)
                else None
            )
            if evidence is not None and current_registry_row(self, row):
                evidence.publish(after, "wfa", run_id, entry)
            if entry is not None:
                rows.append(entry)
        return rows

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


    def _stat_run_entry(self, row: Dict[str, Any], *, publish_read_side: bool) -> Dict[str, Any] | None:
        run_id = str(row.get("run_id", ""))
        paths = self.registry.resolve_run_paths(run_id)
        summary = paths["snapshot_dir"] / "statanalyser_summary.json"
        evidence = None
        if publish_read_side:
            before = FileGenerations()
            decorations = decoration_evidence(self, run_id, before)
            if decorations is not None:
                try:
                    package = self.registry.result_packages.load_committed(run_id)
                    sources = {
                        paths["app_root"] / record["relative_path"]
                        for record in package["artifacts"]
                        if record["artifact_type"] == "statanalyser_summary_json"
                    }
                    evidence = ReadEvidence.capture(
                        self.repo_root, {*decorations.paths, summary, *sources}, before,
                    )
                except (OSError, ValueError):
                    pass
        entry = (
            self._decorate_run(row)
            if self._has_artifact_type(run_id, "statanalyser_summary_json") or summary.exists()
            else None
        )
        if evidence is not None and current_registry_row(self, row):
            evidence.publish(FileGenerations(), "stat", run_id, entry)
        return entry

    def stat_runs(self, *, publish_read_side: bool = False) -> List[Dict[str, Any]]:
        output = []
        for row in self.registry.list_runs(module="statanalyser"):
            if row.get("status") in {"completed", "partial"}:
                entry = self._stat_run_entry(row, publish_read_side=publish_read_side)
                if entry is not None:
                    output.append(entry)
        return output

    def metrics_overview(self, run_id: str, *, projection: str = "full") -> Dict[str, Any]:
        if projection == "header":
            return self._metrics_navigation_header(run_id)
        if projection != "full":
            raise ValueError("invalid metrics overview projection")
        return self._cash_scoped_metrics_overview(run_id)

    def _metrics_portfolio_navigation_catalog(self, run_id: str) -> Dict[str, Any]:
        _, portfolio = self.payloads._load_portfolio_matrix_summary(run_id)
        if not portfolio:
            raise ValueError("navigation portfolio summary is unavailable")
        portfolio = self.payloads._verified_matrix_metadata(run_id, portfolio)
        rows = portfolio.get("rows", [])
        if not rows or any(row.get("result_type") != "portfolio" for row in rows):
            raise ValueError("navigation portfolio result identity is invalid")
        strategy = self.payloads._portfolio_strategy_summary(run_id, portfolio)
        source = self.payloads._source_strategy_config(run_id)
        platform = source.get("platform", {}) if isinstance(source, dict) else {}
        if isinstance(platform, dict) and platform.get("display_label"):
            strategy["display_label"] = platform["display_label"]
        return {"strategy_summary": strategy, "candidates": [
            {"backtest_id": row["backtest_id"], "parameters": copy.deepcopy(row.get("semantic_combo", {}))}
            for row in rows
        ]}

    def _metrics_navigation_catalog(self, run_id: str) -> Dict[str, Any]:
        """Read verified saved navigation facts only, not financial or runnable validation.

        Each request reads current committed bytes and checks package, candidate,
        request and native evidence identities. This projection never feeds the
        selected-run header, execution, financial validation or FULL analytics.
        """
        from backtester.EngineRequest_backtester import engine_request_hash

        package = self.registry.result_packages
        with package.read_scope():
            manifest = self._artifact_manifest_if_published(run_id, artifact_types=frozenset({"canonical_result_bundle_json", "engine_request_collection.v2"}))
            if manifest is None or manifest.get("run_id") != run_id:
                raise FileNotFoundError("committed navigation authority is unavailable")
            if not any(row.get("artifact_type") == "canonical_result_bundle_json" for row in manifest.get("artifacts", [])):
                return self._metrics_portfolio_navigation_catalog(run_id)
            def read_one(kind: str, *, required: bool = True):
                rows = [row for row in manifest.get("artifacts", []) if row.get("artifact_type") == kind]
                if len(rows) != 1:
                    if not rows and not required:
                        return None
                    raise ValueError("navigation artifact identity is missing or ambiguous")
                _, raw = package.read_verified_json_bytes(run_id, Path(rows[0]["path"]))
                return json.loads(raw)
            canonical = read_one("canonical_result_bundle_json")
            if isinstance(canonical, dict) and canonical.get("artifact_type") == "multi_asset_portfolio_matrix_bundle":
                return self._metrics_portfolio_navigation_catalog(run_id)
            requests = read_one("engine_request_collection.v2", required=False)
            candidates = canonical.get("candidates") if isinstance(canonical, dict) else None
            validation = canonical.get("validation", {}) if isinstance(canonical, dict) else {}
            if (not isinstance(canonical, dict) or canonical.get("schema_version") != "canonical_result_bundle.v1"
                or canonical.get("contract_id") != "lo2cin4bt.canonical_result_bundle.v1"
                or not isinstance(canonical.get("run_id"), str) or not canonical["run_id"]
                or not isinstance(candidates, list) or not candidates or canonical.get("candidate_count") != len(candidates)
                or not isinstance(validation, dict) or validation.get("status") != "valid"
                or validation.get("validated_candidates") != len(candidates)
                or (requests is not None and (not isinstance(requests, list) or len(requests) != len(candidates)))):
                raise ValueError("navigation candidate authority is invalid")
            committed = package.load_committed(run_id)
            if committed.get("run_id") != run_id:
                raise ValueError("navigation package identity differs")
            committed_ids = {row.get("candidate_id") for row in committed.get("candidates", [])}
            perpetual = canonical.get("artifact_type") == "perpetual_backtest_bundle"
            if canonical.get("artifact_type") not in {"perpetual_backtest_bundle", "cash_spot_bundle"}:
                raise ValueError("navigation result authority is unsupported")
            by_id, by_strategy = {}, {}
            for request in requests or []:
                if (not isinstance(request, dict) or request.get("schema_version") != "engine_request.v2"
                    or request.get("contract_id") != "lo2cin4bt.engine_request.v2"
                    or not isinstance(request.get("strategy"), dict) or not isinstance(request.get("workflow"), dict)
                    or not isinstance(request.get("data_requirements"), dict)
                    or not isinstance(request.get("request_id"), str) or not request["request_id"]
                    or request.get("request_hash") != engine_request_hash(request)):
                    raise ValueError("navigation request identity is invalid")
                request_id, strategy_id = request["request_id"], request["strategy"].get("strategy_id")
                if request_id in by_id or not isinstance(strategy_id, str) or not strategy_id or strategy_id in by_strategy:
                    raise ValueError("duplicate navigation request")
                by_id[request_id], by_strategy[strategy_id] = request, request
            navigation, seen, facts = [], set(), []
            for candidate in candidates:
                if not isinstance(candidate, dict):
                    raise ValueError("navigation candidate is invalid")
                candidate_id = candidate.get("strategy_id")
                if not isinstance(candidate_id, str) or not candidate_id or candidate_id in seen or candidate_id not in committed_ids:
                    raise ValueError("navigation candidate identity differs")
                seen.add(candidate_id)
                report = candidate.get("run_validation", {}).get("result_validation", {})
                if (not isinstance(report, dict) or report.get("status") != "valid" or not report.get("result_hash")
                    or report.get("result_hash") not in canonical.get("result_hashes", [])):
                    raise ValueError("navigation native result identity differs")
                request = by_strategy.get(candidate_id) if perpetual else by_id.get(candidate.get("request_id"))
                config = candidate.get("config")
                if requests is None:
                    if (perpetual or len(candidates) != 1 or not isinstance(config, dict)
                        or config.get("platform", {}).get("workflow_id") != "single_backtest" or config.get("parameter_domains") != {}):
                        raise ValueError("navigation request collection is unavailable")
                    params = {}
                else:
                    if (request is None or request["strategy"].get("strategy_id") != candidate_id
                        or (not perpetual and request.get("request_hash") != candidate.get("request_hash"))):
                        raise ValueError("navigation candidate/request identity differs")
                    params = request["workflow"].get("resolved_parameters")
                    if not isinstance(params, dict):
                        raise ValueError("navigation parameters are unavailable")
                if perpetual:
                    checks = report.get("checks", [])
                    identity = [x for x in checks if isinstance(x, dict) and x.get("check_id") == "canonical_request_source_identity"] if isinstance(checks, list) else []
                    if (candidate.get("run_validation", {}).get("accounting_backend") != "rust_perpetual_account"
                        or len(identity) != 1 or identity[0].get("status") != "passed"):
                        raise ValueError("perpetual navigation identity is invalid")
                    data = request["data_requirements"]
                    facts.append({"asset_label": ", ".join(data.get("symbols", [])), "strategy_profile_id": request["strategy"].get("strategy_profile_id"),
                                  "parameter_domains": request["workflow"].get("parameter_domains", {}),
                                  "start_date": data.get("start_date"), "end_date": data.get("end_date")})
                else:
                    if not isinstance(config, dict) or not candidate.get("source_bundle_id") or not candidate.get("source_content_hash"):
                        raise ValueError("cash navigation source identity is unavailable")
                    if request is not None:
                        reuse = request["data_requirements"].get("provider_config", {}).get("sealed_bundle_reuse")
                        if isinstance(reuse, dict) and ((reuse.get("bundle_id") and reuse["bundle_id"] != candidate["source_bundle_id"])
                            or (reuse.get("content_hash") and reuse["content_hash"] != candidate["source_content_hash"])):
                            raise ValueError("cash navigation source identity differs")
                    data, platform, universe = config.get("data", {}), config.get("platform", {}), config.get("universe", {})
                    facts.append({"display_label": platform.get("display_label"), "asset_label": ", ".join(universe.get("symbols", [])),
                                  "strategy_profile_id": platform.get("strategy_profile_id"), "parameter_domains": config.get("parameter_domains", {}),
                                  "start_date": data.get("start_date"), "end_date": data.get("end_date")})
                navigation.append({"backtest_id": candidate_id, "parameters": copy.deepcopy(params)})
            if seen != committed_ids or (requests is not None and len(by_id) != len(seen)):
                raise ValueError("navigation request identity differs")
            common = {key: value for key, value in facts[0].items() if all(item.get(key) == value for item in facts)}
            return {"strategy_summary": common, "candidates": navigation}

    def _metrics_portfolio_navigation_header(self, run_id: str) -> Dict[str, Any]:
        catalog = self._metrics_portfolio_navigation_catalog(run_id)
        summary = catalog["strategy_summary"]
        return {"projection": "header", "analytics_complete": False, "run_id": run_id,
                "native_run_id": run_id, "parameter_source": "portfolio_matrix_summary",
                "display_label_source": "saved_portfolio_config", "strategy_summary": summary,
                "time_context": summary.get("time_context"), "annualization": None,
                "annualization_status": "unavailable", "candidates": catalog["candidates"]}

    def _metrics_navigation_header(self, run_id: str) -> Dict[str, Any]:
        """Project navigation facts from the committed canonical and requests."""
        from backtester.EngineRequest_backtester import validate_engine_request, strategy_run_from_engine_request

        package = self.registry.result_packages
        with package.read_scope():
            manifest = self._artifact_manifest_if_published(
                run_id, artifact_types=frozenset({"canonical_result_bundle_json", "engine_request_collection.v2"})
            )
            if manifest is None or manifest.get("run_id") != run_id:
                raise FileNotFoundError("committed navigation authority is unavailable")
            if not any(row.get("artifact_type") == "canonical_result_bundle_json" for row in manifest.get("artifacts", [])):
                return self._metrics_portfolio_navigation_header(run_id)
            def one_path(artifact_type: str) -> Path:
                records = [a for a in manifest.get("artifacts", []) if a.get("artifact_type") == artifact_type]
                if len(records) != 1:
                    raise FileNotFoundError("committed navigation authority is unavailable")
                return Path(records[0]["path"])

            _, canonical_bytes = package.read_verified_json_bytes(run_id, one_path("canonical_result_bundle_json"))
            canonical = json.loads(canonical_bytes)
            if isinstance(canonical, dict) and canonical.get("artifact_type") == "multi_asset_portfolio_matrix_bundle":
                return self._metrics_portfolio_navigation_header(run_id)
            request_records = [a for a in manifest.get("artifacts", []) if a.get("artifact_type") == "engine_request_collection.v2"]
            if len(request_records) > 1:
                raise ValueError("navigation request collection is ambiguous")
            requests = None
            if request_records:
                _, request_bytes = package.read_verified_json_bytes(run_id, one_path("engine_request_collection.v2"))
                requests = json.loads(request_bytes)
            candidates = canonical.get("candidates") if isinstance(canonical, dict) else None
            if (not isinstance(canonical, dict) or not isinstance(canonical.get("run_id"), str) or not canonical.get("run_id")
                or canonical.get("schema_version") != "canonical_result_bundle.v1"
                or canonical.get("contract_id") != "lo2cin4bt.canonical_result_bundle.v1"
                or canonical.get("validation", {}).get("status") != "valid"
                or not isinstance(candidates, list) or not candidates
                or canonical.get("candidate_count") != len(candidates)
                or canonical.get("validation", {}).get("validated_candidates") != len(candidates)
                or (requests is not None and (not isinstance(requests, list) or len(requests) != len(candidates)))):
                raise ValueError("navigation candidate authority is invalid")
            committed = package.load_committed(run_id)
            if committed.get("run_id") != run_id:
                raise ValueError("navigation package identity differs")
            committed_ids = {item.get("candidate_id") for item in committed.get("candidates", [])}
            perpetual = canonical.get("artifact_type") == "perpetual_backtest_bundle"
            if perpetual and requests is None:
                raise FileNotFoundError("committed perpetual navigation requests are unavailable")
            by_id = {}
            by_strategy = {}
            for request in requests or []:
                if not isinstance(request, dict):
                    raise ValueError("navigation request is invalid")
                validate_engine_request(request)
                request_id = request["request_id"]
                if request_id in by_id:
                    raise ValueError("duplicate navigation request")
                by_id[request_id] = request
                strategy_id = request.get("strategy", {}).get("strategy_id")
                if not isinstance(strategy_id, str) or not strategy_id or strategy_id in by_strategy:
                    raise ValueError("duplicate navigation request strategy")
                by_strategy[strategy_id] = request
            navigation = []
            seen = set()
            summaries = []
            def navigation_summary(config: Dict[str, Any]) -> Dict[str, Any]:
                summary = self.payloads._apply_normalized_strategy_summary({}, config)
                data = config.get("data", {})
                if isinstance(data, dict):
                    dates = [data.get("start_date"), data.get("end_date")]
                    if all(isinstance(value, str) and value for value in dates):
                        summary["period_label"] = " – ".join(dates)
                return summary
            for candidate in candidates:
                if not isinstance(candidate, dict):
                    raise ValueError("navigation candidate is invalid")
                candidate_id = candidate.get("strategy_id")
                request_id = candidate.get("request_id")
                request = by_strategy.get(candidate_id) if perpetual else by_id.get(request_id)
                config = candidate.get("config")
                if (not isinstance(candidate_id, str) or not candidate_id or candidate_id in seen
                    or candidate_id not in committed_ids or (not perpetual and not isinstance(config, dict))):
                    raise ValueError("navigation candidate/request identity differs")
                seen.add(candidate_id)
                if requests is None:
                    if (len(candidates) != 1 or config.get("platform", {}).get("workflow_id") != "single_backtest"
                        or config.get("parameter_domains") != {}):
                        raise FileNotFoundError("committed navigation request collection is unavailable")
                    params = {}
                else:
                    if (request is None or request.get("strategy", {}).get("strategy_id") != candidate_id
                        or (not perpetual and request.get("request_hash") != candidate.get("request_hash"))):
                        raise ValueError("navigation candidate/request identity differs")
                    if perpetual:
                        validation = candidate.get("run_validation", {})
                        report = validation.get("result_validation", {})
                        checks = report.get("checks", [])
                        identity = [check for check in checks if isinstance(check, dict) and check.get("check_id") == "canonical_request_source_identity"] if isinstance(checks, list) else []
                        if (validation.get("status") != "valid" or validation.get("accounting_backend") != "rust_perpetual_account"
                            or report.get("status") != "valid" or not report.get("result_hash")
                            or report.get("result_hash") not in canonical.get("result_hashes", [])
                            or len(identity) != 1 or identity[0].get("status") != "passed"):
                            raise ValueError("perpetual navigation validation is invalid")
                        config = strategy_run_from_engine_request(request)
                        decision = request["strategy"]["decision_plan"]
                        for key in ("computed_fields", "signals", "selection", "allocation", "rebalance"):
                            config[key] = copy.deepcopy(decision.get(key, [] if key == "computed_fields" else {}))
                        config["fill_model"] = copy.deepcopy(request["simulation"].get("fill_model", {}))
                        summaries.append(navigation_summary(config))
                    params = request.get("workflow", {}).get("resolved_parameters")
                if not isinstance(params, dict):
                    raise ValueError("navigation parameters are unavailable")
                navigation.append({"backtest_id": candidate_id, "parameters": copy.deepcopy(params)})
            if seen != committed_ids or (requests is not None and len(seen) != len(by_id)):
                raise ValueError("navigation request identity differs")
            unavailable_fields = []
            if perpetual:
                summary = dict(summaries[0])
                unavailable_fields = sorted(key for key in set().union(*(item.keys() for item in summaries))
                                            if any(key not in item or item[key] != summaries[0].get(key) for item in summaries))
                for key in unavailable_fields:
                    summary.pop(key, None)
            else:
                summary = navigation_summary(candidates[0]["config"])
            # A saved registry label is a user-facing alias, not evidence for
            # candidate, source, execution or financial identity.
            registry_path = self.registry.resolve_run_paths(run_id)["run_registry"]
            saved = self.registry._read_json(registry_path, {})
            alias = saved.get("display_label") if isinstance(saved, dict) and saved.get("run_id") == run_id else None
            if isinstance(alias, str) and alias.strip():
                summary["display_label"] = alias.strip()
            elif summary.get("asset_label"):
                summary["display_label"] = str(summary["asset_label"])
            return {"projection": "header", "analytics_complete": False, "run_id": run_id,
                    "native_run_id": canonical["run_id"], "parameter_source": "request_collection" if requests is not None else "fixed_config",
                    "display_label_source": "run_registry_alias" if isinstance(alias, str) and alias.strip() else "verified_asset_fallback" if summary.get("asset_label") else "unavailable",
                    "unavailable_summary_fields": unavailable_fields,
                    "strategy_summary": summary, "time_context": summary.get("time_context"),
                    "annualization": None, "annualization_status": "unavailable",
                    "candidates": navigation}

    def _cash_scoped_metrics_overview(
        self, run_id: str, *, candidate_id: str | None = None,
        candidate_ids: list[str] | None = None, cash=None
    ) -> Dict[str, Any]:
        snapshot = self.registry.resolve_run_paths(run_id)["snapshot_dir"]
        canonical_path = snapshot / "canonical_result_bundle.json"
        canonical = AppPayloadService._load_json(canonical_path, {})
        if canonical.get("artifact_type") == "cash_spot_bundle":
            package = self.registry.result_packages
            package.verify_artifact_path(run_id, canonical_path)
            candidates = canonical.get("candidates") or []
            if not candidates or canonical.get("validation", {}).get("status") != "valid":
                raise ValueError("cash performance canonical authority is invalid")
            payload = self._metrics_overview_api_projection(
                self.metrics_contract_payload.load(run_id)
            )
            projections = {}
            if candidate_id is not None and candidate_ids is not None:
                raise ValueError("cash candidate selectors are mutually exclusive")
            if candidate_id is not None or candidate_ids is not None:
                requested = [candidate_id] if candidate_id is not None else candidate_ids
                if any(not isinstance(item, str) or not item for item in requested) or len(set(requested)) != len(requested):
                    raise ValueError("cash requested candidate identity is invalid or duplicate")
                candidates = [native for native in candidates if native.get("strategy_id") in requested]
                found = [native.get("strategy_id") for native in candidates]
                if len(found) != len(requested) or set(found) != set(requested):
                    raise ValueError("cash native candidate identity is ambiguous or missing")
            for native in candidates:
                selected_cash = cash if candidate_id is not None and cash is not None else self._cash_ledger_projection(run_id, native["strategy_id"])
                if selected_cash is None:
                    raise ValueError("cash native candidate validation is missing")
                candidate = selected_cash["candidate"]
                metadata = {}
                curve = Path(native["table_paths"]["equity_curve"])
                performance_path = curve.parent / "cash_performance.v1.json"
                package.verify_artifact_path(run_id, performance_path)
                package.verify_artifact_path(run_id, curve)
                performance = AppPayloadService._load_json(performance_path, {})
                report = native["run_validation"]["result_validation"]
                if (
                    performance.get("schema_version") != "cash_performance.v1"
                    or native.get("strategy_id") != candidate.get("backtest_id")
                    or performance.get("candidate_id") != native.get("strategy_id")
                    or performance.get("request_hash") != native.get("request_hash")
                    or performance.get("source_bundle_id") != native.get("source_bundle_id")
                    or performance.get("source_content_hash")
                    != native.get("source_content_hash")
                    or performance.get("source_content_hash")
                    != selected_cash["validation"].get("source_content_hash")
                    or report.get("status") != "valid"
                    or performance.get("result_hash") != report.get("result_hash")
                    or report.get("result_hash") not in canonical.get("result_hashes", [])
                    or package.require_artifact_path(run_id, curve)["content_hash"]
                    != "sha256:" + performance["equity_curve"]["sha256"]
                ):
                    raise ValueError(
                        "cash performance native/source/result identity differs"
                    )
                metadata.update(
                    currency=performance['currency'], money_scale=performance['money_scale'],
                    performance_source_hash=package.require_artifact_path(run_id, performance_path)['content_hash'],
                    curve_source_hash=package.require_artifact_path(run_id, curve)['content_hash'],
                    curve_row_count=performance['equity_curve']['row_count'],
                    account_scope=performance.get("account_scope", "single_instrument"),
                    instrument_policies=performance.get("instrument_policies"),
                    holdings=performance.get("holdings"),
                    stock_margin=performance.get("stock_margin"),
                    stock_margin_policy=performance.get("stock_margin_policy"),
                    account_model=performance.get("account_model"),
                    asset_contribution_rows=performance.get("asset_contribution_rows"),
                    asset_contribution_summary=performance.get("asset_contribution_summary"),
                    attribution_source=performance.get("attribution_source"),
                    rebalance_audit=performance.get("rebalance_audit"),
                    execution_timing=performance.get("execution_timing"),
                    timing_assumption=performance.get("timing_assumption"),
                    dividend_reinvestment=performance.get("dividend_reinvestment"),
                    result_type="cash_spot",
                    native_result_hash=performance["result_hash"],
                    request_hash=performance["request_hash"],
                    source_bundle_id=performance["source_bundle_id"],
                    source_content_hash=performance["source_content_hash"],
                    corporate_actions=performance.get(
                        "corporate_actions", {"status": "unspecified_legacy_result"}
                    ),
                    decision_price_basis=performance.get("decision_price_basis"),
                    execution_price_basis=performance.get("execution_price_basis"),
                    dividends=performance.get("dividends"),
                    splits=performance.get("splits"),
                    settlement_policy=performance.get("settlement_policy"),
                    settlement_provenance=performance.get("settlement_provenance"),
                    corporate_action_knowledge=performance.get(
                        "corporate_action_knowledge"
                    ),
                    dividend_withholding_tax=performance.get("dividend_withholding_tax"),
                    metrics_status={
                        "status": "available",
                        "source": "rust_cash_nav_performance.v1",
                    },
                )
                projections[native["strategy_id"]] = metadata
            payload.update(result_type="cash_spot", candidate_metadata=projections)
            if len(projections) == 1:
                payload.update(next(iter(projections.values())))
            if canonical.get("execution_counts"):
                payload["execution_counts"] = canonical["execution_counts"]
            return payload
        if candidate_id is None and candidate_ids is None:
            cash_ledger = self._cash_ledger_projection(run_id)
            if cash_ledger is not None:
                candidate = cash_ledger["candidate"]
                validation = cash_ledger["validation"]
                backtest_id = str(candidate.get("backtest_id") or "")
                return {
                    "schema_version": "cash_ledger_overview.v1",
                    "contract_id": "lo2cin4bt.cash-ledger-only-overview.v1",
                    "run_id": run_id,
                    "result_type": "cash_ledger_only",
                    "performance_claims": False,
                    "metrics_status": validation.get("metrics_status")
                    or {
                        "status": "unavailable",
                        "reason": "cash_ledger_only_no_performance",
                    },
                    "rows": [
                        {
                            "backtest_id": backtest_id,
                            "strategy_id": candidate.get("strategy_id") or backtest_id,
                            "strategy_display_label": candidate.get(
                                "strategy_display_label"
                            )
                            or backtest_id,
                            "result_type": "cash_ledger_only",
                            "performance_claims": False,
                        }
                    ],
                }
        return self._metrics_overview_api_projection(
            self.metrics_contract_payload.load(run_id)
        )

    def _cash_policy_detail_metadata(
        self, run_id: str, candidate_id: str | None = None, *, overview=None
    ) -> Dict[str, Any]:
        """Reuse the verified native performance reader for bounded cash metadata."""
        overview = self.metrics_overview(run_id) if overview is None else overview
        if candidate_id is not None:
            overview = overview.get("candidate_metadata", {}).get(candidate_id, overview)
        if not overview.get("native_result_hash"):
            return {}
        keys = (
            "native_result_hash",
            "request_hash",
            "source_content_hash",
            "source_bundle_id",
            "decision_price_basis",
            "execution_price_basis",
            "dividends",
            "splits",
            "settlement_policy",
            "settlement_provenance",
            "corporate_action_knowledge",
            "dividend_withholding_tax",
            "corporate_actions",
        )
        metadata = {key: overview[key] for key in keys}
        for key in ("account_scope", "instrument_policies", "holdings", "rebalance_audit", "execution_timing", "timing_assumption", "asset_contribution_rows", "asset_contribution_summary", "attribution_source", "dividend_reinvestment", "stock_margin", "stock_margin_policy", "account_model"):
            if key in overview:
                metadata[key] = overview[key]
        return metadata

    def _cash_ledger_projection(
        self, run_id: str, candidate_id: str | None = None
    ) -> Dict[str, Any] | None:
        snapshot = self.registry.resolve_run_paths(run_id)["snapshot_dir"]
        index_path = snapshot / "backtest_result_index.json"
        if not index_path.is_file():
            return None
        index = AppPayloadService._load_json(index_path, {})
        matrix = AppPayloadService._load_json(snapshot / "cash_matrix_validation.json", {})
        if matrix.get("schema_version") == "cash_matrix_validation.v1":
            entries = matrix.get("candidates") or {}
            if candidate_id is None:
                if len(entries) != 1:
                    return None
                candidate_id = next(iter(entries))
            validation = entries.get(candidate_id, {}).get("ledger", {})
            if matrix.get("status") != "valid":
                return None
        else:
            validation = AppPayloadService._load_json(
                snapshot / "cash_ledger_validation.json", {}
            )
        if not (
            validation.get("schema_version") == "cash_ledger_validation.v1"
            and validation.get("status") == "valid"
            and validation.get("performance_claims") is False
        ):
            return None
        validated_id = str(validation.get("candidate_id") or "")
        if candidate_id is not None and validated_id != candidate_id:
            return None
        candidate_id = validated_id
        candidate = next(
            (
                item
                for item in index.get("backtests", [])
                if isinstance(item, dict)
                and item.get("result_type") == "cash_ledger_only"
                and item.get("performance_claims") is False
                and str(item.get("backtest_id") or "") == candidate_id
            ),
            None,
        )
        if candidate is None:
            return None
        return {"validation": validation, "candidate": candidate}

    def _cash_verified_performance_link(self, run_id, candidate_id, cash):
        """Link a separately verified report; never promote ledger performance claims."""
        def unavailable(reason, status='unavailable'):
            return {}, dict(schema_version='cash_performance_link.v1', available=False,
                run_id=run_id, candidate_id=candidate_id, status=status, reason=reason)
        snapshot=self.registry.resolve_run_paths(run_id)['snapshot_dir']
        canonical=AppPayloadService._load_json(snapshot/'canonical_result_bundle.json', {})
        if canonical.get('artifact_type')!='cash_spot_bundle':
            return unavailable('formal_cash_performance_not_generated')
        try:
            overview=self._cash_scoped_metrics_overview(run_id, candidate_id=candidate_id, cash=cash)
            metadata=overview['candidate_metadata'][candidate_id]
            selected=[r for r in overview['rows'] if r.get('backtest_id')==candidate_id]
            valuation=cash['candidate']['cash_valuation']
            fields=('request_hash','source_bundle_id','source_content_hash','currency')
            if (overview.get('run_id')!=run_id or overview.get('result_type')!='cash_spot'
                or len(selected)!=1 or metadata.get('result_type')!='cash_spot'
                or cash['validation'].get('run_id')!=run_id or cash['validation'].get('candidate_id')!=candidate_id
                or valuation.get('candidate_id')!=candidate_id
                or any(metadata.get(k)!=valuation.get(k) for k in fields)
                or any(metadata.get(k)!=cash['validation'].get(k) for k in ('source_bundle_id','source_content_hash'))
                or metadata.get('native_result_hash') not in overview.get('source_hashes', [])
                or any(not re.fullmatch('[a-f0-9]{64}',str(metadata.get(k,''))) for k in ('native_result_hash','request_hash','source_content_hash'))
                or any(not re.fullmatch('sha256:[a-f0-9]{64}',str(metadata.get(k,''))) for k in ('performance_source_hash','curve_source_hash'))
                or type(metadata.get('money_scale')) is not int or not 0<=metadata['money_scale']<=18
                or type(metadata.get('curve_row_count')) is not int or metadata['curve_row_count']<1):
                raise ValueError('cash formal report/ledger identity differs')
            keys=('total_return','cagr','sharpe','sortino','max_drawdown','calmar','annualized_std','std')
            if any(k not in selected[0] or selected[0][k] is not None and
                   (type(selected[0][k]) not in (int,float) or not math.isfinite(selected[0][k])) for k in keys):
                raise ValueError('cash formal metric shape differs')
            link=dict(schema_version='cash_performance_link.v1',available=True,status='verified',reason=None,
                run_id=run_id,candidate_id=candidate_id,result_type='cash_spot',metric_keys=list(keys),
                **{k:metadata[k] for k in ('native_result_hash','request_hash','source_bundle_id','source_content_hash',
                    'currency','money_scale','performance_source_hash','curve_source_hash','curve_row_count')})
            return self._cash_policy_detail_metadata(run_id,candidate_id,overview=overview),link
        except (ValueError, KeyError, TypeError, OSError, ResultPackageError):
            return unavailable('formal_cash_performance_contract_invalid','error')

    def _cash_selected_strategy_summary(self, run_id: str, candidate_id: str, cash: Dict[str, Any]) -> Dict[str, Any]:
        """Overlay only the unique verified candidate config; preserve legacy no-canonical runs."""
        package = self.registry.result_packages
        with package.read_scope():
            try:
                committed = package.load_committed(run_id)
            except ResultPackageError as exc:
                if exc.code == "package_not_committed":
                    committed = {"artifacts": []}
                else:
                    raise
            records = [row for row in committed.get("artifacts", []) if row.get("artifact_type") == "canonical_result_bundle_json"]
            summary = self.metrics_contract_payload._strategy_summary(run_id, self.registry.load_registry_entry(run_id))
            if not records:
                from runtime_contracts.windows_path_io import is_file as io_is_file
                if io_is_file(self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "canonical_result_bundle.json"):
                    raise ValueError("cash selected canonical authority is uncommitted")
                return summary
            if len(records) != 1:
                raise ValueError("cash selected canonical authority is ambiguous")
            canonical_path = self.registry.app_paths["root"] / records[0]["relative_path"]
            _, raw = package.read_verified_json_bytes(run_id, canonical_path)
            canonical = json.loads(raw)
            rows = canonical.get("candidates") if isinstance(canonical, dict) else None
            if (not isinstance(rows, list) or canonical.get("run_id") != run_id
                or canonical.get("artifact_type") != "cash_spot_bundle"
                or canonical.get("validation", {}).get("status") != "valid"):
                raise ValueError("cash selected canonical authority is invalid")
            matches = [row for row in rows if isinstance(row, dict) and row.get("strategy_id") == candidate_id]
            if len(matches) != 1:
                raise ValueError("cash selected candidate identity is ambiguous or missing")
            selected = matches[0]
            validation = cash.get("validation", {})
            valuation = cash.get("candidate", {}).get("cash_valuation", {})
            report = selected.get("run_validation", {}).get("result_validation", {})
            if (not isinstance(selected.get("config"), dict) or validation.get("candidate_id") != candidate_id
                or not isinstance(valuation, dict) or valuation.get("candidate_id") != candidate_id
                or any(selected.get(key) != valuation.get(key) for key in ("request_id", "request_hash", "source_bundle_id", "source_content_hash"))
                or any(selected.get(key) != validation.get(key) for key in ("source_bundle_id", "source_content_hash"))
                or report.get("status") != "valid" or report.get("result_hash") not in canonical.get("result_hashes", [])):
                raise ValueError("cash selected candidate source identity differs")
            return self.payloads._apply_normalized_strategy_summary(summary, selected["config"])

    def _cash_ledger_initial_detail_projection(
        self, run_id: str, backtest_id: str
    ) -> Dict[str, Any] | None:
        cash = self._cash_ledger_projection(run_id, backtest_id)
        if cash is None:
            return None
        candidate = cash["candidate"]
        candidate_id = str(candidate.get("backtest_id") or "")
        if not candidate_id or candidate_id != backtest_id:
            return None

        package = self.registry.result_packages
        required_artifacts = (
            (
                CashFinancialDetailContractService.ARTIFACT_TYPE,
                CashFinancialDetailContractService.SCHEMA_VERSION,
            ),
            (
                CashValuationDetailContractService.SERIES_ARTIFACT,
                CashValuationDetailContractService.SERIES_SCHEMA,
            ),
        )
        if cash["validation"].get("cash_ledger_status") == "no_trade" and not any(
            item.get("artifact_type") == CashFinancialDetailContractService.SCHEMA_VERSION
            for item in cash["validation"].get("artifacts", [])
        ):
            try:
                detail = self.cash_financial_detail_contract.load_page(run_id, candidate_id)
                if detail.get("status") != "no_trade":
                    raise CashFinancialDetailError("artifact_identity", "no-trade proof differs")
            except CashFinancialDetailError as exc:
                raise BacktestDetailUnavailableError.for_contract(
                    "detail_unavailable", str(exc)
                ) from exc
            required_artifacts = required_artifacts[1:]
        try:
            for artifact_type, schema_version in required_artifacts:
                record, path = package.require_candidate_artifact(
                    run_id, candidate_id, (artifact_type,)
                )
                if record.get("schema_version") != schema_version:
                    raise ResultPackageError(
                        "artifact_schema",
                        f"cash candidate artifact schema differs: {artifact_type}",
                    )
                package.verify_artifact_path(run_id, path)
        except ResultPackageError as exc:
            raise BacktestDetailUnavailableError.for_contract(
                "detail_unavailable",
                f"cash-ledger detail package is unavailable for {candidate_id}: {exc}",
            ) from exc

        policy_metadata, performance_link = self._cash_verified_performance_link(run_id,candidate_id,cash)
        label = candidate.get("strategy_display_label") or candidate_id
        performance_status = cash["validation"].get("metrics_status") or {
            "status": "unavailable",
            "reason": "cash_ledger_only_no_performance",
        }
        return {
            **policy_metadata,
            "cash_performance_link": performance_link,
            "schema_version": "cash_ledger_detail.v1",
            "contract_id": "lo2cin4bt.cash-ledger-only-detail.v1",
            "result_type": "cash_ledger_only",
            "run_id": run_id,
            "backtest_id": candidate_id,
            "candidate_id": candidate_id,
            "label": label,
            "strategy_summary": self._cash_selected_strategy_summary(run_id, candidate_id, cash),
            "performance_claims": False,
            "performance_status": performance_status,
        }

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
        from backtester.EngineRequest_backtester import matrix_request_validation_scope
        with self.registry.result_packages.read_scope(), matrix_request_validation_scope():
            payload = self.metrics_contract_payload.load_series(
                run_id, candidate_ids=candidate_ids, include_benchmark=include_benchmark, point_limit=point_limit,
            )
            canonical = AppPayloadService._load_json(self.registry.resolve_run_paths(run_id)['snapshot_dir']/'canonical_result_bundle.json', {})
            if canonical.get('artifact_type') == 'cash_spot_bundle':
                output_ids = [item["backtest_id"] for item in payload.get("series", [])]
                overview = self._cash_scoped_metrics_overview(run_id, candidate_ids=output_ids)
                # Curves carry identity/policy context; the full audit remains in overview/detail.
                payload['candidate_metadata'] = {item['backtest_id']: {
                    key: value for key, value in overview['candidate_metadata'][item['backtest_id']].items()
                    if key != 'rebalance_audit'}
                    for item in payload.get('series', [])}
            return payload

    def parameter_matrix(self, run_id: str, *, include_benchmark: bool = True, projection: str = "full") -> Dict[str, Any]:
        if projection not in {"basic", "full"}:
            raise ValueError("invalid matrix projection")
        cash_matrix_marker = self.registry.resolve_run_paths(run_id)['snapshot_dir'] / 'cash_matrix_validation.json'
        if projection == "full" and cash_matrix_marker.is_file():
            try:
                if include_benchmark:
                    return self._complete_matrix_projection(run_id)
                from .matrix_projection import deferred_saved_projection
                saved = deferred_saved_projection(self, run_id)
                if saved is not None:
                    return saved
            except ResultPackageError as exc:
                if not exc.is_preverification_absence:
                    raise
        from backtester.EngineRequest_backtester import matrix_request_validation_scope
        with self.registry.result_packages.read_scope(), matrix_request_validation_scope(), _matrix_executable_read_scope():
            if projection == "full":
                with self.registry.result_packages.matrix_snapshot_scope():
                    return self._parameter_matrix_scoped(run_id, include_benchmark=include_benchmark, projection=projection)
            return self._parameter_matrix_scoped(run_id, include_benchmark=include_benchmark, projection=projection)

    def _complete_matrix_projection(self, run_id: str) -> Dict[str, Any]:
        from .matrix_projection import default_projection
        return default_projection(self, run_id)

    def _parameter_matrix_scoped(self, run_id: str, *, include_benchmark: bool = True, projection: str = "full") -> Dict[str, Any]:
        default_overrides = self._default_parameter_review_overrides()
        from .matrix_presentation import normalize_matrix_metrics
        payload = normalize_matrix_metrics(self.payloads.build_parameter_matrix_payload(
            run_id,
            force=True,
            ranking_config_override=default_overrides["ranking"],
            acceptance_config_override=default_overrides["acceptance"],
            reuse_research=True,
            projection=projection,
        ))
        if payload.get("result_type") == "cash_spot" and not include_benchmark:
            for row in payload.get("rows", []):
                row["Benchmark_available"] = None
            for row in payload.get("shortlist_rows", []):
                row["Benchmark_available"] = None
            payload["benchmark_verification"] = "deferred"
            return payload
        if payload.get("result_type") == "cash_spot":
            from app.api.benchmark_account_report import _verified_cash_relation

            available = {}
            verified_baselines = set()
            common_inputs = {}
            for row in payload.get("rows", []):
                candidate_id = row.get("backtest_id") or row.get("Backtest_id")
                if not candidate_id or candidate_id in available:
                    raise ValueError("cash matrix candidate identity is missing or duplicated")
                available[candidate_id] = _verified_cash_relation(self.registry, run_id, candidate_id, verified_baselines=verified_baselines, common_inputs=common_inputs) is not None
                row["Benchmark_available"] = available[candidate_id]
            for row in payload.get("shortlist_rows", []):
                candidate_id = row.get("backtest_id") or row.get("Backtest_id")
                if candidate_id not in available:
                    raise ValueError("cash matrix shortlist candidate differs")
                row["Benchmark_available"] = available[candidate_id]
        return payload

    def parameter_matrix_candidate_detail(
        self, run_id: str, candidate_id: str
    ) -> Dict[str, Any]:
        cash = self._cash_ledger_projection(run_id, candidate_id)
        if cash is not None:
            # Read retained native cash artifacts through their existing verified readers.
            detail = self.backtest_detail_initial(run_id, candidate_id)
            detail.update(result_type="cash_spot", result_materialization="full", candidate_id=candidate_id,
                          **self._cash_policy_detail_metadata(run_id, candidate_id))
            detail["cash_financial_events"] = self.cash_financial_detail_contract.load_page(run_id, candidate_id)
            detail["cash_valuation"] = self.cash_valuation_detail_contract.load_page(run_id, candidate_id)
            return detail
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
        from .matrix_presentation import normalize_matrix_metrics
        from backtester.EngineRequest_backtester import matrix_request_validation_scope
        with self.registry.result_packages.read_scope(), matrix_request_validation_scope(), _matrix_executable_read_scope():
            return normalize_matrix_metrics(self.payloads.build_parameter_matrix_payload(
                run_id,
                force=True,
                ranking_config_override=ranking,
                acceptance_config_override=acceptance,
            ))

    def list_parameter_review_templates(self) -> Dict[str, Any]:
        with self._parameter_review_templates_lock:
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
        with self._parameter_review_templates_lock:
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
        with self._parameter_review_templates_lock:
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
        with self._parameter_review_templates_lock:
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
            run_id, backtest_id, matrix, columnar_projection=True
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
            columnar_projection=True,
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
                section_page=section_page,
            )
            if section_page is None and rich_detail_payload.get("data_quality", {}).get("trade_outcome_basis") == "portfolio_value_intervals":
                shared = self.payloads.saved_portfolio_candidate_metrics(
                    run_id, matrix, overview, candidate_id=backtest_id,
                ).get(backtest_id)
                if shared is not None:
                    detail_metrics = rich_detail_payload["metrics_matrix"]
                    for key in ("win_rate", "profit_factor"):
                        expected = shared[key]
                        actual = detail_metrics.get(key)
                        if expected is None and actual is None:
                            continue
                        if expected is None or actual is None or not math.isclose(expected, actual, rel_tol=1e-10):
                            raise CandidateDetailContractError("artifact_metric_mismatch", f"Portfolio interval {key} differs")
                    detail_metrics.update(shared)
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
        with registry_scope(self.registry, run_id, "metrics"):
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
        canonical_id = validate_canonical_candidate_id(backtest_id)
        if canonical_id.split(":")[1] == "single_backtest":
            return False, False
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

    def _perpetual_detail_projection(self, run_id: str, candidate_id: str) -> Dict[str, Any] | None:
        snapshot = self.registry.resolve_run_paths(run_id)["snapshot_dir"]
        index = AppPayloadService._load_json(snapshot / "backtest_result_index.json", {})
        rows = index.get("backtests", []) if isinstance(index, dict) else []
        if not isinstance(rows, list):
            raise BacktestDetailUnavailableError.for_contract("artifact_schema", "invalid result index")
        if not any(isinstance(row, dict) and row.get("backtest_id") == candidate_id
                   and row.get("result_type") == "usdt_perpetual" for row in rows):
            return None
        try:
            metadata = self.payloads.load_committed_candidate_index_metadata(run_id)
            payload = self.perpetual_detail_contract.load_summary(run_id, candidate_id, metadata=metadata)
            config = self.payloads._load_json(snapshot / "strategy_run.json", {})
            payload["strategy_summary"] = (
                self.payloads._strategy_summary(run_id)
                if isinstance(config, dict) and config.get("schema_version") == "strategy_run"
                else {}
            )
            entry = self.registry.load_registry_entry(run_id)
            if entry.get('replay_request_collection'):
                from runtime_contracts.windows_path_io import read_text
                from backtester.EngineRequest_backtester import strategy_run_from_engine_request, validate_engine_request
                collection = self.registry.app_paths['root'] / entry['replay_request_collection']
                self.registry.result_packages.verify_artifact_path(run_id, collection)
                requests = json.loads(read_text(collection, encoding='utf-8'))
                matches = [request for request in requests if request['strategy']['strategy_id'] == candidate_id]
                if len(matches) != 1:
                    raise CashFinancialDetailError('immutable_request_invalid', 'candidate request is not unique')
                validate_engine_request(matches[0])
                candidate_config = strategy_run_from_engine_request(matches[0])
                resolved_parameters = matches[0]['workflow'].get('resolved_parameters') or {}
                candidate_config['parameter_domains'] = {name: [value] for name, value in resolved_parameters.items()}
                candidate_limits = candidate_config.get('combo_limits')
                if isinstance(candidate_limits, dict) and 'execution_selection' in candidate_limits:
                    candidate_limits['execution_selection'] = [dict(resolved_parameters)]
                payload['strategy_summary'] = self.payloads._apply_normalized_strategy_summary(payload['strategy_summary'], candidate_config)
            # Read the published same-run source only; do not materialize metrics
            # or replace this candidate's normalized strategy summary.
            payload['annualization'] = None
            overview_path = self.registry.resolve_run_paths(run_id)['chart_payload_dir'] / 'metrics_overview_payload.json'
            overview = self.metrics_contract_payload._cached_summary(run_id, overview_path)
            if isinstance(overview, dict) and overview.get('run_id') == run_id:
                matches = [row for row in overview.get('rows', [])
                           if isinstance(row, dict) and row.get('backtest_id') == candidate_id
                           and row.get('result_type') == 'usdt_perpetual']
                annualization = overview.get('annualization')
                if len(matches) == 1 and matches[0].get('annualization') == annualization:
                    try:
                        payload['annualization'] = MetricsContractPayloadService._annualization_contract(
                            [{'Annualization': annualization}]
                        )
                    except ValueError:
                        pass  # Preserve the explicit missing value for invalid saved metadata.
            return payload
        except (CashFinancialDetailError, ResultPackageError) as exc:
            raise BacktestDetailUnavailableError.for_contract(exc.code, str(exc)) from exc

    def backtest_detail(self, run_id: str, backtest_id: str) -> Dict[str, Any]:
        backtest_id = self._canonical_backtest_id(run_id, backtest_id)
        perpetual = self._perpetual_detail_projection(run_id, backtest_id)
        if perpetual is not None:
            return perpetual
        cash = self._cash_ledger_projection(run_id, backtest_id)
        if cash is not None and str(cash["candidate"].get("backtest_id")) == backtest_id:
            candidate = cash["candidate"]
            return {
                **self._cash_policy_detail_metadata(run_id, backtest_id),
                "schema_version": "cash_ledger_detail.v1",
                "contract_id": "lo2cin4bt.cash-ledger-only-detail.v1",
                "result_type": "cash_ledger_only",
                "run_id": run_id,
                "backtest_id": backtest_id,
                "label": candidate.get("strategy_display_label") or backtest_id,
                "strategy_summary": self._cash_selected_strategy_summary(run_id, backtest_id, cash),
                "performance_claims": False,
                "performance_status": cash["validation"].get("metrics_status")
                or {"status": "unavailable", "reason": "cash_ledger_only_no_performance"},
            }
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

    def backtest_detail_initial(
        self, run_id: str, backtest_id: str, *, summary_only: bool = False,
    ) -> Dict[str, Any]:
        """Serve a bounded selected-candidate view without loading all sections."""

        canonical_id = self._canonical_backtest_id(run_id, backtest_id)
        if summary_only:
            summary = self._portfolio_candidate_initial_summary(run_id, canonical_id)
            if summary is not None:
                return summary
        perpetual = self._perpetual_detail_projection(run_id, canonical_id)
        if perpetual is not None:
            return perpetual
        cash_payload = self._cash_ledger_initial_detail_projection(
            run_id, canonical_id
        )
        if cash_payload is not None:
            return cash_payload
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

    def _portfolio_candidate_initial_summary(
        self, run_id: str, candidate_id: str,
    ) -> Dict[str, Any] | None:
        overview = self.metrics_contract_payload.load(run_id)
        if overview.get("artifact_type") != "multi_asset_portfolio_matrix_bundle":
            return None
        matching = next(
            (row for row in overview["rows"] if row.get("backtest_id") == candidate_id),
            None,
        )
        if matching is None:
            raise CandidateDetailContractError("candidate_not_found", f"Unknown candidate: {candidate_id}")
        with self.registry.result_packages.read_scope():
            _, saved_matrix = self.payloads._load_portfolio_matrix_summary(run_id)
            if not saved_matrix:
                return None
            matrix = self.payloads._verified_matrix_metadata(run_id, saved_matrix)
            metrics = self.payloads.saved_portfolio_candidate_metrics(
                run_id, matrix, overview, candidate_id=candidate_id,
            ).get(candidate_id)
        if metrics is None:
            return None
        return {
            "run_id": run_id,
            "backtest_id": candidate_id,
            "label": matching.get("label", candidate_id),
            "result_type": "portfolio",
            "data_delivery": {"mode": "portfolio_candidate_summary"},
            "metrics_matrix": {"total_return": matching.get("total_return"), **metrics},
            "data_quality": {"trade_outcome_basis": metrics["trade_outcome_basis"]},
        }

    def perpetual_trade_report(self, run_id: str, backtest_id: str) -> Dict[str, Any]:
        candidate_id = self._canonical_backtest_id(run_id, backtest_id)
        snapshot = self.registry.resolve_run_paths(run_id)['snapshot_dir']
        index = AppPayloadService._load_json(snapshot / 'backtest_result_index.json', {})
        rows = index.get('backtests', []) if isinstance(index, dict) else []
        matches = [row for row in rows if isinstance(row, dict) and row.get('backtest_id') == candidate_id]
        if len(matches) != 1 or matches[0].get('result_type') != 'usdt_perpetual':
            raise CashFinancialDetailError('perpetual_trade_report_type', 'trade report requires one formal perpetual candidate')
        metadata = self.payloads.load_committed_candidate_index_metadata(run_id)
        return self.perpetual_detail_contract.load_trade_report(run_id, candidate_id, metadata=metadata)

    def perpetual_equity_report(self, run_id: str, backtest_id: str) -> Dict[str, Any]:
        candidate_id = self._canonical_backtest_id(run_id, backtest_id)
        snapshot = self.registry.resolve_run_paths(run_id)['snapshot_dir']
        index = AppPayloadService._load_json(snapshot / 'backtest_result_index.json', {})
        rows = index.get('backtests', []) if isinstance(index, dict) else []
        matches = [row for row in rows if isinstance(row, dict) and row.get('backtest_id') == candidate_id]
        if len(matches) != 1 or matches[0].get('result_type') != 'usdt_perpetual':
            raise CashFinancialDetailError('perpetual_equity_report_type', 'equity report requires one formal perpetual candidate')
        metadata = self.payloads.load_committed_candidate_index_metadata(run_id)
        return self.perpetual_detail_contract.load_equity_report(run_id, candidate_id, metadata=metadata)

    def perpetual_benchmark_report(self, run_id: str, backtest_id: str) -> Dict[str, Any]:
        candidate_id = self._canonical_backtest_id(run_id, backtest_id)
        snapshot = self.registry.resolve_run_paths(run_id)['snapshot_dir']
        index = AppPayloadService._load_json(snapshot / 'backtest_result_index.json', {})
        rows = index.get('backtests', []) if isinstance(index, dict) else []
        matches = [row for row in rows if isinstance(row, dict) and row.get('backtest_id') == candidate_id]
        if len(matches) != 1 or matches[0].get('result_type') not in ('usdt_perpetual', 'cash_ledger_only'):
            raise CashFinancialDetailError('account_benchmark_report_type', 'benchmark report requires one formal native account candidate')
        if matches[0]['result_type'] == 'cash_ledger_only':
            from app.api.benchmark_account_report import load_report
            return load_report(self.registry, run_id, candidate_id)
        metadata = self.payloads.load_committed_candidate_index_metadata(run_id)
        return self.perpetual_detail_contract.load_benchmark_report(run_id, candidate_id, metadata=metadata)

    def market_price_reference(self, run_id: str, backtest_id: str) -> Dict[str, Any]:
        candidate_id = self._canonical_backtest_id(run_id, backtest_id)
        snapshot = self.registry.resolve_run_paths(run_id)['snapshot_dir']
        index = AppPayloadService._load_json(snapshot / 'backtest_result_index.json', {})
        rows = index.get('backtests', []) if isinstance(index, dict) else []
        matches = [row for row in rows if isinstance(row, dict) and row.get('backtest_id') == candidate_id]
        if len(matches) != 1 or matches[0].get('result_type') != 'usdt_perpetual':
            raise CashFinancialDetailError('market_price_reference_type', 'market reference requires one formal perpetual candidate')
        metadata = self.payloads.load_committed_candidate_index_metadata(run_id)
        return self.perpetual_detail_contract.load_market_price_reference(run_id, candidate_id, metadata=metadata)

    def perpetual_price_chart(self, run_id: str, backtest_id: str) -> Dict[str, Any]:
        candidate_id = self._canonical_backtest_id(run_id, backtest_id)
        snapshot = self.registry.resolve_run_paths(run_id)['snapshot_dir']
        index = AppPayloadService._load_json(snapshot / 'backtest_result_index.json', {})
        rows = index.get('backtests', []) if isinstance(index, dict) else []
        matches = [row for row in rows if isinstance(row, dict) and row.get('backtest_id') == candidate_id]
        if len(matches) != 1 or matches[0].get('result_type') != 'usdt_perpetual':
            raise CashFinancialDetailError('perpetual_chart_type', 'price chart requires a formal perpetual candidate')
        metadata = self.payloads.load_committed_candidate_index_metadata(run_id)
        return self.perpetual_detail_contract.load_price_chart(run_id, candidate_id, metadata=metadata)

    def cash_price_chart(self, run_id: str, backtest_id: str, symbol: str | None = None) -> Dict[str, Any]:
        from .cash_price_chart_contract import CashPriceChartContract
        candidate_id = self._canonical_backtest_id(run_id, backtest_id)
        return CashPriceChartContract(self).load(run_id, candidate_id, symbol)

    def cash_analysis(self, run_id: str, backtest_id: str, *, view: str = "full") -> Dict[str, Any]:
        from .cash_analysis_contract import CashAnalysisContract
        if view not in ("full", "summary"):
            raise ValueError("cash analysis view must be full or summary")
        with self.registry.result_packages.read_scope():
            candidate_id = self._canonical_backtest_id(run_id, backtest_id)
            if view == "full":
                return CashAnalysisContract(self).load(run_id, candidate_id)
            return self._cash_analysis_summary(run_id, candidate_id)

    def _matrix_cash_trade_summary(self, run_id: str, candidate_id: str) -> Dict[str, Any]:
        return self._cash_analysis_summary(run_id, candidate_id, trade_only=True)

    def _cash_analysis_summary(self, run_id: str, candidate_id: str, *, trade_only: bool = False) -> Dict[str, Any]:
        from .cash_analysis_contract import CashAnalysisContract
        from .cash_financial_detail_contract import CashFinancialDetailError
        from runtime_transport import rust_core_bridge as bridge

        package = self.registry.result_packages
        snapshot = self.registry.resolve_run_paths(run_id)["snapshot_dir"].resolve()
        package.require_candidate(run_id, candidate_id)
        cash = self._cash_ledger_projection(run_id, candidate_id)
        if cash is None:
            raise CashFinancialDetailError("cash_analysis_invalid", "one validated cash ledger candidate required")
        canonical_path = snapshot / "canonical_result_bundle.json"
        canonical_record, canonical = _verified_matrix_canonical(package, run_id, canonical_path)
        native = [row for row in canonical.get("candidates", []) if row.get("strategy_id") == candidate_id]
        if (canonical.get("artifact_type") != "cash_spot_bundle" or canonical.get("validation", {}).get("status") != "valid"
                or len(native) != 1 or native[0].get("run_validation", {}).get("result_validation", {}).get("status") != "valid"):
            raise CashFinancialDetailError("cash_analysis_invalid", "cash canonical identity/validation differs")
        def current_key(*, persistent=False):
            process = bridge._ENGINE_SERVICE_CLIENT.process
            if process is None or process.poll() is not None or not bridge._ENGINE_SERVICE_BIN.is_file():
                return None
            files = {}
            for name in ("backtest_result_index.json", "cash_matrix_validation.json", "cash_ledger_validation.json"):
                path = snapshot / name
                files[name] = hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None
            identity = {"method": "cash_summary.v1", "trade_only": trade_only, "run": run_id, "candidate": candidate_id,
                        "commit": hashlib.sha256(package.commit_path(run_id).read_bytes()).hexdigest(),
                        "canonical": canonical_record["content_hash"], "cash": cash, "indexes": files,
                        "cli_sha256": _matrix_executable_hash(process, bridge._ENGINE_SERVICE_BIN)}
            if persistent:
                from .trade_summary_cache import implementation_digest
                identity["implementation"] = implementation_digest(CashAnalysisContract, type(self))
            else:
                identity["cli_pid"] = process.pid
            return hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
        def verify_dependencies(summary):
            if summary["equity"].get("available"):
                _, link = self._cash_verified_performance_link(run_id, candidate_id, cash)
                if (not link.get("available") or any(link.get(key) != summary.get(key)
                        for key in ("native_result_hash", "request_hash", "source_bundle_id", "source_content_hash"))):
                    raise CashFinancialDetailError("cash_analysis_invalid", "formal cash performance identity differs")
            for population in ("equity", "trade"):
                refs = summary["artifact_source_refs"][population]
                hashes = summary["source_hashes"][population]
                if len(refs) != len(hashes):
                    raise CashFinancialDetailError("cash_analysis_invalid", "cash source reference count differs")
                for ref, expected in zip(refs, hashes):
                    path = (snapshot / ref).resolve()
                    path.relative_to(snapshot)
                    record = package.verify_artifact_path(run_id, path)
                    if record["content_hash"] != expected or record.get("candidate_id") not in (None, candidate_id):
                        raise CashFinancialDetailError("cash_analysis_invalid", "cash source binding differs")
        lock = self.__dict__.setdefault("_cash_summary_lock", threading.RLock())
        with lock:
            cache = self.__dict__.setdefault("_cash_summary_cache", OrderedDict())
            key = current_key()
            if key is not None and key in cache:
                summary = json.loads(cache[key])
                verify_dependencies(summary)
                cache.move_to_end(key)
                return summary
        persistent_key = current_key(persistent=True) if trade_only else None
        if persistent_key is not None:
            from . import trade_summary_cache
            cached = trade_summary_cache.read(package, run_id, persistent_key)
            if cached is not None:
                try:
                    validated_native, report = CashAnalysisContract.validated_native(canonical, cash, run_id, candidate_id)
                except CashFinancialDetailError:
                    raise
                except Exception as exc:
                    raise CashFinancialDetailError("cash_analysis_invalid", str(exc)) from exc
                expected = [("canonical_result_bundle.json", canonical_record["content_hash"])]
                for kind in ("cash_execution_projection.v1", "cash_execution_projection_manifest.v1", "cash_financial_events.v1"):
                    record, path = package.require_candidate_artifact(run_id, candidate_id, (kind,))
                    expected.append((path.relative_to(snapshot).as_posix(), record["content_hash"]))
                try:
                    refs, hashes = cached["artifact_source_refs"], cached["source_hashes"]
                    if (cached.get("schema_version") != "cash_analysis.v1" or cached.get("delivery_view") != "summary"
                            or cached.get("run_id") != run_id or cached.get("candidate_id") != candidate_id
                            or cached.get("request_hash") != validated_native["request_hash"]
                            or cached.get("native_result_hash") != report["result_hash"]
                            or cached.get("source_bundle_id") != validated_native["source_bundle_id"]
                            or cached.get("source_content_hash") != validated_native["source_content_hash"]
                            or cached.get("result_type") != "cash_ledger_only" or cached.get("performance_claims") is not False
                            or cached.get("trade", {}).get("available") is not True
                            or cached.get("equity", {}).get("available") is not False
                            or list(zip(refs["trade"], hashes["trade"])) != expected
                            or list(zip(refs["equity"], hashes["equity"])) != expected[:1]
                            or len(refs["trade"]) != len(hashes["trade"])
                            or len(refs["equity"]) != len(hashes["equity"])):
                        cached = None
                except (KeyError, TypeError, ValueError):
                    cached = None
                if cached is not None:
                    verify_dependencies(cached)
                    if current_key(persistent=True) == persistent_key:
                        encoded = json.dumps(cached, separators=(",", ":"), allow_nan=False).encode("utf-8")
                        key = current_key()
                        if key is not None and len(encoded) <= 2 * 1024 * 1024 and current_key(persistent=True) == persistent_key:
                            with lock:
                                cache[key] = encoded
                                cache.move_to_end(key)
                                while len(cache) > 64 or sum(map(len, cache.values())) > 2 * 1024 * 1024:
                                    cache.popitem(last=False)
                        return cached
        response = (CashAnalysisContract(self).load(run_id, candidate_id, trade_only=True)
                    if trade_only else CashAnalysisContract(self).load(run_id, candidate_id))
        summary = CashAnalysisContract.summary(response)
        verify_dependencies(summary)
        encoded = json.dumps(summary, separators=(",", ":"), allow_nan=False).encode("utf-8")
        key = current_key()
        available = summary["trade" if trade_only else "equity"].get("available")
        if trade_only and available and persistent_key is not None and current_key(persistent=True) == persistent_key:
            from . import trade_summary_cache
            trade_summary_cache.write(package, run_id, persistent_key, summary)
        if key is not None and available and len(encoded) <= 2 * 1024 * 1024:
            with lock:
                cache[key] = encoded
                cache.move_to_end(key)
                while len(cache) > 64 or sum(map(len, cache.values())) > 2 * 1024 * 1024:
                    cache.popitem(last=False)
        return json.loads(encoded)

    def backtest_detail_section(
        self,
        run_id: str,
        backtest_id: str,
        section: str,
        *,
        page: int = 1,
        page_size: int = 50,
        cursor: str | None = None,
        order_id: str | None = None,
        cycle_id: str | None = None,
        time_ns: str | None = None,
        fill_id: str | None = None,
        side: str | None = None,
        completed: bool | str | None = None,
        entry_from_ns: str | None = None,
        entry_to_ns: str | None = None,
        min_net_realized_atoms: str | None = None,
        sort_by: str | None = None,
    ) -> Dict[str, Any]:
        """Read one heavy section explicitly, with stable page metadata."""

        cycle_query = dict(side=side, completed=completed, entry_from_ns=entry_from_ns,
            entry_to_ns=entry_to_ns, min_net_realized_atoms=min_net_realized_atoms, sort_by=sort_by)
        if fill_id is not None and section != 'perpetual_fills':
            raise CashFinancialDetailError('perpetual_filter_section', 'fill_id requires perpetual_fills')
        if section != 'perpetual_trade_cycles' and any(value is not None for value in cycle_query.values()):
            raise CashFinancialDetailError('perpetual_filter_section', 'cycle query parameters require perpetual_trade_cycles')
        if section in PerpetualDetailContractService.SECTIONS:
            if page != 1:
                raise CashFinancialDetailError(
                    "perpetual_page_unsupported", "perpetual detail uses cursor pagination"
                )
            metadata = self.payloads.load_committed_candidate_index_metadata(run_id)
            return self.perpetual_detail_contract.load_page(
                run_id, backtest_id, section,
                metadata=metadata,
                cursor=cursor, page_size=page_size,
                **{key:value for key,value in {'order_id':order_id,'cycle_id':cycle_id,'time_ns':time_ns,'fill_id':fill_id}.items() if value is not None},
                **{key:value for key,value in cycle_query.items() if value is not None},
            )
        if section in {'cash_orders', 'cash_trade_cycles', 'cash_fills'}:
            if cursor is not None:
                raise CashFinancialDetailError('cash_page_unsupported', 'native projection uses stable page offsets')
            return self.cash_financial_detail_contract.load_projection_page(
                run_id, backtest_id, family=section.removeprefix('cash_'),
                offset=(page - 1) * page_size, page_size=page_size)
        if section == CashFinancialDetailContractService.SECTION:
            if page != 1:
                raise CashFinancialDetailError(
                    "cash_page_unsupported",
                    "cash financial detail uses cursor pagination; page must remain 1"
                )
            return self.cash_financial_detail_contract.load_page(
                run_id,
                backtest_id,
                cursor=cursor,
                page_size=page_size,
            )
        if section == CashValuationDetailContractService.SECTION:
            if page != 1:
                raise CashFinancialDetailError(
                    "cash_page_unsupported",
                    "cash valuation detail uses cursor pagination; page must remain 1",
                )
            payload = self.cash_valuation_detail_contract.load_page(
                run_id,
                backtest_id,
                cursor=cursor,
                page_size=page_size,
            )
            payload.update(self._cash_policy_detail_metadata(run_id, backtest_id))
            return payload
        if page < 1 or page_size < 1:
            raise ValueError(
                "detail section page must be positive and page_size <= 500"
            )
        if page_size > 500:
            raise ResponseBudgetExceededError(
                "detail section page_size exceeds maximum budget of 500"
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

    @serialized_projection("metrics")
    @serialized_projection("projection")
    def backtest_detail_raw_download(
        self, run_id: str, backtest_id: str
    ) -> tuple[Path, str, bool]:
        """Snapshot verified committed bytes into a response-owned exclusive file."""
        canonical_id = self._canonical_backtest_id(run_id, backtest_id)
        package = self.registry.result_packages
        shared = SharedChartSeriesStore(self.registry)

        def verified_bytes(path):
            record = package.verify_artifact_path(run_id, path)
            content = shared._io_path(path).read_bytes()
            # Verify the exact bytes that enter the response, not an earlier open.
            if len(content) != record["size_bytes"]:
                raise ResultPackageError("artifact_size", str(path))
            if "sha256:" + hashlib.sha256(content).hexdigest() != record["content_hash"]:
                raise ResultPackageError("artifact_hash", str(path))
            return content

        def response_file(suffix, emit, source):
            directory = self.registry.app_paths["root"] / ".runtime-downloads"
            directory.mkdir(exist_ok=True)
            if directory.is_symlink() or directory.is_junction():
                raise ValueError("download staging directory cannot be redirected")
            fd, name = tempfile.mkstemp(prefix="detail-", suffix=suffix, dir=shared._io_path(directory))
            path = Path(name)
            try:
                with os.fdopen(fd, "wb") as handle:
                    emit(handle)
                modified = os.stat(io_path(source)).st_mtime_ns
                os.utime(path, ns=(modified, modified))
                return path, f"{canonical_id}.detail" + (".bundle.zip" if suffix == ".zip" else ".json"), True
            except BaseException:
                # Only this request's exclusive scratch file is disposable.
                path.unlink(missing_ok=True)
                raise

        try:
            _, detail_path = package.require_candidate_artifact(
                run_id, canonical_id, ("backtest_detail_bundle_json", "backtest_detail_index")
            )
        except ResultPackageError as exc:
            if exc.is_preverification_absence:
                raise FileNotFoundError(str(exc)) from exc
            if exc.code != "artifact_locator":
                raise
            is_matrix_candidate, has_descriptor = self._matrix_detail_state(run_id, canonical_id)
            if not (is_matrix_candidate and has_descriptor):
                raise FileNotFoundError(f"backtest detail artifact not found: {canonical_id}") from exc
            matrix = self.payloads.load_persisted_parameter_matrix_payload(run_id)
            row = self.candidate_detail_contract._find_candidate_row(matrix, canonical_id)
            descriptor = row.get("candidate_detail_artifact", {}) if isinstance(row, dict) else {}
            if descriptor.get("storage_mode") == "shared_columnar":
                # Never trust the mutable uncommitted candidate_artifacts_cache.
                # This reader validates committed index/table sources and identity.
                payload = self.candidate_detail_contract.load(run_id, canonical_id, matrix)
                content = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                source = self.registry.resolve_run_paths(run_id)["chart_payload_dir"] / "parameter_heatmap_payload.json"
                if not source.is_file():
                    source, _ = self.payloads._load_portfolio_matrix_summary(run_id)
            else:
                path, descriptor = self.candidate_detail_contract.resolve_download(run_id, canonical_id, matrix)
                source = path
                content = verified_bytes(path)
                if (len(content) != descriptor["byte_count"]
                        or "sha256:" + hashlib.sha256(content).hexdigest() != descriptor["content_hash"]):
                    raise ValueError("candidate download snapshot does not match its descriptor")
            return response_file(".json", lambda handle: handle.write(content), source)

        content = verified_bytes(detail_path)
        index = json.loads(content)
        schema = index.get("schema_version") if isinstance(index, dict) else None
        if schema in {"backtest_detail_index.v1", "backtest_detail_index.v2"}:
            shared._validate_index(run_id, index, schema_version=schema,
                                   contract_id="lo2cin4bt." + schema)
            if index.get("backtest_id") != canonical_id:
                raise ValueError("detail download candidate identity mismatch")
            self.backtest_detail_contract._require_current_projection(index)
        else:
            self.backtest_detail_contract._validate(index, run_id=run_id, backtest_id=canonical_id)
        if schema != "backtest_detail_index.v2":
            return response_file(".json", lambda handle: handle.write(content), detail_path)

        if (not isinstance(index.get("shared_series_refs"), dict)
                or not isinstance(index.get("section_refs"), dict)):
            raise ValueError("detail download reference containers are invalid")
        refs = []
        def collect(value, label):
            if isinstance(value, dict) and value.get("series_id"):
                refs.append((label, value))
            elif isinstance(value, dict):
                for key, child in value.items():
                    if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", key):
                        raise ValueError("detail download section label is invalid")
                    collect(child, f"{label}-{key}")
        collect(index.get("shared_series_refs", {}), "shared")
        collect(index.get("section_refs", {}), "sections")

        def write_bundle(handle):
            with zipfile.ZipFile(handle, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
                def write_member(name, data):
                    # Committed downloads have stable bytes across requests.
                    bundle.writestr(zipfile.ZipInfo(name), data, compress_type=zipfile.ZIP_DEFLATED)

                write_member("backtest_detail.index.json", content)
                for label, ref in refs:
                    sid, kind = ref.get("series_id"), ref.get("kind")
                    if (ref.get("schema_version") != "chart_shared_series_ref.v1"
                            or not isinstance(sid, str) or not re.fullmatch(r"[0-9a-f]{64}", sid)):
                        raise ValueError("detail download reference is invalid")
                    source = shared._path(run_id, sid)
                    snapshot = verified_bytes(source)
                    shared._validate_envelope(json.loads(snapshot), run_id=run_id, series_id=sid, kind=kind)
                    write_member(f"sections/{label}-{sid}.json", snapshot)
        return response_file(".zip", write_bundle, detail_path)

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
            from io import BytesIO
            from runtime_contracts.windows_path_io import read_bytes

            package = self.registry.result_packages
            try:
                record, native_path = package.require_candidate_artifact(
                    run_id, str(backtest_id), ("perpetual_execution_equity_curve.v1",)
                )
            except ResultPackageError as exc:
                if exc.is_preverification_absence or exc.code in {
                    "candidate_not_published", "artifact_locator", "artifact_missing"
                }:
                    raise FileNotFoundError(
                        f"Backtest execution equity curve not found for {backtest_id} in run {run_id}"
                    ) from exc
                raise
            if record.get("schema_version") != "perpetual_execution_equity_curve.v1":
                raise ResultPackageError("artifact_schema", "native CSV curve schema differs")
            package.verify_artifact_path(run_id, native_path)
            records = pd.read_parquet(BytesIO(read_bytes(native_path)))
            if not {"Time", "Equity_value", "Backtest_id"}.issubset(records.columns):
                raise ResultPackageError("artifact_schema", "native CSV curve columns are missing")
            if not records["Backtest_id"].eq(str(backtest_id)).all():
                raise ResultPackageError("candidate_identity", "native CSV curve contains another candidate")
        else:
            with open(io_path(artifact_path), "rb") as source:
                records = pd.read_parquet(
                    source, filters=[("Backtest_id", "==", str(backtest_id))]
                )

        if records.empty:
            raise FileNotFoundError(f"Backtest {backtest_id} not found in run {run_id}")

        detail = self.backtest_detail_initial(run_id, backtest_id, summary_only=True)
        label = str(detail.get("label", backtest_id))
        safe_label = "".join(
            ch if ch.isalnum() or ch in {"-", "_"} else "_" for ch in label
        ).strip("_") or str(backtest_id)
        filename = f"{safe_label}_{backtest_id}.csv"
        return records, filename

    def wfa_dashboard(self, run_id: str, *, publish_read_side: bool = False) -> Dict[str, Any]:
        path = self.payloads.ensure_wfa_dashboard_payload(run_id)
        payload = AppPayloadService._load_json(path, {})
        payload['strategy_summary'] = self.payloads.project_wfa_summary(run_id, payload.get('strategy_summary', {}))
        if publish_read_side:
            try:
                self.payloads.publish_wfa_dashboard_read_projection(run_id, path)
            except (OSError, ResultPackageError, ValueError):
                LOGGER.debug("WFA dashboard read projection unavailable for %s", run_id, exc_info=True)
        return payload

    def statanalyser_summary(self, run_id: str) -> Dict[str, Any]:
        path = self.payloads.ensure_statanalyser_summary_payload(run_id)
        return AppPayloadService._load_json(path, {})

    def ai_readable_output(self, run_id: str) -> Dict[str, Any]:
        path = self.payloads.ensure_ai_readable_output(run_id)
        return AppPayloadService._load_json(path, {})

    def _decorate_run(
        self,
        row: Dict[str, Any],
        *,
        strategy_summary: Dict[str, Any] | None = None,
        manifest: Dict[str, Any] | None = None,
        selector_only: bool = False,
    ) -> Dict[str, Any]:
        payload = dict(row)
        if selector_only:
            payload.pop("strategy_summary", None)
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
            if not selector_only:
                payload["strategy_summary"] = (
                    copy.deepcopy(strategy_summary)
                    if strategy_summary is not None
                    else self.payloads._strategy_summary(run_id)
                )
        payload = decorate_run_label(payload)
        resolved_manifest = (
            manifest
            or (self._artifact_manifest_if_published(run_id, artifact_types=_SELECTOR_ARTIFACT_TYPES)
                if selector_only else self._artifact_manifest_if_published(run_id))
            or {"artifacts": []}
        )
        artifacts = (
            resolved_manifest.get("artifacts", [])
            if isinstance(resolved_manifest, dict)
            else []
        )
        if str(row.get("module", "")) == "autorunner" and strategy_summary is None and not selector_only:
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
                    continue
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

    @serialized_projection("metrics")
    @serialized_projection("projection")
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

    def _artifact_manifest_if_published(self, run_id: str, *, artifact_types: frozenset[str] | None = None, artifact_filenames: frozenset[str] | None = None) -> Dict[str, Any] | None:
        """Return absence only before a committed package exists; propagate damage."""

        try:
            if artifact_filenames is not None:
                return self.registry.load_artifact_manifest(run_id, artifact_types=artifact_types, artifact_filenames=artifact_filenames)
            if artifact_types is not None:
                return self.registry.load_artifact_manifest(run_id, artifact_types=artifact_types)
            return self.registry.load_artifact_manifest(run_id)
        except ResultPackageError as exc:
            if exc.is_preverification_absence:
                return None
            raise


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
        parent = io_path(path.parent)
        os.makedirs(parent, exist_ok=True)
        encoded = json.dumps(payload, ensure_ascii=False, indent=2)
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

    def _default_parameter_review_overrides(self) -> Dict[str, Dict[str, Any]]:
        with self._parameter_review_templates_lock:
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
