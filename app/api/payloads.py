from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Optional

from app.api.metrics_contract_payload import (  # noqa: F401
    METRICS_OVERVIEW_SCHEMA_VERSION,
)
from app.runtime.module_identity import (
    VALIDATION_WORKFLOW_CANONICAL,
    canonical_module_id,
)
from app.runtime.registry import AppRegistry
from app.runtime.result_package import ResultPackageError

from .payload_builders.ai_readable import _AiReadableMixin
from .payload_builders.parameter_matrix import _ParameterMatrixMixin
from .payload_builders.payload_support import *  # noqa: F403
from .payload_builders.strategy_display import _StrategyDisplayMixin
from .payload_builders.tabular import _TabularMixin
from .payload_builders.wfa import _WfaPayloadMixin

# ruff: noqa: F405


class AppPayloadService(
    _ParameterMatrixMixin,
    _WfaPayloadMixin,
    _AiReadableMixin,
    _StrategyDisplayMixin,
    _TabularMixin,
):
    def __init__(self, repo_root: Path, registry: AppRegistry):
        self.repo_root = Path(repo_root).resolve()
        self.registry = registry
        self._heatmap_builder = None
        self._robust_selector = None

    @property
    def heatmap_builder(self):
        if self._heatmap_builder is None:
            from validation_workflow.HeatmapMatrixBuilder_validation_workflow import (
                HeatmapMatrixBuilder,
            )

            self._heatmap_builder = HeatmapMatrixBuilder()
        return self._heatmap_builder

    @property
    def robust_selector(self):
        if self._robust_selector is None:
            from validation_workflow.RobustSelector_validation_workflow import (
                RobustSelector,
            )

            self._robust_selector = RobustSelector()
        return self._robust_selector

    def ensure_run_payloads(
        self,
        run_id: str,
        module: Optional[str] = None,
        on_step: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Dict[str, str]:
        registry_entry = self.registry.load_registry_entry(run_id)
        module_name = canonical_module_id(
            module or str(registry_entry.get("module", ""))
        )
        created: Dict[str, str] = {}

        def report(substep: str, message: str) -> None:
            if on_step is None:
                return
            on_step(
                {
                    "schema_version": "run_postprocessing_progress.v1",
                    "timestamp_utc": datetime.now(timezone.utc)
                    .isoformat(timespec="seconds")
                    .replace("+00:00", "Z"),
                    "stage": "postprocessing",
                    "substep": substep,
                    "run_id": run_id,
                    "message": message,
                }
            )

        if module_name == "autorunner":
            if self._is_committed_cash_ledger_only_run(run_id):
                report(
                    "metrics_overview_start",
                    "Cash ledger-only result has no performance metrics",
                )
                created["metrics_overview"] = (
                    "skipped: cash ledger-only result has no performance metrics"
                )
                report(
                    "metrics_overview_complete",
                    "Metrics overview not applicable to a cash ledger-only result",
                )
                report(
                    "parameter_matrix_start",
                    "Cash ledger-only result has no parameter matrix",
                )
                created["parameter_matrix"] = (
                    "skipped: cash ledger-only result has no parameter matrix"
                )
                report(
                    "parameter_matrix_complete",
                    "Parameter matrix not applicable to a cash ledger-only result",
                )
            else:
                from app.api.metrics_contract_payload import MetricsContractPayloadService

                report("metrics_overview_start", "Building metrics overview")
                snapshot = self.registry.resolve_run_paths(run_id)['snapshot_dir']
                canonical_path = snapshot / 'canonical_result_bundle.json'
                canonical = self._load_json(canonical_path, {})
                if canonical.get('artifact_type') == 'cash_spot_bundle':
                    self.registry.result_packages.verify_artifact_path(run_id, canonical_path)
                    indexed = {}
                else:
                    metadata = self.load_committed_candidate_index_metadata(run_id)
                    from runtime_contracts.candidate_detail_locator import load_candidate_detail_index
                    indexed = load_candidate_detail_index(metadata,
                        managed_root=snapshot / 'managed_artifacts')
                if indexed.get('summary_refs'):
                    created['metrics_overview'] = 'unavailable: Summary retains native metrics without NAV series'
                else:
                    created["metrics_overview"] = str(
                        MetricsContractPayloadService(self.registry).ensure(run_id, publish=True)
                    )
                report("metrics_overview_complete", "Metrics overview completed")
                try:
                    report("parameter_matrix_start", "Building parameter matrix")
                    config = self._load_json(snapshot / 'run_config.json', {})
                    callback = getattr(self, 'complete_matrix_projection', None)
                    if (callable(callback) and (config.get('platform') or {}).get('workflow_id') == 'parameter_matrix'
                            and (snapshot / 'cash_matrix_validation.json').is_file()):
                        matrix_path = self._chart_path(run_id, 'parameter_heatmap_payload.json')
                        self._write_json(matrix_path, callback(run_id))
                        created["parameter_matrix"] = str(matrix_path)
                    else:
                        created["parameter_matrix"] = str(self.ensure_parameter_matrix_payload(run_id))
                    report("parameter_matrix_complete", "Parameter matrix completed")
                except FileNotFoundError as exc:
                    message = str(exc)
                    if (
                        "at least two semantic parameter axes" not in message
                        and "portfolio parameter matrix requires at least two varied parameters"
                        not in message
                    ):
                        raise
                    created["parameter_matrix"] = "skipped: not a parameter-matrix run"
                    report("parameter_matrix_complete", "Parameter matrix not required")
        elif module_name == VALIDATION_WORKFLOW_CANONICAL:
            report("wfa_dashboard_start", "Building WFA dashboard")
            dashboard = self.ensure_wfa_dashboard_payload(run_id)
            created["wfa_dashboard"] = str(dashboard)
            try:
                self.publish_wfa_dashboard_read_projection(run_id, dashboard)
            except (OSError, ResultPackageError, ValueError):
                # The dashboard already exists for the regular API reader.
                pass
            report("wfa_dashboard_complete", "WFA dashboard completed")
        elif module_name == "statanalyser":
            report("statanalyser_summary_start", "Building statistics summary")
            created["statanalyser_summary"] = str(
                self.ensure_statanalyser_summary_payload(run_id)
            )
            report("statanalyser_summary_complete", "Statistics summary completed")
        report("ai_review_index_start", "Building bounded review index")
        created["ai_readable_output"] = str(
            self.ensure_ai_readable_output(run_id, module=module_name)
        )
        report("ai_review_index_complete", "Bounded review index completed")
        return created

    def _is_committed_cash_ledger_only_run(self, run_id: str) -> bool:
        """Recognize only a valid cash ledger projection with a committed candidate."""

        snapshot = self.registry.resolve_run_paths(run_id)["snapshot_dir"]
        validation_path = snapshot / "cash_ledger_validation.json"
        index_path = snapshot / "backtest_result_index.json"
        if not validation_path.is_file() or not index_path.is_file():
            return False
        validation = self._load_json(validation_path, {})
        index = self._load_json(index_path, {})
        if not (
            isinstance(validation, dict)
            and validation.get("schema_version") == "cash_ledger_validation.v1"
            and validation.get("status") == "valid"
            and validation.get("run_id") == run_id
            and validation.get("performance_claims") is False
            and validation.get("cash_ledger_status") in {"filled", "no_trade"}
            and isinstance(index, dict)
            and index.get("run_id") == run_id
            and isinstance(index.get("backtests"), list)
        ):
            return False
        candidate_id = str(validation.get("candidate_id") or "").strip()
        if not candidate_id:
            return False
        matching = [
            row
            for row in index["backtests"]
            if isinstance(row, dict)
            and row.get("backtest_id") == candidate_id
            and row.get("strategy_id") == candidate_id
            and row.get("result_type") == "cash_ledger_only"
            and row.get("performance_claims") is False
        ]
        if len(matching) != 1:
            return False
        try:
            candidate = self.registry.result_packages.require_candidate(
                run_id, candidate_id
            )
        except ResultPackageError:
            return False
        if candidate.get("candidate_id") != candidate_id:
            return False
        package = self.registry.result_packages.load_committed(run_id)
        canonical = [row for row in package["artifacts"] if row.get("artifact_type") == "canonical_result_bundle_json"]
        if len(canonical) > 1:
            raise ValueError("multiple committed canonical bundles")
        if canonical:
            path = self.registry.app_paths["root"] / canonical[0]["relative_path"]
            if path != snapshot / "canonical_result_bundle.json":
                raise ValueError("canonical bundle path differs")
            self.registry.result_packages.verify_artifact_path(run_id, path)
            bundle = self._load_json(path, {})
            if not isinstance(bundle, dict) or bundle.get("run_id") != run_id:
                raise ValueError("canonical bundle identity differs")
            if bundle.get("artifact_type") == "cash_spot_bundle":
                candidates = bundle.get("candidates")
                if (not isinstance(candidates, list)
                    or bundle.get("validation", {}).get("status") != "valid"
                    or len(candidates) != bundle.get("validation", {}).get("validated_candidates")
                    or {row.get("strategy_id") for row in candidates if isinstance(row, dict)} != {row.get("candidate_id") for row in package["candidates"]}
                    or any(not isinstance(row, dict) or row.get("result_type") != "cash_spot" for row in candidates)):
                    raise ValueError("cash canonical candidate identity differs")
                return False
        return True
