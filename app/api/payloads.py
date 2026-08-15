from __future__ import annotations

from pathlib import Path
from typing import Dict, Optional

from app.api.metrics_contract_payload import (  # noqa: F401
    METRICS_OVERVIEW_SCHEMA_VERSION,
)
from app.runtime.module_identity import (
    VALIDATION_WORKFLOW_CANONICAL,
    canonical_module_id,
)
from app.runtime.registry import AppRegistry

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
    ) -> Dict[str, str]:
        registry_entry = self.registry.load_registry_entry(run_id)
        module_name = canonical_module_id(
            module or str(registry_entry.get("module", ""))
        )
        created: Dict[str, str] = {}
        if module_name == "autorunner":
            from app.api.metrics_contract_payload import MetricsContractPayloadService

            created["metrics_overview"] = str(
                MetricsContractPayloadService(self.registry).ensure(run_id)
            )
            try:
                created["parameter_matrix"] = str(
                    self.ensure_parameter_matrix_payload(run_id)
                )
            except FileNotFoundError as exc:
                message = str(exc)
                if (
                    "at least two semantic parameter axes" not in message
                    and "portfolio parameter matrix requires at least two varied parameters"
                    not in message
                ):
                    raise
                created["parameter_matrix"] = "skipped: not a parameter-matrix run"
        elif module_name == VALIDATION_WORKFLOW_CANONICAL:
            created["wfa_dashboard"] = str(self.ensure_wfa_dashboard_payload(run_id))
        elif module_name == "statanalyser":
            created["statanalyser_summary"] = str(
                self.ensure_statanalyser_summary_payload(run_id)
            )
        created["ai_readable_output"] = str(
            self.ensure_ai_readable_output(run_id, module=module_name)
        )
        return created
