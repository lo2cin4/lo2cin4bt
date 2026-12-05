from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

from .artifact_store import _ArtifactStoreMixin
from .data_lineage import _DataLineageMixin
from .detail_projection import _DetailProjectionMixin
from .registry_state import AppJobManager, _RegistryStateMixin
from .run_orchestration import _RunOrchestrationMixin
from .runtime_support import (
    INCLUDED_STRATEGY_EXAMPLE_FILENAMES,
    ensure_workspace_structure,
)
from .registry import AppRegistry

__all__ = [
    "AppJobManager",
    "AppRuntimeService",
    "INCLUDED_STRATEGY_EXAMPLE_FILENAMES",
]


class AppRuntimeService(
    _RunOrchestrationMixin,
    _DataLineageMixin,
    _ArtifactStoreMixin,
    _DetailProjectionMixin,
    _RegistryStateMixin,
):
    """Run managed app jobs and write registry/snapshot/manifests."""

    def run_selected_replay(self, plan, emit):
        from .selected_replay import SelectedReplayService, SelectedReplayError
        service = SelectedReplayService(self.registry)
        try:
            return service.execute(plan, emit)
        except SelectedReplayError as exc:
            if exc.code != 'financial_identity_mismatch':
                service._close_attempt(plan, status='unavailable', code=exc.code, detail=str(exc))
            return {'run_id':plan.source_run_id, 'status':'failed',
                    'failure':{'stage':'selected_replay', 'code':exc.code, 'message':str(exc)}}
        except Exception:
            service.cancel(plan, reason='Replay stopped before publication')
            raise

    def run_composition_config(self, config_path, emit):
        """Use the same scheduler lane; composition owns no worker pool."""
        from .composition_service import CompositionService, read_composition_job

        return CompositionService(self.registry).run(read_composition_job(Path(config_path)), emit)

    def __init__(
        self,
        repo_root: Path,
        logger: Optional[logging.Logger] = None,
        *,
        close_interrupted_runs: bool = False,
        app_server_session_id: Optional[str] = None,
        product_root: Path | None = None,
    ):
        self.repo_root = Path(repo_root).resolve()
        self.product_root = Path(product_root).resolve() if product_root is not None else self.repo_root
        self.logger = logger or logging.getLogger("lo2cin4bt.app.runtime")
        self.registry = AppRegistry(self.repo_root)
        self.workspace = ensure_workspace_structure(self.repo_root)
        self.app_server_session_id = str(app_server_session_id or "").strip()
        if close_interrupted_runs:
            closed = self.registry.fail_interrupted_runs(
                completed_at=self._now_iso(),
                message="Interrupted because the app process stopped before this run completed.",
                current_server_session_id=self.app_server_session_id or None,
            )
            if closed:
                self.logger.info(
                    "Closed %s interrupted app run(s) from a previous process", closed
                )
