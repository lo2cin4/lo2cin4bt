from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from app.api.payloads import AppPayloadService
from app.api.service import AppAPIService
from app.runtime.detail_projection import _DetailProjectionMixin
from app.runtime.result_package import ResultPackageError


class _FailingRegistry:
    def __init__(self, root: Path):
        self.root = root
        self.calls: list[str] = []
        self.manifest = {
            "artifacts": [
                {
                    "artifact_type": "candidate_detail_json",
                    "path": str(root / "bad.json"),
                    "status": "ready",
                },
                {
                    "artifact_type": "candidate_detail_json",
                    "path": str(root / "good.json"),
                    "status": "ready",
                },
            ]
        }

    def load_artifact_manifest(self, _run_id: str) -> dict[str, Any]:
        return self.manifest

    def resolve_run_paths(self, _run_id: str) -> dict[str, Path]:
        return {"snapshot_dir": self.root}

    def verified_artifact_path(self, _run_id: str, item: dict[str, Any]) -> Path:
        path = Path(str(item.get("path") or ""))
        self.calls.append(path.name)
        if path.name == "bad.json":
            raise ResultPackageError("artifact_hash", path.name)
        return path


class _DetailProjectionHarness(_DetailProjectionMixin):
    def __init__(self, registry: _FailingRegistry):
        self.registry = registry
        self.writer_called = False
        # The current entrypoint probes the published detail index before
        # materializing a missing projection. This fixture has only raw sources.
        def missing_projection(*_args):
            raise ResultPackageError("artifact_locator", "fixture has no detail index")

        self.registry.result_packages = SimpleNamespace(
            require_candidate_artifact=missing_projection
        )
        for artifact in registry.manifest["artifacts"]:
            artifact["schema_version"] = "canonical_result_bundle.v1"

    def _write_backtest_detail_payloads(self, *_args: Any, **_kwargs: Any) -> list[Any]:
        self.writer_called = True
        return []


def test_tabular_reader_does_not_fallback_after_committed_artifact_tamper(
    tmp_path: Path,
) -> None:
    registry = _FailingRegistry(tmp_path)
    payloads = AppPayloadService(tmp_path, registry)  # type: ignore[arg-type]

    with pytest.raises(ResultPackageError, match="artifact_hash"):
        payloads._artifact_path("run-1", "candidate_detail_json")

    assert registry.calls == ["bad.json"]


def test_ai_reader_does_not_hide_committed_artifact_tamper(tmp_path: Path) -> None:
    registry = _FailingRegistry(tmp_path)
    payloads = AppPayloadService(tmp_path, registry)  # type: ignore[arg-type]

    with pytest.raises(ResultPackageError, match="artifact_hash"):
        payloads._committed_json_paths("run-1", tmp_path, registry.manifest)

    assert registry.calls == ["bad.json"]


@pytest.mark.parametrize(
    "probe",
    [
        lambda service: service._has_artifact_type("run-1", "candidate_detail_json"),
        lambda service: service._verified_artifact_named("run-1", "bad.json"),
        lambda service: service._artifact_existing_path(
            "run-1", "candidate_detail_json"
        ),
    ],
)
def test_service_reader_probes_propagate_committed_artifact_tamper(
    tmp_path: Path, probe: Any
) -> None:
    registry = _FailingRegistry(tmp_path)
    service = object.__new__(AppAPIService)
    service.registry = registry

    with pytest.raises(ResultPackageError, match="artifact_hash"):
        probe(service)

    assert registry.calls == ["bad.json"]


def test_detail_projection_does_not_skip_tampered_committed_artifact(
    tmp_path: Path,
) -> None:
    registry = _FailingRegistry(tmp_path)
    runtime = _DetailProjectionHarness(registry)

    with pytest.raises(ResultPackageError, match="artifact_hash"):
        runtime.materialize_backtest_detail("run-1", "candidate-1")

    assert registry.calls == ["bad.json"]
    assert runtime.writer_called is False
