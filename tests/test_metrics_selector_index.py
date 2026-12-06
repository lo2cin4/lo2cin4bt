import json
import os
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from app.api import create_app

from app.api.service import AppAPIService
from app.runtime.result_package import ResultPackageError
from backtester.EngineRequest_backtester import engine_request_hash


@pytest.fixture
def selector_run(tmp_path, monkeypatch):
    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda _: {})
    service = AppAPIService(tmp_path)
    run_id = "verified-selector"
    registry = service.registry
    paths = registry.build_run_paths(run_id)
    snapshot = paths["snapshot_dir"]
    requests, candidates = [], []
    for period in range(20):
        candidate_id = f"strategy-{period}"
        request = {
            "schema_version": "engine_request.v2",
            "contract_id": "lo2cin4bt.engine_request.v2",
            "request_id": candidate_id,
            "strategy": {"strategy_id": candidate_id},
            "workflow": {"resolved_parameters": {"period": period}},
            "data_requirements": {},
        }
        request["request_hash"] = engine_request_hash(request)
        requests.append(request)
        candidates.append({
            "strategy_id": candidate_id,
            "request_id": candidate_id,
            "request_hash": request["request_hash"],
            "source_bundle_id": "bundle",
            "source_content_hash": "source",
            "config": {"platform": {"display_label": "Simple matrix"}, "data": {}, "universe": {}},
            "run_validation": {"result_validation": {"status": "valid", "result_hash": "result"}},
        })
    canonical = {
        "schema_version": "canonical_result_bundle.v1",
        "contract_id": "lo2cin4bt.canonical_result_bundle.v1",
        "run_id": run_id,
        "artifact_type": "cash_spot_bundle",
        "candidate_count": 20,
        "validation": {"status": "valid", "validated_candidates": 20},
        "result_hashes": ["result"],
        "candidates": candidates,
    }
    bundle_path = snapshot / "canonical.json"
    request_path = snapshot / "requests.json"
    bundle_path.write_text(json.dumps(canonical), encoding="utf8")
    request_path.write_text(json.dumps(requests), encoding="utf8")
    registry.publish_result_package(
        run_id=run_id, workflow="parameter_matrix",
        candidates=[{"candidate_id": row["strategy_id"]} for row in candidates],
        artifacts=[
            {"path": bundle_path, "artifact_type": "canonical_result_bundle_json",
             "schema_version": "canonical_result_bundle.v1", "row_count": 1},
            {"path": request_path, "artifact_type": "engine_request_collection.v2",
             "schema_version": "engine_request.v2", "row_count": 20},
        ],
    )
    row = {"run_id": run_id, "status": "completed", "config_filename": "matrix.json", "module": "autorunner"}
    registry.write_registry_entry(row)
    return service, row, paths, bundle_path, request_path


def test_selector_projection_is_compact_and_shared_by_concurrent_readers(selector_run):
    service, _, _, _, _ = selector_run
    with (
        patch.object(service, "_metrics_navigation_catalog", wraps=service._metrics_navigation_catalog) as catalog,
        patch.object(service.registry.result_packages, "read_verified_json_bytes",
                     wraps=service.registry.result_packages.read_verified_json_bytes) as verified,
        ThreadPoolExecutor(max_workers=4) as workers,
    ):
        lists = list(workers.map(lambda _: service.metrics_runs(), range(4)))
        assert catalog.call_count == 1
        assert verified.call_count == 2
        assert all(rows == lists[0] for rows in lists)
        projected = lists[0][0]
        assert projected["candidate_count"] == 20
        assert projected["strategy_summary"]["display_label"] == "Simple matrix"
        assert {"navigation_candidates", "single_candidate_parameters",
                "dataloader_config", "backtester_config", "wfa_config"}.isdisjoint(projected)
        projected["strategy_summary"]["display_label"] = "caller edit"
        assert service.metrics_runs()[0]["strategy_summary"]["display_label"] == "Simple matrix"


@pytest.mark.parametrize("authority", ["requests", "canonical", "commit"])
def test_selector_rejects_changed_files_even_when_size_and_mtime_are_preserved(selector_run, authority):
    service, _, paths, bundle_path, request_path = selector_run
    assert service.metrics_runs()[0]["candidate_count"] == 20
    path, before, after = {
        "requests": (request_path, b'"period": 0', b'"period": 9'),
        "canonical": (bundle_path, b'"Simple matrix"', b'"Another label"'),
        "commit": (paths["result_package"], b'"committed"', b'"invalidxx"'),
    }[authority]
    # Change real fixture bytes without altering file length, then restore mtime.
    stat = path.stat()
    content = path.read_bytes()
    assert before in content and len(before) == len(after)
    path.write_bytes(content.replace(before, after, 1))
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert path.stat().st_mtime_ns == stat.st_mtime_ns
    assert path.stat().st_size == stat.st_size
    with pytest.raises(ResultPackageError):
        service.metrics_runs()
    with pytest.raises(ResultPackageError):
        service.metrics_runs()


def test_selector_invalidates_on_snapshot_addition_and_registry_state(selector_run):
    service, row, paths, _, _ = selector_run
    with patch.object(service, "_metrics_navigation_catalog", wraps=service._metrics_navigation_catalog) as catalog:
        assert service.metrics_runs()[0]["candidate_count"] == 20
        assert catalog.call_count == 1
        service.registry.write_snapshot_file(row["run_id"], "backtest_result_index.json", {})
        assert service.metrics_runs()[0]["candidate_count"] == 20
        assert catalog.call_count == 2
        service.registry.write_registry_entry({**row, "completed_at": "2026-12-06T10:00:00Z"})
        assert service.metrics_runs()[0]["completed_at"] == "2026-12-06T10:00:00Z"
        assert catalog.call_count == 3
        service.registry.write_registry_entry({**row, "status": "running"})
        assert service.metrics_runs() == []
        assert catalog.call_count == 3
    assert paths["snapshot_dir"].is_dir()


def test_selector_rejects_removed_authority(selector_run):
    service, _, _, _, request_path = selector_run
    assert service.metrics_runs()[0]["candidate_count"] == 20
    request_path.rename(request_path.with_suffix(".quarantine"))
    with pytest.raises(ResultPackageError):
        service.metrics_runs()

def test_selector_prewarm_does_not_block_app_startup(tmp_path, monkeypatch):
    started, release, finished = Event(), Event(), Event()

    def prewarm(_service):
        started.set()
        release.wait(timeout=10)
        finished.set()

    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda _: {})
    monkeypatch.setattr(AppAPIService, "prewarm_metrics_selector", prewarm)
    app = create_app(tmp_path)
    assert not started.is_set()
    with TestClient(app):
        try:
            assert started.wait(timeout=5)
            assert not finished.is_set()
        finally:
            release.set()
        assert finished.wait(timeout=5)
