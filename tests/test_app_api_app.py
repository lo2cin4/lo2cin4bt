import hashlib
from pathlib import Path
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Callable
import importlib

import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.api.backtest_detail_contract import BacktestDetailUnavailableError
from app.api.candidate_detail_contract import CandidateDetailContractError
from app.api.scheduler import JOB_WEIGHTS
from app.api.service import AppAPIService
from tests.support.app_api_contract_fixtures import (
    build_portfolio_contract_run,
    build_wfa_contract_run,
)


REPO_ROOT = Path(__file__).resolve().parents[1]


def test_missing_metrics_run_returns_not_found(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    client = TestClient(create_app(tmp_path))

    response = client.get("/api/app/metrics/missing-run/overview")

    assert response.status_code == 404
    assert "PlotBundle index not found" in response.json()["detail"]
    assert not (
        tmp_path / "outputs" / "app" / "chart_payloads" / "missing-run"
    ).exists()
    assert not (tmp_path / "outputs" / "app" / "run_snapshots" / "missing-run").exists()


def test_decorate_run_loads_canonical_strategy_snapshot_for_selector_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    run_id = "20260713_622d003ff9ee"
    snapshot_dir = service.registry.build_run_paths(run_id)["snapshot_dir"]
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    (snapshot_dir / "strategy_run.json").write_text(
        json.dumps(
            {
                "schema_version": "strategy_run",
                "platform": {
                    "strategy_mode_id": "multi_asset_portfolio",
                    "workflow_id": "parameter_matrix",
                    "run_type": "example",
                    "display_label": "BTC-USD | Monthly Nth Weekday Same Session | Coinbase | Example",
                },
                "data": {
                    "provider": "coinbase",
                    "bar_time": {
                        "schema_version": "bar_time_contract.v1",
                        "contract_id": "lo2cin4bt.bar_time_contract.v1",
                        "session_model": {
                            "calendar_id": "CRYPTO_24_7",
                            "timezone": "UTC",
                            "session_scope": "24x7",
                            "session_label_policy": "utc_date",
                            "non_session_bar_policy": "reject",
                        },
                        "timestamp_model": {
                            "time_standard": "UTC",
                            "precision": "nanosecond",
                            "clock": "historical_available_time",
                            "ordering": "available_time_then_event_time_then_external_execution_sequence_then_lifecycle_stage_then_stream_id_then_source_sequence",
                        },
                        "price_model": {
                            "price_basis": "raw",
                            "corporate_action_policy": "separate_events",
                        },
                        "streams": [
                            {
                                "stream_id": "execution_daily",
                                "role": "execution",
                                "source": {
                                    "kind": "external",
                                    "provider_id": "coinbase",
                                },
                                "bar_spec": {
                                    "aggregation": "time",
                                    "step": 1,
                                    "unit": "day",
                                    "price_type": "last",
                                    "alignment": "session_open",
                                },
                                "timestamp_semantics": {
                                    "timestamp_convention": "bar_close",
                                    "interval_boundary": "left_open_right_closed",
                                    "bar_open_time_column": "bar_open_timestamp",
                                    "bar_close_time_column": "bar_close_timestamp",
                                    "available_time_column": "available_timestamp",
                                    "session_label_column": "session_label",
                                    "availability_policy": "bar_close",
                                },
                            }
                        ],
                    },
                    "stream_binding": {
                        "execution_stream_id": "execution_daily",
                        "decision_stream_id": "execution_daily",
                    },
                },
                "universe": {"symbols": ["BTC-USD"]},
            }
        ),
        encoding="utf-8",
    )

    payload = service._decorate_run(  # noqa: SLF001 - selector identity contract.
        {"module": "autorunner", "run_id": run_id, "config_filename": "strategy.json"}
    )

    assert payload["display_label"] == (
        "2026-07-13 | BTC-USD | Monthly Nth Weekday Same Session | Parameter Matrix | run 622d00"
    )
    assert payload["identity"]["asset"] == "BTC-USD"
    assert payload["identity"]["concept_display"] == "Monthly Nth Weekday Same Session"


def test_decorate_run_rejects_corrupt_strategy_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    run_id = "corrupt_strategy_snapshot"
    snapshot_dir = service.registry.build_run_paths(run_id)["snapshot_dir"]
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    (snapshot_dir / "strategy_run.json").write_text("{bad json", encoding="utf-8")

    with pytest.raises(ValueError, match="strategy_run.json"):
        service._decorate_run(  # noqa: SLF001
            {
                "module": "autorunner",
                "run_id": run_id,
                "config_filename": "strategy.json",
            }
        )


def test_decorate_run_rejects_noncanonical_strategy_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    run_id = "invalid_strategy_snapshot"
    snapshot_dir = service.registry.build_run_paths(run_id)["snapshot_dir"]
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    (snapshot_dir / "strategy_run.json").write_text(
        json.dumps({"schema_version": "legacy_strategy"}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="canonical strategy_run"):
        service._decorate_run(  # noqa: SLF001
            {
                "module": "autorunner",
                "run_id": run_id,
                "config_filename": "strategy.json",
            }
        )


def test_scheduler_rejects_unreadable_config_before_queueing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    config = tmp_path / "workspace" / "runs" / "broken.json"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text("{bad json", encoding="utf-8")

    with pytest.raises(ValueError, match="broken.json"):
        service.scheduler.submit_batch("autorunner", [str(config)])


def test_scheduler_rejects_non_object_config_before_queueing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    config = tmp_path / "workspace" / "runs" / "array.json"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text("[]", encoding="utf-8")

    with pytest.raises(ValueError, match="JSON object"):
        service.scheduler.submit_batch("autorunner", [str(config)])


def test_app_api_routes_smoke() -> None:
    client = TestClient(create_app(REPO_ROOT))

    health = client.get("/api/app/health")
    assert health.status_code == 200
    assert health.json()["server_session_id"].startswith("app-")
    command_center = client.get("/api/app/command-center")
    assert command_center.status_code == 200
    assert "successful_runs" in command_center.json()
    assert (
        command_center.json()["server_session_id"] == health.json()["server_session_id"]
    )

    wfa_runs = client.get("/api/app/wfa/runs")
    assert wfa_runs.status_code == 200
    rows = wfa_runs.json()
    if rows:
        dashboard = client.get(f"/api/app/wfa/{rows[0]['run_id']}/dashboard")
        assert dashboard.status_code == 200

    configs = client.get("/api/app/run-center/configs")
    assert configs.status_code == 200
    payload = configs.json()
    assert "autorunner" in payload
    assert "wfa" in payload
    assert "statanalyser" in payload


def test_command_center_exposes_all_successful_runs_not_only_recent_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    for index in range(12):
        service.registry.write_registry_entry(
            {
                "run_id": f"run-{index:02d}",
                "module": "autorunner",
                "status": "completed",
                "config_filename": f"strategy-{index:02d}.json",
                "created_at": f"2026-08-13T00:{index:02d}:00+08:00",
            }
        )

    payload = service.command_center()

    assert len(payload["successful_runs"]) == 12
    assert "recent_runs" not in payload
    assert "recent_successful_runs" not in payload["resource_snapshot"]
    assert "recent_failed_runs" not in payload["resource_snapshot"]


def test_autorunner_loader_uses_current_provider_capability_preflight() -> None:
    source = (
        Path(__file__).resolve().parents[1] / "autorunner" / "DataLoader_autorunner.py"
    ).read_text(encoding="utf-8")
    assert "provider_timeframe_capability(spec)" in source
    assert "_validate_provider_request" not in source


def test_command_center_is_no_store_and_restarted_app_has_no_stale_active_batches(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = tmp_path / "repo"
    first_app = create_app(repo)
    first_service: AppAPIService = first_app.state.app_service
    TestClient(first_app)
    runtime_started = threading.Event()
    release_runtime = threading.Event()

    def interrupted_run(
        _config_path: str,
        _emit: Callable[[str, str], None],
    ) -> dict[str, str]:
        runtime_started.set()
        release_runtime.wait(timeout=5)
        return {"run_id": "stale_batch_run", "status": "completed"}

    monkeypatch.setattr(
        first_service.runtime,
        "run_autorunner_config",
        interrupted_run,
    )
    config = repo / "workspace" / "runs" / "case.json"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text("{}", encoding="utf-8")

    batch = first_service.scheduler.submit_batch("autorunner", [str(config)])
    assert runtime_started.wait(timeout=2)
    running_job = batch["jobs"][0]
    run_id = "stale_batch_run"
    registry_payload = {
        "run_id": run_id,
        "module": "autorunner",
        "entrypoint": "app-run-center",
        "status": "running",
        "created_at": "2026-06-30T19:29:44+08:00",
        "completed_at": None,
        "error_count": 0,
    }
    from app.runtime.process_owner import current_owner

    registry_payload.update(current_owner())
    registry_payload.update(owner_type="app_server", server_session_id=first_service.server_session_id)
    registry_payload["owner_process_started_at"] -= 1  # Same PID, ended incarnation.
    first_service.registry.write_registry_entry(registry_payload)
    first_service.registry.write_stage_status(
        run_id,
        {
            "run_id": run_id,
            "module": "autorunner",
            "status": "running",
            "current_stage": "backtester",
            "stages": [
                {
                    "stage": "config_validation",
                    "status": "completed",
                    "optional": False,
                    "message": "ok",
                },
                {
                    "stage": "dataloader",
                    "status": "completed",
                    "optional": False,
                    "message": "ok",
                },
                {
                    "stage": "backtester",
                    "status": "running",
                    "optional": False,
                    "message": "still computing",
                },
            ],
        },
    )
    with first_service.scheduler._lock:  # noqa: SLF001 - regression harness inspects in-memory scheduler state.
        live_job = first_service.scheduler._locate_job(
            batch["batch_id"], running_job["job_id"]
        )  # noqa: SLF001
        assert live_job is not None
        live_job["status"] = "running"
        live_job["stage"] = "backtester"
        live_job["run_id"] = run_id

    try:
        restarted_client = TestClient(create_app(repo))
        response = restarted_client.get("/api/app/command-center")

        assert response.status_code == 200
        assert response.headers["Cache-Control"] == "no-store, max-age=0"
        assert response.headers["Pragma"] == "no-cache"
        assert response.json()["active_batches"] == []
        assert response.json()["server_session_id"].startswith("app-")
        failed_entry = (
            restarted_client.app.state.app_service.registry.load_registry_entry(run_id)
        )
        assert failed_entry["status"] == "failed"
        assert failed_entry["failure"]["error_code"] == "interrupted_orphan_session"
        assert failed_entry["errors"] == [
            "Interrupted because the app process stopped before this run completed."
        ]
    finally:
        release_runtime.set()


def test_registry_list_runs_prunes_missing_registry_entries(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    service = AppAPIService(repo)
    latest_runs_path = repo / "outputs" / "app" / "latest_runs.json"
    latest_runs_path.parent.mkdir(parents=True, exist_ok=True)
    latest_runs_path.write_text(
        """
        [
          {
            "run_id": "missing_registry_run",
            "module": "autorunner",
            "status": "completed",
            "created_at": "2026-07-04T19:00:00+08:00",
            "config_filename": "ghost.json"
          }
        ]
        """.strip(),
        encoding="utf-8",
    )

    rows = service.registry.list_runs()

    assert rows == []
    assert latest_runs_path.read_text(encoding="utf-8").strip() == "[]"


def test_registry_parallel_writes_rebuild_complete_latest_runs_cache(
    tmp_path: Path,
) -> None:
    service = AppAPIService(tmp_path)

    def write_run(index: int) -> None:
        service.registry.write_registry_entry(
            {
                "run_id": f"parallel-run-{index}",
                "module": "autorunner",
                "status": "completed",
                "created_at": f"2026-07-13T23:00:{index:02d}+08:00",
                "config_filename": f"strategy-{index}.json",
            }
        )

    with ThreadPoolExecutor(max_workers=8) as executor:
        list(executor.map(write_run, range(8)))

    latest_runs_path = service.registry.app_paths["latest_runs"]
    latest_runs_path.write_text(
        json.dumps(json.loads(latest_runs_path.read_text(encoding="utf-8"))[:4]),
        encoding="utf-8",
    )

    rows = service.registry.list_runs(module="autorunner")
    cached = json.loads(latest_runs_path.read_text(encoding="utf-8"))

    assert len(rows) == 8
    assert len(cached) == 8
    assert {row["run_id"] for row in rows} == {
        f"parallel-run-{index}" for index in range(8)
    }


def test_parameter_matrix_cannot_submit_shortlist_to_wfa() -> None:
    client = TestClient(create_app(REPO_ROOT))

    response = client.post(
        "/api/app/metrics/example-run/parameter-matrix/send-to-wfa",
        json={"candidate_rows": [{"params": {"vix_max": 33}}]},
    )

    assert response.status_code in {404, 405}


def test_workspace_target_path_maps_run_center_config_folders(tmp_path: Path) -> None:
    service = AppAPIService(tmp_path)

    assert (
        service.workspace_target_path("autorunner")
        == tmp_path.resolve() / "workspace" / "runs"
    )
    assert (
        service.workspace_target_path("wfa") == tmp_path.resolve() / "workspace" / "wfa"
    )
    assert (
        service.local_folder_target_path("autorunner-output")
        == tmp_path.resolve() / "outputs" / "app" / "run_snapshots"
    )
    assert (
        service.local_folder_target_path("wfa-output")
        == tmp_path.resolve() / "outputs" / "app" / "run_snapshots"
    )


def test_app_service_prewarms_rust_batch_helpers(monkeypatch, tmp_path: Path) -> None:
    calls = []

    def fake_prewarm(service_names=None):
        names = list(service_names or [])
        calls.append(names)
        return {name: "ready" for name in names}

    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    monkeypatch.setattr(bridge, "prewarm_rust_batch_services", fake_prewarm)

    service = AppAPIService(tmp_path)

    assert calls == [
        [
            "signal_timeline_batch",
            "calendar_same_session_batch",
            "calendar_overlay_batch",
            "reset_timer_batch",
            "daily_rank_batch",
            "metrics_parquet",
        ]
    ]
    expected_status = {
        "status": "ready",
        "error": "",
        "services": {name: "ready" for name in calls[0]},
    }
    assert service.rust_batch_services == expected_status
    assert service.command_center()["rust_batch_services"] == expected_status

    with pytest.raises(ValueError):
        service.workspace_target_path("unknown")


def test_app_service_exposes_failed_rust_prewarm(monkeypatch, tmp_path: Path) -> None:
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    monkeypatch.setattr(
        bridge,
        "prewarm_rust_batch_services",
        lambda service_names=None: {"metrics_parquet": "unavailable"},
    )

    service = AppAPIService(tmp_path)

    assert service.rust_batch_services["status"] == "failed"
    assert "missing=" in service.rust_batch_services["error"]


def test_output_target_path_opens_latest_artifact_folder(tmp_path: Path) -> None:
    service = AppAPIService(tmp_path)
    run_id = "20260516_example"
    artifact_path = (
        tmp_path
        / "outputs"
        / "app"
        / "run_snapshots"
        / run_id
        / "managed_artifacts"
        / "portfolio"
        / "result.parquet"
    )
    artifact_path.parent.mkdir(parents=True, exist_ok=True)
    artifact_path.write_bytes(b"PAR1")
    service.registry.write_registry_entry(
        {
            "run_id": run_id,
            "module": "autorunner",
            "status": "completed",
            "created_at": "2026-05-16T01:00:00+08:00",
            "config_filename": "example.json",
        }
    )
    service.registry.publish_result_package(
        run_id=run_id,
        workflow="single",
        candidates=[],
        artifacts=[
            {
                "path": artifact_path,
                "artifact_type": "portfolio_equity_curve_parquet",
                "schema_version": "portfolio_equity_curve.v1",
                "row_count": 0,
            }
        ],
    )

    assert service.local_folder_target_path("autorunner-output") == artifact_path.parent


def test_preferred_artifact_folder_rejects_corrupt_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    run_id = "corrupt_manifest"
    manifest_path = service.registry.result_packages.commit_path(run_id)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text("{bad json", encoding="utf-8")

    with pytest.raises(ValueError, match="package_schema"):
        service._preferred_artifact_folder(run_id, "autorunner")  # noqa: SLF001


def test_wfa_runs_include_failed_only_with_renderable_current_report(monkeypatch):
    from types import SimpleNamespace
    from app.api.service import AppAPIService

    service = object.__new__(AppAPIService)
    rows = [{"run_id": name, "status": status} for name, status in (
        ("failed_report", "failed"), ("failed_empty", "failed"),
        ("failed_old", "failed"), ("running", "running"), ("complete", "completed"),
    )]
    service.registry = SimpleNamespace(list_runs=lambda **_: rows)
    monkeypatch.setattr(service, "_has_renderable_wfa", lambda run: run != "failed_empty")
    monkeypatch.setattr(service, "_has_current_time_context", lambda run: run != "failed_old")
    monkeypatch.setattr(service, "_decorate_run", lambda row: dict(row))
    assert service.wfa_runs() == [rows[0], rows[4]]


def test_renderable_wfa_requires_canonical_parquet_artifact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    run_id = "stale_wfa_cache"
    payload_dir = service.registry.build_run_paths(run_id)["chart_payload_dir"]
    (payload_dir / "wfa_dashboard_payload.json").write_text("{}", encoding="utf-8")

    assert service._has_renderable_wfa(run_id) is False  # noqa: SLF001


def test_heatmap_axes_require_canonical_execution_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    run_id = "legacy_heatmap_inference"
    snapshot_dir = service.registry.build_run_paths(run_id)["snapshot_dir"]
    (snapshot_dir / "backtest_result_index.json").write_text(
        json.dumps(
            {
                "backtests": [
                    {"semantic_combo": {"lookback": 20, "threshold": 0.5}},
                ]
            }
        ),
        encoding="utf-8",
    )

    assert service._has_heatmap_axes(run_id) is False  # noqa: SLF001


def test_heatmap_axes_reject_corrupt_execution_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    run_id = "corrupt_execution_plan"
    snapshot_dir = service.registry.build_run_paths(run_id)["snapshot_dir"]
    (snapshot_dir / "execution_plan.json").write_text("{bad json", encoding="utf-8")

    with pytest.raises(ValueError, match="execution_plan.json"):
        service._has_heatmap_axes(run_id)  # noqa: SLF001


def test_parameter_review_store_rejects_non_object_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    path = service._parameter_review_templates_path()  # noqa: SLF001
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("[]", encoding="utf-8")

    with pytest.raises(ValueError, match="JSON object"):
        service._load_parameter_review_template_store()  # noqa: SLF001


def test_workspace_open_route_uses_service(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    called: dict[str, str] = {}

    def fake_open(self: AppAPIService, target: str) -> dict[str, str]:
        called["target"] = target
        return {
            "status": "opened",
            "target": target,
            "path": str(tmp_path / "workspace" / "runs"),
            "opener": "test",
        }

    monkeypatch.setattr(AppAPIService, "open_workspace_target", fake_open)
    client = TestClient(create_app(tmp_path))

    response = client.post("/api/app/workspace/open", json={"target": "autorunner"})

    assert response.status_code == 200
    assert response.json()["opener"] == "test"
    assert called["target"] == "autorunner"


def test_folder_open_route_accepts_output_targets(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    called: dict[str, str] = {}

    def fake_open(self: AppAPIService, target: str) -> dict[str, str]:
        called["target"] = target
        return {
            "status": "opened",
            "target": target,
            "path": str(tmp_path / "outputs" / "app"),
            "opener": "test",
        }

    monkeypatch.setattr(AppAPIService, "open_local_folder_target", fake_open)
    client = TestClient(create_app(tmp_path))

    response = client.post("/api/app/folders/open", json={"target": "wfa-output"})

    assert response.status_code == 200
    assert response.json()["path"].endswith(str(Path("outputs") / "app"))
    assert called["target"] == "wfa-output"


def test_batch_route_rejects_config_paths_outside_workspace(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "outside.json"
    outside.write_text("{}", encoding="utf-8")
    client = TestClient(create_app(repo))

    response = client.post(
        "/api/app/batches",
        json={"module": "autorunner", "config_paths": [str(outside)]},
    )

    assert response.status_code == 400
    assert "escaped repo workspace" in response.json()["detail"]


def test_batch_route_rejects_wrong_module_workspace(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    wfa_config = repo / "workspace" / "wfa" / "case.json"
    wfa_config.parent.mkdir(parents=True)
    wfa_config.write_text("{}", encoding="utf-8")
    client = TestClient(create_app(repo))

    response = client.post(
        "/api/app/batches",
        json={"module": "autorunner", "config_paths": [str(wfa_config)]},
    )

    assert response.status_code == 400
    assert "autorunner batch config must be under" in response.json()["detail"]


def test_batch_route_rejects_legacy_config_alias_filename(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    config = repo / "workspace" / "runs" / "strategy-run-case.json"
    legacy_alias = repo / "workspace" / "runs" / "strategy-run-v2-case.json"
    config.parent.mkdir(parents=True)
    config.write_text("{}", encoding="utf-8")
    client = TestClient(create_app(repo))

    response = client.post(
        "/api/app/batches",
        json={"module": "autorunner", "config_paths": [str(legacy_alias)]},
    )

    assert response.status_code == 400
    assert (
        "Legacy config alias strategy-run-v2-* is no longer accepted"
        in response.json()["detail"]
    )


def test_batch_route_rejects_non_json_config(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    config = repo / "workspace" / "runs" / "case.txt"
    config.parent.mkdir(parents=True)
    config.write_text("{}", encoding="utf-8")
    client = TestClient(create_app(repo))

    response = client.post(
        "/api/app/batches",
        json={"module": "autorunner", "config_paths": [str(config)]},
    )

    assert response.status_code == 400
    assert "must be a .json file" in response.json()["detail"]


def test_mixed_batch_module_uses_repo_relative_config_root(tmp_path: Path) -> None:
    repo = tmp_path / "workspace" / "wfa" / "repo"
    run_config = repo / "workspace" / "runs" / "case.json"
    run_config.parent.mkdir(parents=True)
    run_config.write_text("{}", encoding="utf-8")
    client = TestClient(create_app(repo))

    response = client.post(
        "/api/app/batches",
        json={"module": "mixed", "config_paths": [str(run_config)]},
    )

    assert response.status_code == 200
    assert response.json()["jobs"][0]["module"] == "autorunner"


def test_batch_cancel_route_stops_running_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    repo = tmp_path / "repo"
    config = repo / "workspace" / "runs" / "case.json"
    config.parent.mkdir(parents=True)
    config.write_text("{}", encoding="utf-8")
    app = create_app(repo)
    service: AppAPIService = app.state.app_service
    cleanup_paths: dict[str, Path] = {}

    def slow_run(_config_path: str, emit: Callable[[str, str], None]) -> dict[str, str]:
        run_id = "cancel-test"
        emit("backtester", "started")
        time.sleep(0.2)
        paths = service.registry.build_run_paths(run_id)
        cleanup_paths.update(paths)
        service.registry.write_registry_entry(
            {
                "run_id": run_id,
                "module": "autorunner",
                "status": "running",
                "created_at": "2026-06-27T00:00:00+08:00",
            }
        )
        service.registry.write_snapshot_file(
            run_id, "partial.json", {"status": "partial"}
        )
        return {"run_id": run_id, "status": "completed"}

    monkeypatch.setattr(service.runtime, "run_autorunner_config", slow_run)
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    cancel_calls = {"count": 0}

    def fake_cancel_active_rust_work() -> None:
        cancel_calls["count"] += 1

    monkeypatch.setattr(bridge, "cancel_active_rust_work", fake_cancel_active_rust_work)
    client = TestClient(app)

    started = client.post(
        "/api/app/batches",
        json={"module": "autorunner", "config_paths": [str(config)]},
    )
    assert started.status_code == 200
    batch_id = started.json()["batch_id"]

    batch = started.json()
    for _ in range(20):
        batch = client.get(f"/api/app/batches/{batch_id}").json()
        if batch["jobs"][0]["status"] == "running":
            break
        time.sleep(0.05)
    else:
        pytest.fail("batch did not start running before cancellation test timeout")

    canceled = client.post(f"/api/app/batches/{batch_id}/cancel")
    assert canceled.status_code == 200
    assert canceled.json()["jobs"][0]["cancel_requested"] is True
    assert cancel_calls["count"] == 1

    for _ in range(20):
        batch = client.get(f"/api/app/batches/{batch_id}").json()
        if batch["status"] == "canceled":
            break
        time.sleep(0.05)

    assert batch["status"] == "canceled"
    assert batch["jobs"][0]["status"] == "canceled"
    assert not cleanup_paths["run_registry"].exists()
    assert not cleanup_paths["snapshot_dir"].exists()


def test_stale_cancel_requested_job_waits_for_worker_exit_before_cleanup(
    tmp_path: Path, monkeypatch
) -> None:
    repo = tmp_path / "repo"
    config = repo / "workspace" / "runs" / "case.json"
    config.parent.mkdir(parents=True)
    config.write_text("{}", encoding="utf-8")
    app = create_app(repo)
    service: AppAPIService = app.state.app_service
    client = TestClient(app)
    release_runtime = threading.Event()

    def blocked_runtime(config_path, emit):
        release_runtime.wait(timeout=5)
        return {"status": "completed", "run_id": None}

    monkeypatch.setattr(service.runtime, "run_autorunner_config", blocked_runtime)

    batch = service.scheduler.submit_batch("autorunner", [str(config)])
    batch_id = batch["batch_id"]
    job_id = batch["jobs"][0]["job_id"]
    run_id = "stale-cancel-test"
    run_paths = service.registry.build_run_paths(run_id)
    run_paths["run_registry"].parent.mkdir(parents=True, exist_ok=True)
    service.registry.write_registry_entry(
        {
            "run_id": run_id,
            "module": "autorunner",
            "status": "running",
            "created_at": "2026-06-30T20:00:00+08:00",
        }
    )
    service.registry.write_snapshot_file(run_id, "partial.json", {"status": "partial"})

    with service.scheduler._lock:  # noqa: SLF001 - regression harness mutates in-memory scheduler state.
        live_job = service.scheduler._locate_job(batch_id, job_id)  # noqa: SLF001
        assert live_job is not None
        live_job["status"] = "running"
        live_job["stage"] = "backtester"
        live_job["run_id"] = run_id
        live_job["cancel_requested"] = True
        live_job["cancel_requested_at"] = "2026-06-30T20:00:00+08:00"
        live_job["updated_at"] = "2026-06-30T20:00:00+08:00"
        live_job["started_at"] = "2026-06-30T20:00:00+08:00"
        live_job["logs"] = ["[cancel_requested] Stop requested by user"]
        service.scheduler._batches[batch_id]["status"] = "running"  # noqa: SLF001

    response = client.get(f"/api/app/batches/{batch_id}")

    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "running"
    assert payload["jobs"][0]["status"] == "running"
    assert payload["jobs"][0]["cancel_requested"] is True
    assert payload["jobs"][0]["process"]["exit_observed"] is False
    assert payload["jobs"][0]["resources"]["capacity_held"] is True
    assert run_paths["run_registry"].exists()
    assert run_paths["snapshot_dir"].exists()

    release_runtime.set()
    for _ in range(100):
        payload = client.get(f"/api/app/batches/{batch_id}").json()
        if payload["status"] == "canceled":
            break
        time.sleep(0.02)
    else:
        pytest.fail("canceled worker did not close after runtime exit")

    assert payload["jobs"][0]["process"]["exit_observed"] is True
    assert payload["jobs"][0]["resources"]["capacity_held"] is False
    assert not run_paths["run_registry"].exists()
    assert not run_paths["snapshot_dir"].exists()


def test_existing_metrics_overview_payload_contract_smoke(tmp_path: Path) -> None:
    metrics_service, _payloads, _registry, selected_run_id = (
        build_portfolio_contract_run(tmp_path)
    )
    metrics_service.ensure(selected_run_id)
    service = AppAPIService(tmp_path)
    payload = service.metrics_overview(selected_run_id)

    assert payload["run_id"] == selected_run_id
    assert isinstance(payload.get("rows"), list)
    assert isinstance(payload.get("series"), list)
    assert isinstance(payload.get("categories"), dict)
    assert isinstance(payload.get("available_categories"), list)
    assert "strategy_summary" in payload
    assert "benchmark_series" in payload


def test_metrics_run_discovery_rejects_legacy_parquet_without_plot_bundle_contract(
    tmp_path: Path,
) -> None:
    service = AppAPIService(tmp_path)
    run_id = "legacy-metrics-run"
    paths = service.registry.build_run_paths(run_id)
    paths["chart_payload_dir"].mkdir(parents=True, exist_ok=True)
    paths["chart_payload_dir"].joinpath("asset_curve_compare.json").write_text(
        json.dumps({"schema_version": "chart_payload.v1", "series": []}),
        encoding="utf-8",
    )

    assert service._has_metrics_renderable_output(run_id) is False


def test_metrics_run_discovery_accepts_current_projected_contract(
    tmp_path: Path,
) -> None:
    service = AppAPIService(tmp_path)
    run_id = "current-metrics-run"
    payload_path = (
        service.registry.build_run_paths(run_id)["chart_payload_dir"]
        / "metrics_overview_payload.json"
    )
    payload_path.parent.mkdir(parents=True, exist_ok=True)
    payload_path.write_text(
        '{"schema_version":"metrics_overview_index.v1",'
        '"contract_id":"lo2cin4bt.metrics_overview_index.v1"}',
        encoding="utf-8",
    )
    service.registry.publish_result_package(
        run_id=run_id,
        workflow="single",
        candidates=[],
        artifacts=[
            {
                "path": payload_path,
                "artifact_type": "metrics_overview_payload_json",
                "schema_version": "metrics_overview_index.v1",
                "row_count": 1,
            }
        ],
    )

    assert service._has_metrics_renderable_output(run_id) is True


def test_existing_parameter_matrix_payload_contract_smoke(tmp_path: Path) -> None:
    metrics_service, _payloads, _registry, run_id = build_portfolio_contract_run(
        tmp_path
    )
    metrics_service.ensure(run_id)
    service = AppAPIService(tmp_path)
    payload = service.parameter_matrix(run_id)

    assert isinstance(payload.get("rows"), list)
    assert isinstance(payload.get("shortlist_rows"), list)
    assert isinstance(payload.get("cluster_summary"), list)
    assert isinstance(payload.get("parameter_importance"), list)
    assert isinstance(payload.get("param_axes"), list)
    assert isinstance(payload.get("axis_values"), dict)
    assert isinstance(payload.get("search_source_options"), list)
    assert "study_summary" in payload
    assert "default_x_axis" in payload
    assert "default_y_axis" in payload
    assert isinstance(payload.get("objectives"), list)
    assert isinstance(payload.get("aggregation_modes"), list)


def test_candidate_detail_uses_persisted_matrix_without_forced_rebuild() -> None:
    from types import SimpleNamespace

    service = object.__new__(AppAPIService)
    service._cash_ledger_projection = lambda _run_id, _candidate_id=None: None  # noqa: SLF001
    calls = []
    persisted = {"rows": [{"backtest_id": "candidate-1"}]}
    service.payloads = SimpleNamespace(
        load_persisted_parameter_matrix_payload=lambda run_id: calls.append(run_id)
        or persisted
    )
    service.candidate_detail_contract = SimpleNamespace(
        load=lambda run_id, candidate_id, matrix: {
            "run_id": run_id,
            "candidate_id": candidate_id,
            "same_matrix": matrix is persisted,
        }
    )

    result = service.parameter_matrix_candidate_detail("run-1", "candidate-1")

    assert result["same_matrix"] is True
    assert calls == ["run-1"]


def test_candidate_detail_raw_route_streams_original_bytes_with_identity_headers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    app = create_app(tmp_path)
    service: AppAPIService = app.state.app_service
    artifact_path = tmp_path / "candidate-detail.json"
    content = b'{"candidate_id":"candidate-1","complete":true}'
    artifact_path.write_bytes(content)
    descriptor = {
        "candidate_id": "candidate-1",
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "content_hash": "sha256:" + hashlib.sha256(content).hexdigest(),
        "byte_count": len(content),
    }
    monkeypatch.setattr(
        service,
        "parameter_matrix_candidate_detail_download",
        lambda _run_id, _candidate_id: (artifact_path, descriptor),
    )

    response = TestClient(app).get(
        "/api/app/metrics/run-1/parameter-matrix/candidates/candidate-1/detail/raw"
    )

    assert response.status_code == 200
    assert response.content == content
    assert response.headers["x-candidate-id"] == "candidate-1"
    assert response.headers["x-artifact-content-hash"] == descriptor["content_hash"]
    assert response.headers["x-artifact-byte-count"] == str(len(content))


def test_candidate_detail_raw_route_maps_metadata_corruption_to_typed_409(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    app = create_app(tmp_path)
    service: AppAPIService = app.state.app_service

    def raise_metadata_error(_run_id: str, _candidate_id: str):
        raise CandidateDetailContractError(
            "artifact_metadata_mismatch",
            "candidate detail artifact byte_count is invalid",
        )

    monkeypatch.setattr(
        service,
        "parameter_matrix_candidate_detail_download",
        raise_metadata_error,
    )

    response = TestClient(app).get(
        "/api/app/metrics/run-1/parameter-matrix/candidates/candidate-1/detail/raw"
    )

    assert response.status_code == 409
    assert response.json() == {
        "error": {
            "code": "artifact_metadata_mismatch",
            "message": "candidate detail artifact byte_count is invalid",
        }
    }


def test_backtest_detail_route_preserves_typed_unavailable_reason(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    app = create_app(tmp_path)
    monkeypatch.setattr(
        app.state.app_service,
        "backtest_detail_initial",
        lambda _run_id, _backtest_id, **_kwargs: (_ for _ in ()).throw(
            BacktestDetailUnavailableError(
                "detail_unavailable", "detail_unavailable: source rows are missing"
            )
        ),
    )

    response = TestClient(app).get("/api/app/backtests/run-1/fixed-1")

    assert response.status_code == 409
    assert response.json() == {
        "error": {
            "code": "detail_unavailable",
            "message": "detail_unavailable: source rows are missing",
        }
    }


def test_large_parameter_matrix_uses_the_single_global_lane(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    config = repo / "workspace" / "runs" / "matrix.json"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(
        """
        {
          "platform": {"workflow_id": "parameter_matrix"},
          "parameter_domains": {
            "fast": {"values": [1, 2, 3, 4, 5, 6, 7, 8]},
            "slow": {"values": [10, 20, 30, 40]}
          }
        }
        """.strip(),
        encoding="utf-8",
    )
    service = AppAPIService(repo)

    weight = service.scheduler._job_weight("autorunner", config)  # noqa: SLF001 - scheduler policy regression guard.
    message = service.scheduler._queue_message("autorunner", weight)  # noqa: SLF001 - scheduler policy regression guard.

    assert weight == service.scheduler.capacity == 1
    assert "previous job" in message


def test_scheduler_capacity_is_one_on_two_core_hosts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("app.api.scheduler.os.cpu_count", lambda: 2)

    service = AppAPIService(tmp_path / "repo")

    assert service.scheduler.capacity == 1
    message = service.scheduler._queue_message("wfa", JOB_WEIGHTS["wfa"])  # noqa: SLF001
    assert "previous job" in message


def test_large_wfa_uses_the_single_global_lane(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    strategy = repo / "workspace" / "runs" / "strategy.json"
    wfa = repo / "workspace" / "wfa" / "case.json"
    strategy.parent.mkdir(parents=True, exist_ok=True)
    wfa.parent.mkdir(parents=True, exist_ok=True)
    strategy.write_text(
        """
        {
          "schema_version": "strategy_run",
          "platform": {
            "workflow_id": "parameter_matrix",
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "selection_timing_portfolio",
            "strategy_preset_id": "single_asset_signal"
          },
          "parameter_domains": {
            "fast": {"type": "range", "start": 20, "end": 100, "step": 10},
            "slow": {"type": "range", "start": 120, "end": 300, "step": 10}
          }
        }
        """.strip(),
        encoding="utf-8",
    )
    wfa.write_text(
        """
        {
          "schema_version": "wfa_run",
          "platform": {"workflow_id": "walk_forward_analysis"},
          "strategy_run_path": "workspace/runs/strategy.json",
          "optimizer": {"candidate_limit": 60}
        }
        """.strip(),
        encoding="utf-8",
    )
    service = AppAPIService(repo)

    weight = service.scheduler._job_weight("wfa", wfa)  # noqa: SLF001 - scheduler policy regression guard.
    message = service.scheduler._queue_message("wfa", weight)  # noqa: SLF001 - scheduler policy regression guard.

    assert weight == service.scheduler.capacity == 1
    assert "previous job" in message


def test_wfa_strategy_run_path_routes_through_single_global_lane(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    strategy = repo / "workspace" / "runs" / "strategy.json"
    wfa = repo / "workspace" / "wfa" / "case.json"
    strategy.parent.mkdir(parents=True, exist_ok=True)
    wfa.parent.mkdir(parents=True, exist_ok=True)
    strategy.write_text(
        """
        {
          "schema_version": "strategy_run",
          "platform": {
            "workflow_id": "parameter_matrix",
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "selection_timing_portfolio",
            "strategy_preset_id": "single_asset_signal"
          },
          "parameter_domains": {
            "fast": {"values": [1,2,3,4,5,6,7,8]},
            "slow": {"values": [10,20,30,40]}
          }
        }
        """.strip(),
        encoding="utf-8",
    )
    wfa.write_text(
        """
        {
          "schema_version": "wfa_run",
          "platform": {"workflow_id": "walk_forward_analysis"},
          "strategy_run_path": "workspace/runs/strategy.json"
        }
        """.strip(),
        encoding="utf-8",
    )
    service = AppAPIService(repo)

    weight = service.scheduler._job_weight("wfa", wfa)  # noqa: SLF001 - compatibility bridge guard.

    assert weight == service.scheduler.capacity == 1


def test_scheduler_dispatch_preserves_submission_order(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    light = repo / "workspace" / "runs" / "light.json"
    heavy_strategy = repo / "workspace" / "runs" / "strategy.json"
    heavy_wfa = repo / "workspace" / "wfa" / "heavy.json"
    light.parent.mkdir(parents=True, exist_ok=True)
    heavy_strategy.parent.mkdir(parents=True, exist_ok=True)
    heavy_wfa.parent.mkdir(parents=True, exist_ok=True)
    light.write_text("{}", encoding="utf-8")
    heavy_strategy.write_text(
        """
        {
          "schema_version": "strategy_run",
          "platform": {
            "workflow_id": "parameter_matrix",
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "selection_timing_portfolio",
            "strategy_preset_id": "single_asset_signal"
          },
          "parameter_domains": {
            "fast": {"values": [1,2,3,4,5,6,7,8]},
            "slow": {"values": [10,20,30,40]}
          }
        }
        """.strip(),
        encoding="utf-8",
    )
    heavy_wfa.write_text(
        """
        {
          "schema_version": "wfa_run",
          "platform": {"workflow_id": "walk_forward_analysis"},
          "strategy_run_path": "workspace/runs/strategy.json"
        }
        """.strip(),
        encoding="utf-8",
    )
    service = AppAPIService(repo)
    batch = service.scheduler.submit_batch("mixed", [str(heavy_wfa), str(light)])

    with service.scheduler._lock:  # noqa: SLF001 - scheduler policy regression guard.
        service.scheduler._active_weight = 0  # noqa: SLF001
        next_ref = service.scheduler._next_schedulable_job_ref()  # noqa: SLF001

    assert next_ref is not None
    assert next_ref["job_id"] == batch["jobs"][0]["job_id"]


def test_scheduler_does_not_reorder_aged_jobs(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    light = repo / "workspace" / "runs" / "light.json"
    heavy_strategy = repo / "workspace" / "runs" / "strategy.json"
    heavy_wfa = repo / "workspace" / "wfa" / "heavy.json"
    light.parent.mkdir(parents=True, exist_ok=True)
    heavy_strategy.parent.mkdir(parents=True, exist_ok=True)
    heavy_wfa.parent.mkdir(parents=True, exist_ok=True)
    light.write_text("{}", encoding="utf-8")
    heavy_strategy.write_text(
        '{"schema_version":"strategy_run","platform":{"workflow_id":"parameter_matrix",'
        '"strategy_mode_id":"multi_asset_portfolio",'
        '"strategy_profile_id":"selection_timing_portfolio",'
        '"strategy_preset_id":"single_asset_signal"},'
        '"parameter_domains":{"a":{"values":[1,2,3,4,5,6,7,8]},'
        '"b":{"values":[1,2,3,4]}}}',
        encoding="utf-8",
    )
    heavy_wfa.write_text(
        '{"schema_version":"wfa_run","platform":{"workflow_id":"walk_forward_analysis"},'
        '"strategy_run_path":"workspace/runs/strategy.json"}',
        encoding="utf-8",
    )
    service = AppAPIService(repo)
    with service.scheduler._lock:  # noqa: SLF001 - scheduler policy regression guard.
        batch_id = "fairness-test"
        jobs = [
            {
                "job_id": "light",
                "module": "autorunner",
                "status": "queued",
                "weight": 1,
                "created_at": "2026-07-11T00:00:00+08:00",
                "queued_monotonic": time.monotonic(),
            },
            {
                "job_id": "heavy",
                "module": "wfa",
                "status": "queued",
                "weight": 3,
                "created_at": "2026-07-11T00:00:01+08:00",
                "queued_monotonic": 0.0,
            },
        ]
        service.scheduler.capacity = 1
        service.scheduler._batches = {batch_id: {"jobs": jobs}}  # noqa: SLF001
        service.scheduler._pending = [  # noqa: SLF001
            {"batch_id": batch_id, "job_id": "light"},
            {"batch_id": batch_id, "job_id": "heavy"},
        ]
        service.scheduler._active_weight = 0  # noqa: SLF001
        next_ref = service.scheduler._next_schedulable_job_ref()  # noqa: SLF001
        service.scheduler._pending = []  # noqa: SLF001

    assert next_ref is not None
    assert next_ref["job_id"] == "light"


def test_existing_wfa_dashboard_payload_contract_smoke(tmp_path: Path) -> None:
    service, run_id = build_wfa_contract_run(tmp_path)
    payload = service.wfa_dashboard(run_id)

    assert payload["run_id"] == run_id
    assert isinstance(payload.get("rows"), list)
    assert isinstance(payload.get("combo_groups"), list)
    assert "batch_metadata" in payload
    assert "strategy_summary" in payload
    assert "portfolio_window_summary" in payload


def test_frontend_static_assets_can_appear_after_app_start(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    client = TestClient(create_app(repo))

    missing = client.get("/assets/app.js")
    assert missing.status_code == 404

    dist = repo / "plotter" / "web" / "dist"
    assets = dist / "assets"
    assets.mkdir(parents=True)
    (dist / "index.html").write_text(
        '<script type="module" src="/assets/app.js"></script>',
        encoding="utf-8",
    )
    (assets / "app.js").write_text("window.__lo2cin4bt_test = true;", encoding="utf-8")

    index = client.get("/")
    assert index.status_code == 200
    assert "/assets/app.js" in index.text

    asset = client.get("/assets/app.js")
    assert asset.status_code == 200
    assert "window.__lo2cin4bt_test" in asset.text


def test_screenshot_node_discovers_portable_install_without_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from app.api.service import _resolve_screenshot_node

    repo = tmp_path / "data/trading/lo2cin4bt/Repo"
    repo.mkdir(parents=True)
    node = tmp_path / "env/tools/nodejs/node.exe"
    node.parent.mkdir(parents=True)
    node.touch()
    override = tmp_path / "custom-node.exe"
    override.touch()
    monkeypatch.setenv("PATH", str(tmp_path / "empty-path"))
    monkeypatch.setenv("LO2CIN4BT_NODE_EXE", str(tmp_path / "missing.exe"))
    monkeypatch.chdir(repo)

    assert _resolve_screenshot_node(repo, windows=True) == str(node)
    monkeypatch.setenv("LO2CIN4BT_NODE_EXE", str(override))
    assert _resolve_screenshot_node(repo, windows=True) == str(override)


@pytest.mark.parametrize(
    "result_type", ["portfolio", "single_asset", "cash_spot", "cash_ledger_only"]
)
def test_screenshot_bundle_uses_run_scoped_output_and_requires_all_pngs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, result_type: str
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    run_id = "20260714_capture123"
    monkeypatch.setattr(
        service, "_canonical_backtest_id", lambda run, candidate: candidate
    )
    monkeypatch.setattr(
        service,
        "backtest_detail",
        lambda run, candidate: {
            "result_type": result_type,
            "run_id": run,
            "backtest_id": candidate,
        },
    )
    service.registry.write_registry_entry(
        {
            "run_id": run_id,
            "module": "autorunner",
            "status": "completed",
            "created_at": "2026-07-14T00:00:00+08:00",
        }
    )
    contract_dir = tmp_path / "app" / "contracts"
    contract_dir.mkdir(parents=True, exist_ok=True)
    contract_dir.joinpath("screenshot-bundle-v1.contract.json").write_text(
        REPO_ROOT.joinpath(
            "app", "contracts", "screenshot-bundle-v1.contract.json"
        ).read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    runner = tmp_path / "scripts" / "capture_screenshot_bundle.mjs"
    runner.parent.mkdir(parents=True, exist_ok=True)
    runner.write_text("", encoding="utf-8")
    expected_names = {"equity_curve.png", "list.png", "parameter_matrix.png", "best_summary.png", "metrics2.png"}
    if result_type in {"portfolio", "single_asset"}:
        expected_names.add("risk1.png")
    if result_type == "portfolio":
        expected_names.update({"metrics1.png", "risk2.png", "metrics3.png", "metrics4.png"})

    def fake_run(command, **kwargs):
        assert "--capture-plan" not in command
        assert command[command.index("--result-type") + 1] == result_type
        output_dir = Path(command[command.index("--output-dir") + 1])
        output_dir.mkdir(parents=True, exist_ok=True)
        for filename in expected_names:
            output_dir.joinpath(filename).write_bytes(b"png")
        return type("Completed", (), {"returncode": 0, "stdout": "{}", "stderr": ""})()

    monkeypatch.setattr("app.api.service.shutil.which", lambda name: "C:/node/node.exe")
    monkeypatch.setattr("app.api.service.subprocess.run", fake_run)

    result = service.capture_screenshot_bundle(
        run_id=run_id,
        backtest_id="candidate:one",
        base_url="http://127.0.0.1:2424",
        mosaic=True,
    )

    output_dir = Path(result["output_dir"])
    assert output_dir.parent.parent.name == "screenshots"
    assert output_dir.parent.name == run_id
    assert {Path(path).name for path in result["files"]} == expected_names
    manifest = json.loads(
        output_dir.joinpath("manifest.json").read_text(encoding="utf-8")
    )
    assert manifest["run_id"] == run_id
    assert manifest["backtest_id"] == "candidate:one"
    assert manifest["mosaic"] is True
    assert set(manifest["files"]) == expected_names


@pytest.fixture
def native_screenshot_case(tmp_path, monkeypatch):
    from types import SimpleNamespace

    service = object.__new__(AppAPIService)
    service.repo_root = tmp_path
    service.product_root = tmp_path
    root = tmp_path / "screenshots" / "run"
    service.registry = SimpleNamespace(
        load_registry_entry=lambda run: {"run_id": run},
        build_run_paths=lambda run: {"screenshot_dir": root},
    )
    service._canonical_backtest_id = lambda run, candidate: "通用:matrix:candidate"
    state = SimpleNamespace(
        materialization="full", fault=None, commands=[], plans=[], root=root
    )
    service.backtest_detail = lambda run, candidate: dict(
        result_type="usdt_perpetual",
        run_id=run,
        backtest_id=candidate,
        result_materialization=state.materialization,
    )
    contract = tmp_path / "app/contracts/perpetual-screenshot-bundle-v1.contract.json"
    contract.parent.mkdir(parents=True)
    contract.write_bytes(
        (
            REPO_ROOT / "app/contracts/perpetual-screenshot-bundle-v1.contract.json"
        ).read_bytes()
    )
    runner = tmp_path / "scripts/capture_screenshot_bundle.mjs"
    runner.parent.mkdir()
    runner.write_text("mock runner")
    monkeypatch.setattr("app.api.service.shutil.which", lambda name: "node")

    def fake_run(command, **kwargs):
        state.commands.append(command)
        out = Path(command[command.index("--output-dir") + 1])
        plan = json.loads(
            Path(command[command.index("--capture-plan") + 1]).read_text(
                encoding="utf8"
            )
        )
        state.plans.append(plan)
        captured, skipped = [], []
        for item in plan["captures"]:
            if item["sections"] == ["perpetual_price"]:
                skipped.append(
                    dict(
                        filename=item["filename"],
                        state="unavailable",
                        reason="sealed_source_not_generated",
                    )
                )
            else:
                captured.append(item["filename"])
                (out / item["filename"]).write_bytes(b"fixture-not-real-png")
        result = dict(
            schema_version="screenshot_capture_result.v1",
            run_id=plan["run_id"],
            backtest_id=plan["backtest_id"],
            contract_schema_version=plan["contract_schema_version"],
            captured=captured,
            skipped=skipped,
        )
        if state.fault == "identity":
            result["backtest_id"] = "foreign"
        if state.fault == "duplicate":
            captured.append(captured[0])
        if state.fault == "missing_file":
            (out / captured[0]).write_bytes(b"")
        if state.fault == "extra_file":
            (out / "unplanned.png").write_bytes(b"not-real")
        if state.fault == "required_skip":
            filename = captured.pop(0)
            skipped.append(
                dict(filename=filename, state="unavailable", reason="missing_required")
            )
        if state.fault == "error_skip":
            skipped[0]["state"] = "error"
        if state.fault == "runner_failure":
            return SimpleNamespace(returncode=1, stdout="", stderr="fixture failure")
        return SimpleNamespace(returncode=0, stdout=json.dumps(result), stderr="")

    monkeypatch.setattr("app.api.service.subprocess.run", fake_run)
    state.capture = lambda: service.capture_screenshot_bundle(
        run_id="run",
        backtest_id="legacy",
        base_url="http://127.0.0.1:5173",
        mosaic=True,
    )
    return state


def test_screenshot_bundle_explicit_product_root_keeps_state_output(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace

    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    state, product = tmp_path / "state", tmp_path / "product"
    dist = product / "plotter/web/dist"
    dist.mkdir(parents=True)
    (dist / "index.html").write_text("<html>product-static-sentinel</html>")
    contract = product / "app/contracts/perpetual-screenshot-bundle-v1.contract.json"
    contract.parent.mkdir(parents=True)
    contract.write_bytes(
        (
            REPO_ROOT / "app/contracts/perpetual-screenshot-bundle-v1.contract.json"
        ).read_bytes()
    )
    runner = product / "scripts/capture_screenshot_bundle.mjs"
    runner.parent.mkdir()
    runner.write_text("fixture")
    app = create_app(state, product_root=product)
    service = app.state.app_service
    assert (
        service.repo_root == state.resolve()
        and service.product_root == product.resolve()
    )
    service.registry.write_registry_entry(
        dict(run_id="fixture", module="autorunner", status="completed")
    )
    monkeypatch.setattr(
        service, "_canonical_backtest_id", lambda run, candidate: candidate
    )
    monkeypatch.setattr(
        service,
        "backtest_detail",
        lambda run, candidate: dict(
            result_type="usdt_perpetual",
            run_id=run,
            backtest_id=candidate,
            result_materialization="summary_only",
        ),
    )
    monkeypatch.setattr("app.api.service.shutil.which", lambda name: "node")

    def fake_run(command, **kwargs):
        assert Path(command[1]) == runner
        out = Path(command[command.index("--output-dir") + 1])
        assert out.is_relative_to(state)
        plan = json.loads(
            Path(command[command.index("--capture-plan") + 1]).read_text()
        )
        names = [item["filename"] for item in plan["captures"]]
        for name in names:
            (out / name).write_bytes(b"fixture-png")
        return SimpleNamespace(
            returncode=0,
            stderr="",
            stdout=json.dumps(
                dict(
                    schema_version="screenshot_capture_result.v1",
                    run_id="fixture",
                    backtest_id="generic",
                    contract_schema_version=plan["contract_schema_version"],
                    captured=names,
                    skipped=[],
                )
            ),
        )

    monkeypatch.setattr("app.api.service.subprocess.run", fake_run)
    client = TestClient(app)
    assert "product-static-sentinel" in client.get("/metrics/backtests").text
    response = client.post(
        "/api/app/screenshots",
        json=dict(run_id="fixture", backtest_id="generic", mosaic=True),
    )
    assert response.status_code == 200, response.text
    result = response.json()
    assert Path(result["output_dir"]).is_relative_to(state)
    assert len(result["files"]) == 1 and all(
        Path(name).is_file() for name in result["files"]
    )


@pytest.mark.parametrize("materialization,count", [("full", 6), ("summary_only", 1)])
def test_screenshot_bundle_native_plan_and_actual_manifest(
    native_screenshot_case, materialization, count
):
    case = native_screenshot_case
    case.materialization = materialization
    result = case.capture()
    manifest = json.loads(
        (Path(result["output_dir"]) / "manifest.json").read_text(encoding="utf8")
    )
    assert result["backtest_id"] == "通用:matrix:candidate"
    assert len(result["files"]) == count == len(manifest["files"])
    assert all(Path(file).is_file() for file in result["files"])
    assert (
        case.plans[0]["run_id"] == "run"
        and case.plans[0]["backtest_id"] == result["backtest_id"]
    )
    assert case.plans[0]["result_materialization"] == materialization
    if materialization == "full":
        assert len(manifest["captures"]) == 7
        assert manifest["skipped"] == [
            dict(
                filename="perpetual_price.png",
                state="unavailable",
                reason="sealed_source_not_generated",
            )
        ]
        assert not (Path(result["output_dir"]) / "perpetual_price.png").exists()
    else:
        assert manifest["skipped"] == []
        assert [item["sections"] for item in case.plans[0]["captures"]] == [
            ["perpetual_summary_replay"]
        ]
        assert manifest["files"] == ["perpetual_summary_replay.png"]


@pytest.mark.parametrize(
    "fault",
    [
        "identity",
        "duplicate",
        "missing_file",
        "extra_file",
        "required_skip",
        "error_skip",
        "runner_failure",
    ],
)
def test_screenshot_bundle_native_fail_closed_preserves_staging(
    native_screenshot_case, fault, monkeypatch
):
    import app.api.service as module

    case = native_screenshot_case
    # Keep this portable recovery fixture independent of pytest's basetemp.
    # The Company recovery path has its own collision and containment test.
    monkeypatch.setattr(
        module, "Path",
        lambda value: case.root / "unused-company-root" if value == "C:/Company" else Path(value),
    )
    case.fault = fault
    with pytest.raises(RuntimeError) as error:
        case.capture()
    # Outside Company, portable fixtures preserve failures in a sibling folder.
    saved = list(case.root.glob(".failed-*"))
    assert len(saved) == 1 and (saved[0] / "capture-plan.json").is_file()
    assert any("Screenshot staging recovery:" in note for note in error.value.__notes__)
    assert not list(case.root.glob("*/manifest.json"))


def test_screenshot_bundle_staging_recovery_rejects_unrelated_path(tmp_path):
    unrelated = tmp_path / "outside.tmp"
    unrelated.mkdir()
    with pytest.raises(ValueError):
        AppAPIService._preserve_screenshot_staging(unrelated, tmp_path / "expected")
    assert unrelated.is_dir()


def test_screenshot_bundle_company_trash_millisecond_collision(tmp_path, monkeypatch):
    from datetime import datetime
    import app.api.service as module

    company = tmp_path / "company"
    run_root = company / "outputs/screenshots/run"
    staging = run_root / ".capture.tmp"
    staging.mkdir(parents=True)
    (staging / "evidence.txt").write_text("preserve")
    occupied = company / ".trash/20261016-120000123"
    occupied.mkdir(parents=True)
    (occupied / "existing.txt").write_text("untouched")

    class FixedDatetime(datetime):
        @classmethod
        def now(cls):
            return cls(2026, 10, 16, 12, 0, 0, 123999)

    monkeypatch.setattr(module, "datetime", FixedDatetime)
    monkeypatch.setattr(
        module, "Path", lambda value: company if value == "C:/Company" else Path(value)
    )
    target = AppAPIService._preserve_screenshot_staging(staging, run_root)
    assert (
        target
        == company / ".trash/20261016-120000124/outputs/screenshots/run/.capture.tmp"
    )
    assert (target / "evidence.txt").read_text() == "preserve"
    assert (occupied / "existing.txt").read_text() == "untouched"
    assert not staging.exists()


def test_screenshot_bundle_rejects_unsafe_run_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)

    with pytest.raises(ValueError, match="run_id"):
        service.capture_screenshot_bundle(
            run_id="../outside",
            backtest_id="candidate",
            base_url="http://127.0.0.1:2424",
            mosaic=False,
        )
