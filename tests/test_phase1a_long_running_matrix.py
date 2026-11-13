from __future__ import annotations

from typing import Any

import pytest


def test_large_healthy_matrix_is_not_rejected_by_informational_budget() -> None:
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan

    plan = build_matrix_workload_plan(
        candidate_count=112,
        row_count=4103,
        symbol_count=2,
        route="parameter_matrix",
        result_materialization="full",
        artifact_retention=112,
        explicit_timeout_seconds=300,
    )

    assert plan.capacity_decision == "run"
    assert plan.admission_budget_seconds == 510
    assert plan.effective_deadline_seconds is None
    assert plan.timeout_source == "informational_estimate"
    assert plan.policy["estimate_only"] is True


def test_batch_client_does_not_turn_estimate_into_wall_clock_deadline(
    monkeypatch: Any,
) -> None:
    from runtime_transport.engine_service_client import EngineServiceClient

    client = EngineServiceClient(
        lambda: None,  # type: ignore[arg-type,return-value]
        availability_check=lambda: True,
    )
    calls: list[dict[str, Any]] = []

    def capture(command: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        calls.append({"command": command, "payload": payload, "kwargs": kwargs})
        return {"captured": True}

    monkeypatch.setattr(client, "request", capture)
    client.execute_engine_request_batch(
        [{"request_id": "candidate-a"}],
        {"schema_version": "market_data_bundle.v3"},
        market_data_bundle_root="C:/bundle",
        workload_plan={"admission_budget_seconds": 510},
    )

    assert calls[0]["kwargs"]["timeout"] is None
    assert calls[0]["kwargs"]["idle_heartbeat_timeout"] is not None


def test_missing_heartbeat_fails_closed_without_overall_deadline(monkeypatch: Any) -> None:
    from runtime_transport.engine_service_client import (
        EngineServiceClient,
        EngineServiceTimeoutError,
    )

    class Process:
        def poll(self) -> None:
            return None

    client = EngineServiceClient(
        lambda: Process(),  # type: ignore[arg-type,return-value]
        availability_check=lambda: True,
    )
    process = Process()
    client._process = process
    monkeypatch.setattr(client, "start", lambda: process)
    monkeypatch.setattr(client, "_write", lambda *_args, **_kwargs: None)
    aborted: list[str] = []
    monkeypatch.setattr(client, "_abort_timed_out_request", lambda request_id, *, process: aborted.append(request_id))

    with pytest.raises(EngineServiceTimeoutError) as exc_info:
        client.request(
            "execute_engine_request_batch",
            {},
            request_id="heartbeat-stall",
            timeout=None,
            idle_heartbeat_timeout=0.01,
        )

    assert exc_info.value.context["timeout_kind"] == "idle_heartbeat"
    assert aborted == ["heartbeat-stall"]


def test_scheduler_public_contract_preserves_long_running_observability() -> None:
    from app.api.scheduler import AppBatchScheduler

    scheduler = AppBatchScheduler.__new__(AppBatchScheduler)
    scheduler.server_session_id = "session"
    batch = {
        "batch_id": "batch-long",
        "module": "autorunner",
        "status": "running",
        "created_at": "2026-09-10T00:00:00Z",
        "updated_at": "2026-09-10T00:05:00Z",
        "completed_at": None,
        "events": [],
        "jobs": [
            {
                "job_id": "batch-long_01",
                "module": "autorunner",
                "label": "matrix.json",
                "display_label": "Long matrix",
                "label_badges": [],
                "status": "running",
                "stage": "backtester",
                "stage_message": "Workload estimate 510s; estimate only, healthy progress continues",
                "weight": 1,
                "run_id": None,
                "created_at": "2026-09-10T00:00:00Z",
                "started_at": "2026-09-10T00:00:01Z",
                "updated_at": "2026-09-10T00:05:00Z",
                "stage_started_at": "2026-09-10T00:01:00Z",
                "stage_durations": {},
                "completed_at": None,
                "error": None,
                "failure": {},
                "cancel_requested": False,
                "cancel_requested_at": None,
                "process": {"exit_observed": False},
                "resources": {"capacity_held": True},
                "logs": [],
                "log_events": [],
                "progress": {"substep": "candidate_batch", "candidate_completed": 4},
                "result_refs": {},
            }
        ],
    }

    public = scheduler._public_batch(batch, include_events=True)
    job = public["jobs"][0]
    assert "510s" in job["stage_message"]
    assert job["progress"]["substep"] == "candidate_batch"
    assert job["process"]["exit_observed"] is False
    assert job["resources"]["capacity_held"] is True
