from __future__ import annotations

from typing import Any


def test_matrix_batch_without_explicit_timeout_does_not_create_deadline(
    monkeypatch: Any,
) -> None:
    from runtime_transport.engine_service_client import EngineServiceClient

    client = EngineServiceClient(
        lambda: None,  # type: ignore[arg-type, return-value]
        availability_check=lambda: True,
    )
    calls: list[dict[str, Any]] = []

    def capture(command: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        calls.append({"command": command, "payload": payload, "kwargs": kwargs})
        return {"execution_mode": "grouped", "result": {"results": []}}

    monkeypatch.setattr(client, "request", capture)

    result = client.execute_engine_request_batch(
        [{"request_id": "matrix-candidate"}],
        {"schema_version": "market_data_bundle.v3"},
        market_data_bundle_root="C:/bundle",
    )

    assert result["execution_mode"] == "grouped"
    assert calls[0]["kwargs"]["timeout"] is None
    assert "workload_plan" not in calls[0]["kwargs"]


def test_engine_request_without_timeout_waits_for_completion_without_deadline(
    monkeypatch: Any,
) -> None:
    from runtime_transport.engine_service_client import EngineServiceClient

    class Process:
        def poll(self) -> None:
            return None

    client = EngineServiceClient(
        lambda: Process(),  # type: ignore[arg-type,return-value]
        availability_check=lambda: True,
    )
    process = Process()
    envelope: dict[str, Any] = {}
    client._process = process
    monkeypatch.setattr(client, "start", lambda: process)

    def write(_process: Process, value: dict[str, Any]) -> None:
        envelope.update(value)
        with client._pending_lock:
            _, response_queue = client._pending[value["request_id"]]
        response_queue.put({"status": "ok", "result": {"completed": True}})

    monkeypatch.setattr(client, "_write", write)

    result = client.request("execute_engine_request_batch", {}, request_id="long-run")

    assert result == {"completed": True}
    assert "deadline_unix_ms" not in envelope
    assert "max_operation_ms" not in envelope["resource_budget"]
