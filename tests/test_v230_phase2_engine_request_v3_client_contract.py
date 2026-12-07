from __future__ import annotations

from pathlib import Path
from typing import Any

from runtime_transport import EngineServiceClient
from runtime_transport.engine_service_client import DEFAULT_IDLE_HEARTBEAT_TIMEOUT_SECONDS


def _capturing_client(
    monkeypatch: Any,
) -> tuple[EngineServiceClient, list[dict[str, Any]]]:
    client = EngineServiceClient(
        lambda: None,  # type: ignore[arg-type, return-value]
        availability_check=lambda: True,
    )
    calls: list[dict[str, Any]] = []

    def capture(command: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        calls.append({"command": command, "payload": payload, "kwargs": kwargs})
        return {"status": "captured"}

    monkeypatch.setattr(client, "request", capture)
    return client, calls


def test_single_engine_request_forwards_sealed_bundle_root(
    monkeypatch: Any,
    tmp_path: Path,
) -> None:
    client, calls = _capturing_client(monkeypatch)
    bundle_root = str(tmp_path.resolve())

    result = client.execute_engine_request(
        {"schema_version": "engine_request.v2"},
        {"schema_version": "market_data_bundle.v3"},
        market_data_bundle_root=bundle_root,
        timeout=30,
    )

    assert result == {"status": "captured"}
    assert calls == [
        {
            "command": "execute_engine_request",
            "payload": {
                "engine_request": {"schema_version": "engine_request.v2"},
                "market_data_bundle": {"schema_version": "market_data_bundle.v3"},
                "market_data_bundle_root": bundle_root,
                "artifact_output_dir": None,
                "artifact_run_id": None,
            },
            "kwargs": {
                "timeout": 30,
                "progress_callback": None,
                "idle_heartbeat_timeout": DEFAULT_IDLE_HEARTBEAT_TIMEOUT_SECONDS,
                "max_payload_bytes": 8 * 1024 * 1024,
            },
        }
    ]


def test_batch_engine_request_forwards_one_shared_sealed_bundle_root(
    monkeypatch: Any,
    tmp_path: Path,
) -> None:
    client, calls = _capturing_client(monkeypatch)
    bundle_root = str(tmp_path.resolve())

    result = client.execute_engine_request_batch(
        [
            {"schema_version": "engine_request.v2", "request_id": "candidate-a"},
            {"schema_version": "engine_request.v2", "request_id": "candidate-b"},
        ],
        {"schema_version": "market_data_bundle.v3"},
        market_data_bundle_root=bundle_root,
        timeout=45,
    )

    assert result == {"status": "captured"}
    assert calls == [
        {
            "command": "execute_engine_request_batch",
            "payload": {
                "engine_requests": [
                    {
                        "schema_version": "engine_request.v2",
                        "request_id": "candidate-a",
                    },
                    {
                        "schema_version": "engine_request.v2",
                        "request_id": "candidate-b",
                    },
                ],
                "market_data_bundle": {"schema_version": "market_data_bundle.v3"},
                "market_data_bundle_root": bundle_root,
                "artifact_output_dir": None,
                "artifact_run_id": None,
                "result_materialization": "full",
                "workload_plan": None,
            },
            "kwargs": {
                "timeout": 45,
                "progress_callback": None,
                "idle_heartbeat_timeout": DEFAULT_IDLE_HEARTBEAT_TIMEOUT_SECONDS,
                "max_payload_bytes": 8 * 1024 * 1024,
            },
        }
    ]
