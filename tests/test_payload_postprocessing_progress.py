from pathlib import Path

from app.api.payloads import AppPayloadService
from app.runtime.registry import AppRegistry


def test_run_payload_generation_reports_each_postprocessing_step(
    tmp_path: Path, monkeypatch
) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "run-progress"
    registry.write_registry_entry({"run_id": run_id, "module": "autorunner"})
    monkeypatch.setattr(
        "app.api.metrics_contract_payload.MetricsContractPayloadService.ensure",
        lambda _self, _run_id: tmp_path / "metrics.json",
    )
    monkeypatch.setattr(
        service,
        "ensure_parameter_matrix_payload",
        lambda _run_id: tmp_path / "matrix.json",
    )
    monkeypatch.setattr(
        service,
        "ensure_ai_readable_output",
        lambda _run_id, module=None: tmp_path / "ai.json",
    )
    events = []

    service.ensure_run_payloads(
        run_id,
        module="autorunner",
        on_step=lambda event: events.append(event),
    )

    assert [event["substep"] for event in events] == [
        "metrics_overview_start",
        "metrics_overview_complete",
        "parameter_matrix_start",
        "parameter_matrix_complete",
        "ai_review_index_start",
        "ai_review_index_complete",
    ]
    assert all(event["stage"] == "postprocessing" for event in events)
    assert all(event["run_id"] == run_id for event in events)
    assert all(event["timestamp_utc"].endswith("Z") for event in events)
