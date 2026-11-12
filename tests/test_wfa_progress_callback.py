import pytest
from types import SimpleNamespace

from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import _wfa_chunk_progress_callback
from app.runtime.run_orchestration import _wfa_progress_publisher


def test_chunk_progress_preserves_native_context_and_order():
    events = []
    callback = _wfa_chunk_progress_callback(events.append, window_id=2, chunk_index=3, offset=32, candidate_total=110)
    for state in ("started", "completed", "failed"):
        callback({"request_id": "rust-1", "phase": "perpetual_operation_timing", "operation_phase": "account", "phase_status": state, "phase_elapsed_ms": 17, "candidate_completed": 7, "candidate_total": 16})
    assert [item["phase_status"] for item in events] == ["started", "completed", "failed"]
    assert all(item["request_id"] == "rust-1" and item["candidate_completed"] == 7 for item in events)
    assert events[-1]["wfa_context"] == {"window_id": 2, "chunk_index": 3, "chunk_offset": 32, "window_candidate_completed": 39, "window_candidate_total": 110}
    assert _wfa_chunk_progress_callback(None, window_id=1, chunk_index=1, offset=0, candidate_total=1) is None


def test_progress_publisher_keeps_phase_events_and_callback_errors():
    captured = []
    def emit(stage, message):
        captured.append((stage, message))
    emit.progress = lambda stage, message, event: captured.append(event)
    publish = _wfa_progress_publisher(emit)
    event = {"request_id": "r1", "phase": "perpetual_operation_timing", "operation_phase": "account", "phase_status": "completed", "phase_elapsed_ms": 19, "candidate_completed": 3, "candidate_total": 16, "wfa_context": {"window_id": 2, "chunk_index": 3, "chunk_offset": 32, "window_candidate_completed": 35, "window_candidate_total": 110}}
    publish(event)
    assert captured[-1]["native_event"] == event
    assert captured[-1]["unit_current"] == 35 and captured[-1]["unit_total"] == 110
    assert captured[-1]["status"] == "running"
    def fail(*args):
        raise RuntimeError("observer failed")
    with pytest.raises(RuntimeError, match="observer failed"):
        _wfa_progress_publisher(fail)(event)


def test_perpetual_bridge_forwards_callback_and_original_failure(monkeypatch, tmp_path):
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    runner = UnifiedBacktestRunnerBacktester()
    monkeypatch.setattr(runner, "_direct_artifacts_request", lambda _: (True, tmp_path))
    monkeypatch.setattr(runner, "_resolved_engine_requests_for_variants", lambda **_: [{"request_id": "r1"}])
    events = []
    def fake_client(*args, **kwargs):
        kwargs["progress_callback"]({"request_id": "r1", "phase_status": "started"})
        raise RuntimeError("native failure")
    monkeypatch.setattr(_ENGINE_SERVICE_CLIENT, "execute_engine_request_batch", fake_client)
    bundle = SimpleNamespace(read_manifest=lambda: {}, manifest_path=tmp_path / "manifest.json")
    request = {"workflow": {"workflow_id": "walk_forward_analysis", "run_scope": "validation_train_window"}}
    with pytest.raises(RuntimeError, match="native failure"):
        runner._try_run_perpetual_validation_batch(variants=[{}], market_data_bundle=bundle,
            engine_request=request, export_config={}, run_id_base="test", result_materialization="summary_only",
            progress_callback=events.append)
    assert events == [{"request_id": "r1", "phase_status": "started"}]
