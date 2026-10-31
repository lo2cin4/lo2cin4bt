from __future__ import annotations

import pytest
from app.runtime.run_progress import (
    PROGRESS_SCHEMA_VERSION,
    ProgressTracker,
    build_progress_event,
    publish_progress,
    validate_progress_event,
    native_backtest_work_progress,
)
from app.api.scheduler import AppBatchScheduler


def test_native_source_progress_preserves_zero_candidate_work():
    event = {"phase": "source_replay", "operation_phase": "single_source_prepare",
             "table_id": "execution_rows", "rows_processed": 8192,
             "candidate_completed": 0, "candidate_total": 1}
    mapped = native_backtest_work_progress(event)
    assert mapped is not None
    assert mapped["rows_current"] == 8192
    assert "source_replay" in mapped["message"]
    assert "single_source_prepare" in mapped["message"]
    assert "execution_rows" in mapped["message"]
    phase = native_backtest_work_progress({"phase": "source_preparation_work",
        "operation_phase": "single_source_prepare", "operation": "session_windows",
        "state": "started", "candidate_completed": 0})
    assert phase is not None
    assert all(value in phase["message"] for value in ("source_preparation_work", "session_windows", "started"))


def test_progress_event_is_versioned_and_bounded() -> None:
    event = build_progress_event(
        major_stage="dataloader",
        substep="execution_download",
        substep_current=2,
        substep_total=5,
        unit="page",
        current=3,
        total=44,
        rows_current=3000,
        rows_total=43200,
        subject="BTCUSDT",
        status="running",
        message="Downloading execution data",
    )

    assert event["schema_version"] == PROGRESS_SCHEMA_VERSION == "run_progress.v1"
    assert event["substep_current"] == 2
    assert event["unit_current"] == 3
    assert event["unit_total"] == 44
    assert len(event) <= 16
    assert validate_progress_event(event) == event


def test_progress_builder_bounds_long_messages_without_masking_runtime_failure() -> None:
    event = build_progress_event(
        major_stage="metricstracker",
        substep="metrics_complete",
        substep_current=2,
        substep_total=2,
        status="failed",
        message="metrics export failed: " + ("x" * 400),
        failure_substep="metrics_complete",
    )

    assert len(event["message"]) == 240
    assert event["message"].endswith("…")
    assert validate_progress_event(event) == event


def test_progress_validator_still_rejects_unbounded_external_messages() -> None:
    with pytest.raises(ValueError, match="progress message is too long"):
        validate_progress_event(
            {
                "schema_version": PROGRESS_SCHEMA_VERSION,
                "major_stage": "metricstracker",
                "substep": "metrics_complete",
                "substep_current": 2,
                "substep_total": 2,
                "status": "failed",
                "message": "x" * 241,
            }
        )


def test_progress_rejects_fake_timer_only_events() -> None:
    with pytest.raises(ValueError, match="bounded substep progress"):
        validate_progress_event(
            {
                "schema_version": "run_progress.v1",
                "major_stage": "backtester",
                "substep": "running",
                "status": "running",
                "message": "elapsed_ms=120000",
            }
        )


def test_unknown_total_omits_unit_counts_instead_of_emitting_an_invalid_pair() -> None:
    event = build_progress_event(
        major_stage="dataloader",
        substep="stream_request",
        substep_current=1,
        substep_total=3,
        status="running",
        message="Requesting yfinance stream",
        rows_current=12,
    )

    assert event["unit"] is None
    assert event["unit_current"] is None
    assert event["unit_total"] is None


def test_unit_cannot_be_emitted_without_a_paired_total() -> None:
    with pytest.raises(ValueError, match="unit and counts must be paired"):
        build_progress_event(
            major_stage="dataloader",
            substep="stream_download",
            substep_current=1,
            substep_total=3,
            unit="page",
            current=1,
            status="running",
            message="Downloading",
        )


def test_progress_tracker_retains_last_successful_substep_without_history() -> None:
    tracker = ProgressTracker()
    running = build_progress_event(
        major_stage="dataloader",
        substep="request",
        substep_current=1,
        substep_total=3,
        status="running",
        message="Request started",
    )
    completed = build_progress_event(
        major_stage="dataloader",
        substep="request",
        substep_current=1,
        substep_total=3,
        status="completed",
        message="Request completed",
    )
    next_running = build_progress_event(
        major_stage="dataloader",
        substep="descriptor_validation",
        substep_current=2,
        substep_total=3,
        status="running",
        message="Validating descriptor",
    )

    assert tracker.apply(running).get("last_successful_substep") is None
    assert tracker.apply(completed)["status"] == "completed"
    assert tracker.apply(next_running)["last_successful_substep"] == "request"
    assert not hasattr(tracker, "history")
    failed = tracker.fail(message="descriptor failed")
    assert failed["failure_substep"] == "descriptor_validation"
    assert failed["last_successful_substep"] == "request"


def test_scheduler_log_event_keeps_legacy_text_and_authoritative_utc_time() -> None:
    job = {"logs": [], "log_events": []}
    AppBatchScheduler._append_job_log(  # noqa: SLF001
        job,
        stage="dataloader",
        message="Downloading execution_1m",
        timestamp="2026-08-23T18:20:01Z",
    )

    assert job["logs"] == ["[dataloader] Downloading execution_1m"]
    assert job["log_events"] == [
        {
            "schema_version": "run_log_event.v1",
            "timestamp_utc": "2026-08-23T18:20:01Z",
            "stage": "dataloader",
            "message": "Downloading execution_1m",
            "text": "[dataloader] Downloading execution_1m",
        }
    ]


def test_scheduler_terminal_status_preserves_exact_validation_failure() -> None:
    message = (
        "result validation failed: matrix result is missing shared artifact metadata"
    )
    assert AppBatchScheduler._terminal_status_message(  # noqa: SLF001
        "failed",
        {
            "schema_version": "run_failure.v1",
            "stage": "valid",
            "message": message,
        },
    ) == message


def test_publish_progress_uses_one_legacy_log_for_each_structured_event() -> None:
    legacy: list[tuple[str, str]] = []
    structured: list[dict[str, object]] = []

    def emit(stage: str, message: str) -> None:
        legacy.append((stage, message))

    emit.progress = lambda stage, message, event: structured.append(event)  # type: ignore[attr-defined]
    tracker = ProgressTracker()
    for status, substep in (("running", "request"), ("completed", "request"), ("running", "validate")):
        publish_progress(
            emit,
            build_progress_event(
                major_stage="dataloader",
                substep=substep,
                substep_current=1,
                substep_total=2,
                status=status,
                message=substep,
            ),
            tracker=tracker,
        )

    assert len(legacy) == len(structured) == 3
    assert structured[-1]["last_successful_substep"] == "request"


def test_publish_progress_keeps_legacy_emit_compatible_and_exposes_structured_event() -> None:
    emitted: list[tuple[str, str]] = []
    structured: list[dict[str, object]] = []

    def emit(stage: str, message: str) -> None:
        emitted.append((stage, message))

    emit.progress = lambda stage, message, event: structured.append(event)  # type: ignore[attr-defined]
    event = build_progress_event(
        major_stage="valid",
        substep="result_validation",
        substep_current=1,
        substep_total=1,
        unit="result",
        current=1,
        total=1,
        status="completed",
        message="Result validation completed",
    )

    publish_progress(emit, event)

    assert emitted == [("valid", "Result validation completed")]
    assert structured == [event]


def test_backend_sequence_contract_is_explicitly_start_then_action_then_complete() -> None:
    trace: list[str] = []
    tracker = ProgressTracker()

    def action() -> None:
        publish_progress(
            emit,
            build_progress_event(
                major_stage="config_validation",
                substep="config_read",
                substep_current=1,
                substep_total=2,
                status="running",
                message="Reading config",
            ),
            tracker=tracker,
        )
        trace.append("action")
        publish_progress(
            emit,
            build_progress_event(
                major_stage="config_validation",
                substep="config_read",
                substep_current=1,
                substep_total=2,
                status="completed",
                message="Config read",
            ),
            tracker=tracker,
        )

    events: list[dict[str, object]] = []

    def emit(stage: str, message: str) -> None:
        return None

    emit.progress = lambda stage, message, event: events.append(event)  # type: ignore[attr-defined]
    action()
    assert [event["status"] for event in events] == ["running", "completed"]
    assert trace == ["action"]


@pytest.mark.parametrize('operation,message',[
    ('checkpoint_preparation','Preparing trade instructions'),
    ('checkpoint_validation','Checking trade instructions'),
    ('checkpoint_execution','Simulating trades and account changes'),
    ('artifact_rows_written','Writing result tables'),
    ('result_release_rows','Releasing completed trade detail')])
def test_native_work_progress_displays_actual_operation_without_candidate_completion(operation,message):
    from app.runtime.run_progress import native_backtest_work_progress
    event=native_backtest_work_progress({'phase':'grouped_timeline_work','operation':operation,'processed_items':8192})
    assert event['message']==message
    assert event['rows_current']==8192
    assert 'current' not in event and 'candidate_completed' not in event
    assert event['status']=='running'
    assert native_backtest_work_progress({'phase':'computed_signals','operation':operation,'processed_items':8192}) is None
