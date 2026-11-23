"""Bounded, versioned progress events for the Run Center.

The scheduler keeps only the latest event.  Detailed history remains in the
existing bounded log/event buffers, so progress reporting cannot become an
artifact or memory sink.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

PROGRESS_SCHEMA_VERSION = "run_progress.v1"
_MAX_TEXT = 240
_MAX_SUBSTEP_TOTAL = 10_000
_MAX_UNIT_TOTAL = 10_000_000


class ProgressTracker:
    """Keep only the latest event and the last genuinely completed substep."""

    def __init__(self) -> None:
        self.last_successful_substep: Optional[str] = None
        self.latest_event: Optional[Dict[str, Any]] = None

    def apply(self, event: Dict[str, Any]) -> Dict[str, Any]:
        normalized = dict(event)
        if normalized.get("status") == "completed":
            self.last_successful_substep = str(normalized["substep"])
        if self.last_successful_substep and normalized.get("status") != "completed":
            normalized["last_successful_substep"] = self.last_successful_substep
        self.latest_event = normalized
        return normalized

    def fail(self, *, message: str, failure_substep: Optional[str] = None) -> Dict[str, Any]:
        if self.latest_event is None:
            raise ValueError("cannot fail a progress tracker without an event")
        failed = dict(self.latest_event)
        failed["status"] = "failed"
        failed["message"] = _message_text(message)
        failed["failure_substep"] = failure_substep or failed.get("substep")
        if self.last_successful_substep:
            failed["last_successful_substep"] = self.last_successful_substep
        self.latest_event = failed
        return failed


def _text(value: Any, *, field: str, required: bool = False) -> Optional[str]:
    raw = str(value or "").strip()
    if not raw:
        if required:
            raise ValueError(f"progress {field} is required")
        return None
    if len(raw) > _MAX_TEXT:
        raise ValueError(f"progress {field} is too long")
    return raw


def _message_text(value: Any) -> str:
    """Bound internal display text without replacing the original exception."""

    raw = str(value or "").strip()
    if not raw:
        raise ValueError("progress message is required")
    if len(raw) <= _MAX_TEXT:
        return raw
    return raw[: _MAX_TEXT - 1].rstrip() + "…"


def _count(value: Any, *, field: str, maximum: int) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"progress {field} must be an integer")
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"progress {field} must be an integer") from exc
    if parsed < 0 or parsed > maximum:
        raise ValueError(f"progress {field} is out of bounds")
    return parsed


def build_progress_event(
    *,
    major_stage: str,
    substep: str,
    substep_current: int,
    substep_total: int,
    status: str,
    message: str,
    unit: Optional[str] = None,
    current: Optional[int] = None,
    total: Optional[int] = None,
    rows_current: Optional[int] = None,
    rows_total: Optional[int] = None,
    subject: Optional[str] = None,
    last_successful_substep: Optional[str] = None,
    failure_substep: Optional[str] = None,
) -> Dict[str, Any]:
    event: Dict[str, Any] = {
        "schema_version": PROGRESS_SCHEMA_VERSION,
        "major_stage": _text(major_stage, field="major_stage", required=True),
        "substep": _text(substep, field="substep", required=True),
        "substep_current": _count(
            substep_current, field="substep_current", maximum=_MAX_SUBSTEP_TOTAL
        ),
        "substep_total": _count(
            substep_total, field="substep_total", maximum=_MAX_SUBSTEP_TOTAL
        ),
        "unit": _text(unit, field="unit"),
        "unit_current": _count(current, field="unit_current", maximum=_MAX_UNIT_TOTAL),
        "unit_total": _count(total, field="unit_total", maximum=_MAX_UNIT_TOTAL),
        "rows_current": _count(rows_current, field="rows_current", maximum=_MAX_UNIT_TOTAL),
        "rows_total": _count(rows_total, field="rows_total", maximum=_MAX_UNIT_TOTAL),
        "subject": _text(subject, field="subject"),
        "status": _text(status, field="status", required=True),
        "message": _message_text(message),
        "last_successful_substep": _text(
            last_successful_substep, field="last_successful_substep"
        ),
        "failure_substep": _text(failure_substep, field="failure_substep"),
    }
    return validate_progress_event(event)


def validate_progress_event(event: Dict[str, Any]) -> Dict[str, Any]:
    if not isinstance(event, dict):
        raise ValueError("progress event must be an object")
    if event.get("schema_version") != PROGRESS_SCHEMA_VERSION:
        raise ValueError("unsupported progress schema version")
    for field in ("major_stage", "substep", "status", "message"):
        _text(event.get(field), field=field, required=True)
    substep_current = _count(
        event.get("substep_current"),
        field="substep_current",
        maximum=_MAX_SUBSTEP_TOTAL,
    )
    substep_total = _count(
        event.get("substep_total"),
        field="substep_total",
        maximum=_MAX_SUBSTEP_TOTAL,
    )
    if substep_current is None or substep_total is None or substep_total < 1:
        raise ValueError("progress requires bounded substep progress")
    if substep_current > substep_total:
        raise ValueError("progress substep_current exceeds substep_total")
    unit_current = _count(
        event.get("unit_current"), field="unit_current", maximum=_MAX_UNIT_TOTAL
    )
    unit_total = _count(
        event.get("unit_total"), field="unit_total", maximum=_MAX_UNIT_TOTAL
    )
    if event.get("unit") is not None and (
        unit_current is None or unit_total is None
    ):
        raise ValueError("progress unit and counts must be paired")
    if (unit_current is None) != (unit_total is None):
        raise ValueError("progress unit current and total must be paired")
    if (unit_current is None) != (event.get("unit") is None):
        raise ValueError("progress unit and counts must be paired")
    if unit_current is not None and unit_total is not None and unit_current > unit_total:
        raise ValueError("progress unit_current exceeds unit_total")
    for field in (
        "unit",
        "rows_current",
        "rows_total",
        "subject",
        "last_successful_substep",
        "failure_substep",
    ):
        if field in event and field not in {"rows_current", "rows_total"}:
            _text(event.get(field), field=field)
        elif field in event:
            _count(event.get(field), field=field, maximum=_MAX_UNIT_TOTAL)
    if len(event) > 16:
        raise ValueError("progress event exceeds bounded field count")
    return event


def publish_progress(
    emit: Callable[[str, str], None],
    event: Dict[str, Any],
    *,
    tracker: Optional[ProgressTracker] = None,
) -> None:
    """Publish a structured event while retaining the old two-argument API."""

    active_tracker = tracker or getattr(emit, "progress_tracker", None)
    validated = validate_progress_event(event)
    if isinstance(active_tracker, ProgressTracker):
        validated = active_tracker.apply(validated)
        validated = validate_progress_event(validated)
    stage = str(validated["major_stage"])
    message = str(validated["message"])
    emit(stage, message)
    structured = getattr(emit, "progress", None)
    if callable(structured):
        structured(stage, message, validated)


def prepared_progress_should_publish(event, last):
    phase = event.get('phase')
    if phase not in {'source_candidate_binding', 'source_candidate_materialization'}:
        return True
    prepared, total = event.get('candidate_prepared'), event.get('candidate_total')
    if type(prepared) is not int or type(total) is not int or not 0 <= prepared <= total <= _MAX_UNIT_TOTAL or total == 0:
        return last is None or last[0] != phase
    if last == (phase, prepared):
        return False
    step = max(1, (total + 19) // 20)
    return last is None or last[0] != phase or prepared in {1, total} or prepared % step == 0


def native_backtest_work_progress(event):
    """Present completed native work prefixes without inventing finished candidates."""
    phase = event.get('phase')
    if phase in {'source_preparation_complete', 'source_candidate_binding', 'source_candidate_materialization'}:
        message = {
            'source_preparation_complete': 'Source data preparation complete',
            'source_candidate_binding': 'Preparing candidate source bindings',
            'source_candidate_materialization': 'Preparing candidate source data',
        }[phase]
        prepared, total = event.get('candidate_prepared'), event.get('candidate_total')
        counts = ({'unit': 'candidate', 'current': prepared, 'total': total}
                  if type(prepared) is int and type(total) is int and 0 <= prepared <= total <= _MAX_UNIT_TOTAL and total > 0 else {})
        return dict(substep='engine_prepare', substep_current=1, status='running', message=message, **counts)
    if event.get('phase') in {'source_replay', 'source_preparation_work'}:
        parts = [str(event[key]) for key in ('phase', 'operation_phase', 'operation', 'state', 'table_id') if event.get(key) is not None]
        rows = event.get('rows_processed')
        return dict(substep='engine_prepare', substep_current=1, status='running',
            message=' | '.join(parts), rows_current=max(0, int(rows)) if rows is not None else None)
    if event.get('phase') != 'grouped_timeline_work':
        return None
    operation = event.get('operation')
    messages = {
        'checkpoint_preparation': 'Preparing trade instructions',
        'checkpoint_validation': 'Checking trade instructions',
        'checkpoint_execution': 'Simulating trades and account changes',
        'result_materialization_started': 'Preparing result tables',
        'result_materialization_completed': 'Result tables prepared',
        'result_validation_completed': 'Result tables verified',
        'artifact_rows_written': 'Writing result tables',
        'result_release_rows': 'Releasing completed trade detail',
    }
    if operation not in messages:
        return None
    return dict(substep='accounting', substep_current=4, status='running',
        message=messages[operation], rows_current=max(0,int(event.get('processed_items') or 0)))
