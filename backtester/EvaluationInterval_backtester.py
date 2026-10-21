"""Resolve the scored evaluation interval from typed availability evidence."""

from __future__ import annotations

import copy
from typing import Any, Dict, Iterable, Mapping, Sequence

from backtester.EngineRequest_backtester import engine_request_hash


def _label(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    return text[:10] if "T" in text else text


def _required_reference_ids(requirements: Mapping[str, Any]) -> list[str]:
    benchmark = requirements.get("benchmark")
    benchmark_symbol = (
        str(benchmark.get("symbol") or "").strip()
        if isinstance(benchmark, Mapping)
        else ""
    )
    result: list[str] = []
    for feature in requirements.get("external_features") or []:
        if not isinstance(feature, Mapping):
            continue
        feature_id = str(feature.get("feature_id") or "").strip()
        source = feature.get("source")
        source = source if isinstance(source, Mapping) else {}
        is_optional_benchmark = (
            feature_id.startswith("benchmark_")
            and (
                not benchmark_symbol
                or str(source.get("symbol") or "").strip() == benchmark_symbol
            )
        )
        if feature_id and not is_optional_benchmark:
            result.append(feature_id)
    return result


def _stream_bounds(stream: Mapping[str, Any]) -> tuple[str, str, int]:
    coverage = stream.get("request_coverage")
    materialized = (
        coverage.get("materialized_coverage")
        if isinstance(coverage, Mapping)
        else None
    )
    if not isinstance(materialized, Mapping):
        raise ValueError(
            "required stream coverage is not materialized: "
            f"{stream.get('stream_id') or stream.get('feature_id') or '<unknown>'}"
        )
    first = _label(materialized.get("first_session_label"))
    last = _label(materialized.get("last_session_label"))
    count = int(materialized.get("session_count") or 0)
    if count <= 0 or first is None or last is None or first > last:
        raise ValueError(
            "required stream has no usable covered sessions: "
            f"{stream.get('stream_id') or stream.get('feature_id') or '<unknown>'}"
        )
    return first, last, count


def resolve_evaluation_interval(
    *,
    engine_request: Mapping[str, Any],
    manifest: Mapping[str, Any],
    execution_session_labels: Sequence[str],
    reference_session_labels: Mapping[str, Iterable[str]] | None = None,
) -> Dict[str, Any]:
    """Return one comparable execution-grid interval for all runtimes.

    Only opted-in XM-2C materialized coverage narrows a legacy request.  The
    resolver consumes stream availability evidence; indicator readiness remains
    owned by the Rust engine and is represented by the preserved history start.
    """

    labels = [str(item) for item in execution_session_labels]
    if not labels:
        raise ValueError("evaluation interval requires execution session labels")
    requirements = engine_request.get("data_requirements")
    requirements = requirements if isinstance(requirements, Mapping) else {}
    workflow = engine_request.get("workflow")
    workflow = workflow if isinstance(workflow, Mapping) else {}
    requested_window = workflow.get("window")
    requested_window = (
        requested_window if isinstance(requested_window, Mapping) else {}
    )
    requested_start = _label(
        requested_window.get("start") or requirements.get("start_date")
    )
    requested_end = _label(
        requested_window.get("end") or requirements.get("end_date")
    )
    requested = [
        item
        for item in labels
        if (requested_start is None or item >= requested_start)
        and (requested_end is None or item <= requested_end)
    ]
    if not requested:
        raise ValueError("evaluation interval has no execution sessions in request")

    opted_in = manifest.get("request_coverage_contract_version") == "xm2c-1"
    stream_bounds: list[tuple[str, str, str, int]] = []
    if opted_in:
        execution = manifest.get("execution_stream")
        if not isinstance(execution, Mapping):
            raise ValueError("XM-2C coverage manifest lacks execution stream")
        first, last, count = _stream_bounds(execution)
        stream_bounds.append(
            (str(execution.get("stream_id") or "execution"), first, last, count)
        )
        references = {
            str(item.get("feature_id") or ""): item
            for item in manifest.get("reference_streams") or []
            if isinstance(item, Mapping)
        }
        for feature_id in _required_reference_ids(requirements):
            stream = references.get(feature_id)
            if stream is None:
                raise ValueError(
                    f"required reference stream is missing from coverage: {feature_id}"
                )
            first, last, count = _stream_bounds(stream)
            stream_bounds.append((feature_id, first, last, count))

    effective = list(requested)
    reasons: list[str] = []
    for stream_id, first, last, count in stream_bounds:
        effective = [item for item in effective if first <= item <= last]
        reasons.append(f"{stream_id}={first}..{last} ({count} sessions)")
        if reference_session_labels and stream_id in reference_session_labels:
            actual = [str(item) for item in reference_session_labels[stream_id]]
            if len(actual) != len(set(actual)):
                raise ValueError(
                    f"required reference stream has duplicate session labels: {stream_id}"
                )
            if len(actual) != count:
                raise ValueError(
                    f"required reference stream coverage row/session mismatch: {stream_id}"
                )
    if not effective:
        raise ValueError(
            "required data coverage has no overlap with requested execution sessions"
        )
    history_start = _label(requested_window.get("history_start")) or labels[0]
    history_candidates = [item for item in labels if item >= history_start]
    if not history_candidates or history_candidates[0] > effective[0]:
        history_start = labels[0]
    return {
        "schema_version": "evaluation_interval.v1",
        "requested_start": requested_start or requested[0],
        "requested_end": requested_end or requested[-1],
        "effective_start": effective[0],
        "effective_end": effective[-1],
        "effective_session_count": len(effective),
        "history_start": history_start,
        "source_history_start": labels[0],
        "source_history_end": labels[-1],
        "coverage_mode": "xm2c-1" if opted_in else "legacy_execution_grid",
        "resolution_reason": (
            "required_stream_coverage_intersection"
            if opted_in
            else "legacy_execution_timeline"
        ),
        "required_stream_bounds": reasons,
        "warmup_excluded_from_scoring": True,
    }


def apply_evaluation_interval(
    engine_request: Mapping[str, Any], interval: Mapping[str, Any]
) -> Dict[str, Any]:
    """Return a typed request with the resolved window and a fresh identity."""

    request = copy.deepcopy(dict(engine_request))
    workflow = request.get("workflow")
    workflow = workflow if isinstance(workflow, dict) else {}
    workflow["window"] = {
        "history_start": str(interval["history_start"]),
        "start": str(interval["effective_start"]),
        "end": str(interval["effective_end"]),
    }
    request["workflow"] = workflow
    request["request_hash"] = engine_request_hash(request)
    return request
