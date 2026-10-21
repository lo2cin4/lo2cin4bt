"""Shared request-window identities and coverage validation; no product imports."""
from __future__ import annotations

import hashlib
import json
import re
from datetime import date, datetime
from typing import Any, Dict, Mapping, Optional

REQUEST_COVERAGE_CONTRACT_VERSION = "xm2c-1"

def _stable_hash(value: Mapping[str, Any]) -> str:
    encoded = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _validate_exact_fields(
    payload: Mapping[str, Any],
    expected_fields: set[str],
    label: str,
) -> None:
    missing_fields = sorted(expected_fields - set(payload))
    unknown_fields = sorted(set(payload) - expected_fields)
    if missing_fields or unknown_fields:
        raise ValueError(
            f"{label} fields are invalid: "
            f"missing={missing_fields}, unknown={unknown_fields}"
        )


_XM2C_HASH_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_XM2C_WINDOW_FIELDS = {
    "kind",
    "start",
    "end_exclusive",
    "boundary",
    "calendar_id",
    "timezone",
    "calendar_rules_version",
    "calendar_logical_rows_hash",
    "identity_hash",
}
_XM2C_COVERAGE_FIELDS = {
    "coverage_kind",
    "calendar_identity",
    "requested_window_identity_hash",
    "session_window_table",
    "session_window_table_logical_hash",
    "first_session_label",
    "last_session_label",
    "session_count",
    "row_count",
    "coverage_identity_hash",
}
_XM2C_CALENDAR_IDENTITY_FIELDS = {
    "calendar_id",
    "timezone",
    "calendar_rules_version",
    "logical_rows_hash",
}


def build_window_identity(
    *,
    kind: str,
    start: str,
    end_exclusive: str,
    calendar_id: str,
    timezone: str,
    calendar_rules_version: str,
    calendar_logical_rows_hash: str,
    boundary: str = "left_closed_right_open",
) -> Dict[str, str]:
    """Build a canonical XM-2C window identity with its content hash."""
    window = {
        "kind": kind,
        "start": start,
        "end_exclusive": end_exclusive,
        "boundary": boundary,
        "calendar_id": calendar_id,
        "timezone": timezone,
        "calendar_rules_version": calendar_rules_version,
        "calendar_logical_rows_hash": calendar_logical_rows_hash,
    }
    _validate_window_identity(window, require_hash=False)
    window["identity_hash"] = _stable_hash(window)
    return window


def build_materialized_coverage(
    window: Mapping[str, Any],
    *,
    session_window_table: str,
    session_window_table_logical_hash: str,
    first_session_label: Optional[str],
    last_session_label: Optional[str],
    session_count: int,
    row_count: int,
    coverage_kind: str = "session_windows",
) -> Dict[str, Any]:
    """Build coverage metadata; row_count is deliberately separate from session_count."""
    _validate_window_identity(window, require_hash=True)
    coverage = {
        "coverage_kind": coverage_kind,
        "calendar_identity": {
            "calendar_id": window["calendar_id"],
            "timezone": window["timezone"],
            "calendar_rules_version": window["calendar_rules_version"],
            "logical_rows_hash": window["calendar_logical_rows_hash"],
        },
        "requested_window_identity_hash": window["identity_hash"],
        "session_window_table": session_window_table,
        "session_window_table_logical_hash": session_window_table_logical_hash,
        "first_session_label": first_session_label,
        "last_session_label": last_session_label,
        "session_count": session_count,
        "row_count": row_count,
    }
    coverage["coverage_identity_hash"] = _stable_hash(coverage)
    _validate_materialized_coverage(coverage, window)
    return coverage


def validate_request_coverage_contract(payload: Mapping[str, Any]) -> None:
    """Validate the opt-in B1 contract without inferring missing metadata."""
    if not isinstance(payload, Mapping):
        raise ValueError("EngineRequest request_coverage must be an object")
    expected = {"contract_version", "execution", "references"}
    _validate_exact_fields(payload, expected, "EngineRequest request_coverage")
    if payload.get("contract_version") != REQUEST_COVERAGE_CONTRACT_VERSION:
        raise ValueError(
            "EngineRequest request_coverage contract_version must be "
            f"{REQUEST_COVERAGE_CONTRACT_VERSION}"
        )
    _validate_stream_request_coverage(payload["execution"], "execution")
    references = payload["references"]
    if not isinstance(references, Mapping):
        raise ValueError("EngineRequest request_coverage.references must be an object")
    for feature_id, stream in references.items():
        if not isinstance(feature_id, str) or not feature_id.strip():
            raise ValueError("EngineRequest request_coverage reference id must not be empty")
        _validate_stream_request_coverage(stream, f"reference[{feature_id}]")


def _validate_stream_request_coverage(payload: Any, label: str) -> None:
    if not isinstance(payload, Mapping):
        raise ValueError(f"EngineRequest request_coverage {label} must be an object")
    expected = {"declared_request_window", "materialized_coverage"}
    if "materialized_coverage" not in payload:
        expected.remove("materialized_coverage")
    _validate_exact_fields(payload, expected, f"EngineRequest request_coverage {label}")
    window = payload["declared_request_window"]
    _validate_window_identity(window, require_hash=True)
    coverage = payload.get("materialized_coverage")
    if coverage is not None:
        _validate_materialized_coverage(coverage, window)


def _validate_window_identity(payload: Any, *, require_hash: bool) -> None:
    if not isinstance(payload, Mapping):
        raise ValueError("request window identity must be an object")
    expected = set(_XM2C_WINDOW_FIELDS)
    if not require_hash:
        expected.remove("identity_hash")
    _validate_exact_fields(payload, expected, "request window identity")
    if payload["kind"] not in {"instant", "session_date"}:
        raise ValueError("request window identity kind is unknown")
    if payload["boundary"] != "left_closed_right_open":
        raise ValueError("request window identity boundary must be left_closed_right_open")
    for field in (
        "start",
        "end_exclusive",
        "calendar_id",
        "timezone",
        "calendar_rules_version",
        "calendar_logical_rows_hash",
    ):
        if not isinstance(payload[field], str) or not payload[field].strip():
            raise ValueError(f"request window identity {field} must not be empty")
    if not _XM2C_HASH_PATTERN.fullmatch(payload["calendar_logical_rows_hash"]):
        raise ValueError("request window identity calendar_logical_rows_hash is invalid")
    if payload["kind"] == "session_date":
        try:
            start_date = date.fromisoformat(payload["start"])
            end_date = date.fromisoformat(payload["end_exclusive"])
        except ValueError as error:
            raise ValueError("request window session_date bounds must be YYYY-MM-DD") from error
        if start_date >= end_date:
            raise ValueError("request window start must be before end_exclusive")
    else:
        start = _parse_xm2c_instant(payload["start"], "start")
        end = _parse_xm2c_instant(payload["end_exclusive"], "end_exclusive")
        if start >= end:
            raise ValueError("request window start must be before end_exclusive")
    if require_hash:
        identity_hash = payload.get("identity_hash")
        if not isinstance(identity_hash, str) or not _XM2C_HASH_PATTERN.fullmatch(identity_hash):
            raise ValueError("request window identity_hash is missing or invalid")
        expected_hash = _stable_hash(
            {key: payload[key] for key in sorted(_XM2C_WINDOW_FIELDS - {"identity_hash"})}
        )
        if identity_hash != expected_hash:
            raise ValueError("request window identity_hash does not match canonical content")


def _parse_xm2c_instant(value: str, field: str) -> datetime:
    if "T" not in value or not re.search(r"(?:Z|[+-][0-9]{2}:[0-9]{2})$", value):
        raise ValueError(f"request window {field} must be a timezone-aware RFC3339 instant")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError(f"request window {field} must be a timezone-aware RFC3339 instant") from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"request window {field} must be a timezone-aware RFC3339 instant")
    return parsed


def _validate_materialized_coverage(payload: Any, window: Mapping[str, Any]) -> None:
    if not isinstance(payload, Mapping):
        raise ValueError("materialized_coverage must be an object")
    _validate_exact_fields(payload, _XM2C_COVERAGE_FIELDS, "materialized_coverage")
    if payload["coverage_kind"] != "session_windows":
        raise ValueError("materialized_coverage coverage_kind is unknown")
    calendar_identity = payload["calendar_identity"]
    _validate_exact_fields(
        calendar_identity, _XM2C_CALENDAR_IDENTITY_FIELDS, "materialized_coverage calendar_identity"
    )
    expected_identity = {
        "calendar_id": window["calendar_id"],
        "timezone": window["timezone"],
        "calendar_rules_version": window["calendar_rules_version"],
        "logical_rows_hash": window["calendar_logical_rows_hash"],
    }
    if dict(calendar_identity) != expected_identity:
        raise ValueError("materialized_coverage calendar identity does not match request window")
    if payload["requested_window_identity_hash"] != window["identity_hash"]:
        raise ValueError("materialized_coverage requested window identity mismatch")
    if not isinstance(payload["session_window_table"], str) or not payload["session_window_table"].strip():
        raise ValueError("materialized_coverage session_window_table must not be empty")
    for field in ("session_window_table_logical_hash",):
        if not isinstance(payload[field], str) or not _XM2C_HASH_PATTERN.fullmatch(payload[field]):
            raise ValueError(f"materialized_coverage {field} is invalid")
    for field in ("session_count", "row_count"):
        if isinstance(payload[field], bool) or not isinstance(payload[field], int) or payload[field] < 0:
            raise ValueError(f"materialized_coverage {field} must be a non-negative integer")
    first = payload["first_session_label"]
    last = payload["last_session_label"]
    if payload["session_count"] == 0:
        if first is not None or last is not None:
            raise ValueError("materialized_coverage empty coverage must have null session labels")
    else:
        if not isinstance(first, str) or not isinstance(last, str):
            raise ValueError("materialized_coverage non-empty coverage requires session labels")
        if first > last or not _coverage_label_in_window(first, window) or not _coverage_label_in_window(last, window):
            raise ValueError("materialized_coverage session labels exceed request window")
    coverage_hash = payload.get("coverage_identity_hash")
    if not isinstance(coverage_hash, str) or not _XM2C_HASH_PATTERN.fullmatch(coverage_hash):
        raise ValueError("materialized_coverage coverage_identity_hash is missing or invalid")
    expected_hash = _stable_hash(
        {key: payload[key] for key in sorted(_XM2C_COVERAGE_FIELDS - {"coverage_identity_hash"})}
    )
    if coverage_hash != expected_hash:
        raise ValueError("materialized_coverage coverage_identity_hash does not match canonical content")


def _coverage_label_in_window(label: str, window: Mapping[str, Any]) -> bool:
    try:
        value = date.fromisoformat(label)
        if window["kind"] == "session_date":
            start = date.fromisoformat(window["start"])
            end = date.fromisoformat(window["end_exclusive"])
        else:
            start = date.fromisoformat(window["start"][:10])
            end = date.fromisoformat(window["end_exclusive"][:10])
    except ValueError:
        return False
    return start <= value < end
