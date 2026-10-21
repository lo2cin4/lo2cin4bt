"""Isolated, explicit calendar-window resolution for XM2B-B1a.

This module deliberately has no import-time calendar construction and is not
connected to any existing caller.  It resolves only the three calendars
approved for this isolated contract.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from functools import lru_cache
import re
from typing import Any

import exchange_calendars as xcals
import pandas as pd
from exchange_calendars.errors import NoSessionsError
from exchange_calendars.exchange_calendar_xkrx import XKRXExchangeCalendar
from exchange_calendars.exchange_calendar_xnys import XNYSExchangeCalendar


_NANOSECOND = pd.Timedelta(1, unit="ns")
_PADDING_DAYS = 7
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DATETIME_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}"
    r"(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})$"
)


class CalendarWindowError(ValueError):
    """Typed fail-closed error for the isolated resolver contract."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(f"{code}: {message}")


@dataclass(frozen=True)
class SessionWindow:
    session_label: str
    open_timestamp: pd.Timestamp
    close_timestamp: pd.Timestamp


@dataclass(frozen=True)
class CalendarWindowResolution:
    calendar_id: str
    requested_start: pd.Timestamp
    requested_end_exclusive: pd.Timestamp
    sessions: tuple[SessionWindow, ...]
    timezone: str
    calendar_rules_version: str
    package_bound_min: pd.Timestamp | None
    package_bound_max: pd.Timestamp | None
    construction_start: pd.Timestamp | None
    construction_end_inclusive: pd.Timestamp | None
    materialized_first_session: str | None
    materialized_last_session: str | None


_CALENDAR_CLASS_MAP: dict[str, type[Any]] = {
    "XNYS": XNYSExchangeCalendar,
    "XKRX": XKRXExchangeCalendar,
}
_CALENDAR_TIMEZONE_MAP = {
    "XNYS": "America/New_York",
    "XKRX": "Asia/Seoul",
}


def _error(code: str, message: str) -> CalendarWindowError:
    return CalendarWindowError(code, message)


def _parse_utc_instant(value: Any, *, field: str) -> pd.Timestamp:
    if not isinstance(value, str):
        raise _error(
            "invalid_timestamp",
            f"{field} must be an explicit date/datetime string",
        )
    text = value.strip()
    if not text:
        raise _error("invalid_timestamp", f"{field} must not be empty")
    if text.casefold() in {"today", "now", "nat"}:
        raise _error(
            "implicit_timestamp",
            f"{field} must not use today/now/NaT or another implicit value",
        )
    if not _DATE_RE.fullmatch(text) and not _DATETIME_RE.fullmatch(text):
        raise _error(
            "invalid_timestamp",
            f"{field} must be ISO date-only or timezone-aware datetime",
        )
    try:
        timestamp = pd.Timestamp(text.replace("Z", "+00:00"))
    except (TypeError, ValueError, OverflowError) as exc:
        raise _error("invalid_timestamp", f"{field} is not parseable") from exc
    if pd.isna(timestamp):
        raise _error("invalid_timestamp", f"{field} is NaT")
    if timestamp.tzinfo is None:
        if _DATE_RE.fullmatch(text):
            try:
                date.fromisoformat(text)
            except ValueError as exc:
                raise _error("invalid_timestamp", f"{field} is not ISO date-only") from exc
            timestamp = timestamp.tz_localize("UTC")
        else:
            raise _error(
                "naive_timestamp",
                f"{field} datetime must include an explicit timezone",
            )
    try:
        if timestamp.tzinfo is not None:
            timestamp = timestamp.tz_convert("UTC")
        _ = timestamp.value
    except (OverflowError, TypeError, ValueError) as exc:
        raise _error(
            "timestamp_out_of_range",
            f"{field} is outside signed nanosecond range",
        ) from exc
    return timestamp


def _bound_timestamp(value: Any) -> pd.Timestamp | None:
    if value is None:
        return None
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    else:
        timestamp = timestamp.tz_convert("UTC")
    return timestamp.normalize()


def _class_bounds(calendar_class: type[Any]) -> tuple[
    pd.Timestamp | None, pd.Timestamp | None
]:
    return (
        _bound_timestamp(calendar_class.bound_min()),
        _bound_timestamp(calendar_class.bound_max()),
    )


def _session_label_bounds(
    start: pd.Timestamp, end_exclusive: pd.Timestamp
) -> tuple[date, date]:
    first = start.date()
    last = (end_exclusive - _NANOSECOND).date()
    return first, last


def _validate_package_bounds(
    calendar_id: str,
    first_label: date,
    last_label: date,
    bound_min: pd.Timestamp | None,
    bound_max: pd.Timestamp | None,
) -> None:
    if bound_min is not None and first_label < bound_min.date():
        raise _error(
            "outside_package_bounds",
            f"{calendar_id} request starts before package bound {bound_min.date()}",
        )
    if bound_max is not None and last_label > bound_max.date():
        raise _error(
            "outside_package_bounds",
            f"{calendar_id} request ends after package bound {bound_max.date()}",
        )


def _construction_bounds(
    first_label: date,
    last_label: date,
    bound_min: pd.Timestamp | None,
    bound_max: pd.Timestamp | None,
) -> tuple[date, date]:
    start = first_label - timedelta(days=_PADDING_DAYS)
    end_exclusive = last_label + timedelta(days=_PADDING_DAYS + 1)
    if bound_min is not None:
        start = max(start, bound_min.date())
    if bound_max is not None:
        end_exclusive = min(end_exclusive, bound_max.date())
    if not start < end_exclusive:
        raise _error(
            "calendar_construction_window_invalid",
            "explicit package-safe construction padding is empty",
        )
    return start, end_exclusive


def _to_utc_timestamp(value: Any) -> pd.Timestamp:
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    else:
        timestamp = timestamp.tz_convert("UTC")
    return timestamp


def _exchange_resolution(
    calendar_id: str,
    start: pd.Timestamp,
    end_exclusive: pd.Timestamp,
) -> CalendarWindowResolution:
    return _cached_exchange_resolution(
        calendar_id,
        _CALENDAR_CLASS_MAP[calendar_id],
        start,
        end_exclusive,
    )


@lru_cache(maxsize=128)
def _cached_exchange_resolution(
    calendar_id: str,
    calendar_class: type[Any],
    start: pd.Timestamp,
    end_exclusive: pd.Timestamp,
) -> CalendarWindowResolution:
    bound_min, bound_max = _class_bounds(calendar_class)
    first_label, last_label = _session_label_bounds(start, end_exclusive)
    _validate_package_bounds(
        calendar_id, first_label, last_label, bound_min, bound_max
    )
    construction_start, construction_end = _construction_bounds(
        first_label, last_label, bound_min, bound_max
    )
    try:
        calendar = calendar_class(
            start=construction_start,
            end=construction_end,
        )
        schedule = calendar.schedule
    except NoSessionsError:
        schedule = None
    if schedule is None:
        rows: list[SessionWindow] = []
        timezone = _CALENDAR_TIMEZONE_MAP[calendar_id]
    else:
        rows = [
            SessionWindow(
                session_label=pd.Timestamp(label).strftime("%Y-%m-%d"),
                open_timestamp=_to_utc_timestamp(row["open"]),
                close_timestamp=_to_utc_timestamp(row["close"]),
            )
            for label, row in schedule.iterrows()
            if first_label <= pd.Timestamp(label).date() <= last_label
        ]
        timezone = str(calendar.tz)
    return CalendarWindowResolution(
        calendar_id=calendar_id,
        requested_start=start,
        requested_end_exclusive=end_exclusive,
        sessions=tuple(rows),
        timezone=timezone,
        calendar_rules_version=f"exchange_calendars-{xcals.__version__}",
        package_bound_min=bound_min,
        package_bound_max=bound_max,
        construction_start=pd.Timestamp(construction_start, tz="UTC"),
        construction_end_inclusive=pd.Timestamp(construction_end, tz="UTC"),
        materialized_first_session=rows[0].session_label if rows else None,
        materialized_last_session=rows[-1].session_label if rows else None,
    )


def _crypto_resolution(
    start: pd.Timestamp, end_exclusive: pd.Timestamp
) -> CalendarWindowResolution:
    first_label, last_label = _session_label_bounds(start, end_exclusive)
    rows = tuple(
        SessionWindow(
            session_label=(first_label + timedelta(days=offset)).isoformat(),
            open_timestamp=pd.Timestamp(
                first_label + timedelta(days=offset), tz="UTC"
            ),
            close_timestamp=pd.Timestamp(
                first_label + timedelta(days=offset + 1), tz="UTC"
            ),
        )
        for offset in range((last_label - first_label).days + 1)
    )
    return CalendarWindowResolution(
        calendar_id="CRYPTO_24_7",
        requested_start=start,
        requested_end_exclusive=end_exclusive,
        sessions=rows,
        timezone="UTC",
        calendar_rules_version="crypto_24_7.v1",
        package_bound_min=None,
        package_bound_max=None,
        construction_start=None,
        construction_end_inclusive=None,
        materialized_first_session=rows[0].session_label if rows else None,
        materialized_last_session=rows[-1].session_label if rows else None,
    )


def resolve_calendar_window(
    calendar_id: Any,
    start: Any,
    end_exclusive: Any,
) -> CalendarWindowResolution:
    """Resolve an explicit left-closed/right-open calendar window.

    This is an isolated B1a API.  It does not infer legacy execution
    end_date semantics and does not connect to existing callers.
    """

    if not isinstance(calendar_id, str) or not calendar_id.strip():
        raise _error("unknown_calendar", "calendar_id must be a supported string")
    normalized_calendar = calendar_id.strip()
    if normalized_calendar not in {*_CALENDAR_CLASS_MAP, "CRYPTO_24_7"}:
        raise _error("unknown_calendar", f"unsupported calendar {normalized_calendar}")
    requested_start = _parse_utc_instant(start, field="start")
    requested_end = _parse_utc_instant(end_exclusive, field="end_exclusive")
    if requested_start >= requested_end:
        raise _error(
            "window_order",
            "start must be strictly earlier than end_exclusive",
        )
    if normalized_calendar == "CRYPTO_24_7":
        return _crypto_resolution(requested_start, requested_end)
    return _exchange_resolution(
        normalized_calendar, requested_start, requested_end
    )


def validate_calendar_window_start(
    calendar_id: Any,
    value: Any,
    *,
    field: str,
) -> None:
    """Validate a start against an explicit one-day calendar construction.

    The default calendar object's loaded first/last session is an observation
    window, not a historical package bound.  Constructing an explicit window
    lets supported historical dates such as XNYS 2000 and 2006 resolve while
    retaining typed failures for malformed timestamps and true package bounds.
    """

    requested_start = _parse_utc_instant(value, field=field)
    try:
        requested_end = requested_start + pd.Timedelta(days=1)
        _ = requested_end.value
    except (OverflowError, TypeError, ValueError) as exc:
        raise _error(
            "timestamp_out_of_range",
            f"{field} cannot form an explicit one-day validation window",
        ) from exc
    resolve_calendar_window(
        calendar_id,
        requested_start.isoformat(),
        requested_end.isoformat(),
    )


def session_window_records(
    resolution: CalendarWindowResolution,
) -> list[dict[str, str]]:
    """Render a resolution as the stable transport metadata shape."""

    def render(value: pd.Timestamp) -> str:
        return value.isoformat().replace("+00:00", "Z")

    return [
        {
            "session_label": row.session_label,
            "open_timestamp": render(row.open_timestamp),
            "close_timestamp": render(row.close_timestamp),
        }
        for row in resolution.sessions
    ]


def validate_session_window_records(
    calendar_id: Any,
    start: Any,
    end_exclusive: Any,
    records: Any,
    *,
    row_labels: set[str] | None = None,
) -> list[dict[str, str]]:
    """Validate supplied metadata against the explicit resolver output.

    The resolver supplies schedule identity; this function only checks that a
    transport preserved that identity and that row labels are covered.  It is
    deliberately not an independent official-calendar signature.
    """

    resolution = resolve_calendar_window(calendar_id, start, end_exclusive)
    if not isinstance(records, list):
        raise _error("session_metadata_invalid", "session_windows must be a list")
    normalized: list[dict[str, str]] = []
    previous: str | None = None
    seen: set[str] = set()
    for index, value in enumerate(records):
        if not isinstance(value, dict):
            raise _error("session_metadata_invalid", f"session_windows[{index}] must be an object")
        label = value.get("session_label")
        opened = value.get("open_timestamp")
        closed = value.get("close_timestamp")
        if not isinstance(label, str) or not _DATE_RE.fullmatch(label):
            raise _error("session_metadata_invalid", f"session_windows[{index}] has an invalid label")
        if label in seen:
            raise _error("session_metadata_duplicate", f"duplicate session label {label}")
        if previous is not None and label <= previous:
            raise _error("session_metadata_order", "session labels must be strictly ascending")
        _parse_utc_instant(opened, field=f"session_windows[{index}].open_timestamp")
        _parse_utc_instant(closed, field=f"session_windows[{index}].close_timestamp")
        opened_ts = _parse_utc_instant(opened, field="open_timestamp")
        closed_ts = _parse_utc_instant(closed, field="close_timestamp")
        if not opened_ts < closed_ts:
            raise _error("session_metadata_invalid", f"session {label} open must precede close")
        normalized.append(
            {
                "session_label": label,
                "open_timestamp": opened,
                "close_timestamp": closed,
            }
        )
        seen.add(label)
        previous = label
    expected = session_window_records(resolution)
    if normalized != expected:
        raise _error(
            "session_metadata_mismatch",
            f"session_windows do not match the declared {calendar_id} window",
        )
    if row_labels and not row_labels.issubset(seen):
        missing = sorted(row_labels - seen)
        raise _error(
            "calendar_session_missing",
            f"row session labels are absent from supplied schedule: {missing}",
        )
    return normalized


__all__ = [
    "CalendarWindowError",
    "CalendarWindowResolution",
    "SessionWindow",
    "resolve_calendar_window",
    "validate_calendar_window_start",
    "session_window_records",
    "validate_session_window_records",
]
