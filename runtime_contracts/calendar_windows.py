"""Registered source and execution calendars with explicit window coverage."""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import date, timedelta
from functools import cached_property, lru_cache
import hashlib
import io
import json
from pathlib import Path
import re
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd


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


_STATIC_ROOT = Path(__file__).resolve().parents[1] / "rust/lo2cin4bt_core/data/static_calendars"
_STATIC_FIRST, _STATIC_LAST = date(1990, 1, 1), date(2035, 12, 31)
# Class-level bounds from the same pinned package that generated the tables.
_STATIC_PACKAGE_BOUNDS = {
    "XNYS": (None, None),
    "XKRX": ("1956-01-01", "2050-12-31"),
}


@lru_cache(maxsize=1)
def _exchange_classes() -> dict[str, type[Any]]:
    from exchange_calendars.exchange_calendar_xkrx import XKRXExchangeCalendar
    from exchange_calendars.exchange_calendar_xnys import XNYSExchangeCalendar
    from pandas.tseries.offsets import CustomBusinessDay

    class BoundedXNYSCalendar(XNYSExchangeCalendar):
        def __init__(self, *, start: date, end: date) -> None:
            self._holiday_bounds = pd.Timestamp(start), pd.Timestamp(end)
            super().__init__(start=start, end=end)

        @cached_property
        def day(self) -> CustomBusinessDay:
            regular = self.regular_holidays.holidays(*self._holiday_bounds)
            return CustomBusinessDay(
                holidays=[*self.adhoc_holidays, *regular], weekmask=self.weekmask
            )

    return {"XNYS": BoundedXNYSCalendar, "XKRX": XKRXExchangeCalendar}


class _CalendarClassOverrides(dict[str, type[Any]]):
    def __missing__(self, key: str) -> type[Any]:
        return _exchange_classes()[key]


_CALENDAR_CLASS_MAP = _CalendarClassOverrides()


@dataclass(frozen=True)
class CalendarRegistration:
    timezone: str
    source: str
    resolver: str
    versions: tuple[str, ...]
    independent: bool
    execution: bool
    path: str | None = None
    sha256: str | None = None
    source_session_column: str = "__event_date__"
    coverage_start: str | None = None
    coverage_end_exclusive: str | None = None

    @property
    def version(self) -> str:
        return self.versions[-1]


def _error(code: str, message: str) -> CalendarWindowError:
    return CalendarWindowError(code, message)


@lru_cache(maxsize=1)
def _calendar_registry() -> dict[str, CalendarRegistration]:
    payload = json.loads(Path(__file__).with_name("calendar_registry.json").read_text(encoding="utf-8"))
    registrations = {}
    for calendar_id, record in payload.items():
        entry = CalendarRegistration(**{**record, "versions": tuple(record["versions"])})
        ZoneInfo(entry.timezone)
        if (not re.fullmatch(r"[A-Z][A-Z0-9_]*", calendar_id)
            or not entry.source.strip()
            or not entry.versions or any(not version.strip() for version in entry.versions)
            or len(set(entry.versions)) != len(entry.versions)):
            raise _error("calendar_registration_invalid", f"{calendar_id} has invalid identity metadata")
        if entry.resolver in {"observed_dates", "session_csv"}:
            if not entry.path or not re.fullmatch(r"[a-f0-9]{64}", entry.sha256 or ""):
                raise _error("calendar_registration_invalid", f"{calendar_id} requires a pinned schedule file")
        if entry.resolver == "observed_dates" and (entry.independent or entry.execution):
            raise _error("calendar_registration_invalid", f"{calendar_id} observations cannot establish a schedule")
        if entry.resolver == "session_csv":
            left = date.fromisoformat(entry.coverage_start or "")
            right = date.fromisoformat(entry.coverage_end_exclusive or "")
            if left >= right:
                raise _error("calendar_registration_invalid", f"{calendar_id} coverage window is invalid")
        registrations[calendar_id] = entry
    return registrations


def calendar_registration(calendar_id: Any) -> CalendarRegistration:
    """Return the single code-managed authority for a calendar."""
    if not isinstance(calendar_id, str) or calendar_id.strip() not in _calendar_registry():
        raise _error("unknown_calendar", f"unsupported calendar {calendar_id}")
    return _calendar_registry()[calendar_id.strip()]


def validate_calendar_id(calendar_id: Any) -> None:
    calendar_registration(calendar_id)


def validate_independent_source_calendar_id(calendar_id: Any) -> None:
    if not calendar_registration(calendar_id).independent:
        raise _error("source_schedule_required", f"{calendar_id} does not have an independent source schedule")


def validate_execution_calendar_id(calendar_id: Any) -> None:
    if not calendar_registration(calendar_id).execution:
        raise _error("not_execution_calendar", f"{calendar_id} is not an execution calendar")


def source_session_column_for_calendar(calendar_id: str) -> str:
    return calendar_registration(calendar_id).source_session_column


def _workflow_bounds(window: Any) -> tuple[pd.Timestamp, pd.Timestamp]:
    if not isinstance(window, dict) or not window.get("history_start") or not window.get("end"):
        raise _error("calendar_window_missing", "workflow requires history_start and end")
    return _to_utc_timestamp(window["history_start"]), _to_utc_timestamp(window["end"]) + pd.Timedelta(days=1)


def validate_bounded_reference_window(calendar_id: str, window: Any) -> None:
    if calendar_registration(calendar_id).resolver in {"observed_dates", "session_csv"}:
        start, end = _workflow_bounds(window)
        resolve_calendar_window(calendar_id, start.isoformat(), end.isoformat())


def validate_previous_source_calendar(
    calendar_id: str,
    timezone: str,
    execution_calendar_id: str,
    workflow_window: dict[str, Any],
    source_window: dict[str, Any] | None,
) -> None:
    """Verify calendar coverage before requesting market data."""
    validate_independent_source_calendar_id(calendar_id)
    if timezone != calendar_registration(calendar_id).timezone:
        raise _error("calendar_timezone_mismatch", f"{calendar_id} uses a different timezone")
    start, end = _workflow_bounds(workflow_window)
    execution = resolve_calendar_window(execution_calendar_id, start.isoformat(), end.isoformat())
    if not execution.sessions:
        raise _error("calendar_window_empty", f"{execution_calendar_id} has no execution sessions")
    source = resolve_calendar_window(
        calendar_id,
        source_window.get("start") if source_window else start.isoformat(),
        source_window.get("end_exclusive") if source_window else end.isoformat(),
    )
    first = execution.sessions[0].session_label
    last = execution.sessions[-1].session_label
    if (
        not source.sessions
        or source.sessions[0].session_label > first
        or source.sessions[-1].session_label < last
    ):
        raise _error("source_schedule_coverage", f"{calendar_id} does not bracket execution sessions {first} through {last}")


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
    first, last = _session_label_bounds(start, end_exclusive)
    if (
        calendar_id in _STATIC_PACKAGE_BOUNDS
        and calendar_id not in _CALENDAR_CLASS_MAP
        and _STATIC_FIRST <= first <= last <= _STATIC_LAST
    ):
        return _static_exchange_resolution(calendar_id, start, end_exclusive)
    return _cached_exchange_resolution(
        calendar_id,
        _CALENDAR_CLASS_MAP[calendar_id],
        start,
        end_exclusive,
    )


@lru_cache(maxsize=2)
def _static_schedule(calendar_id: str) -> tuple[str, str, list[str], pd.DataFrame]:
    manifest = json.loads((_STATIC_ROOT / "manifest.json").read_bytes())
    entry = manifest["calendars"][calendar_id]
    raw = (_STATIC_ROOT / entry["file"]).read_bytes().replace(b"\r\n", b"\n")
    if hashlib.sha256(raw).hexdigest() != entry["sha256"]:
        raise _error("calendar_source_hash", f"{calendar_id} static schedule hash mismatch")
    frame = pd.read_csv(io.BytesIO(raw))
    labels = frame["session_label"].tolist()
    return manifest["source_package"], entry["timezone"], labels, frame


@lru_cache(maxsize=128)
def _static_exchange_resolution(
    calendar_id: str, start: pd.Timestamp, end_exclusive: pd.Timestamp,
) -> CalendarWindowResolution:
    first, last = _session_label_bounds(start, end_exclusive)
    version, timezone, labels, frame = _static_schedule(calendar_id)
    left = bisect_left(labels, first.isoformat())
    right = bisect_right(labels, last.isoformat())
    selected = frame.iloc[left:right]
    opened = selected["open_utc_sec"]
    rows = tuple(SessionWindow(*values) for values in zip(
        labels[left:right],
        pd.to_datetime(opened, unit="s", utc=True),
        pd.to_datetime(opened + selected["duration_sec"], unit="s", utc=True),
        strict=True,
    ))
    minimum, maximum = _STATIC_PACKAGE_BOUNDS[calendar_id]
    bound_min, bound_max = _bound_timestamp(minimum), _bound_timestamp(maximum)
    construction_start, construction_end = _construction_bounds(first, last, bound_min, bound_max)
    return CalendarWindowResolution(
        calendar_id=calendar_id,
        requested_start=start,
        requested_end_exclusive=end_exclusive,
        sessions=rows,
        timezone=timezone,
        calendar_rules_version=version,
        package_bound_min=bound_min,
        package_bound_max=bound_max,
        construction_start=pd.Timestamp(construction_start, tz="UTC"),
        construction_end_inclusive=pd.Timestamp(construction_end, tz="UTC"),
        materialized_first_session=rows[0].session_label if rows else None,
        materialized_last_session=rows[-1].session_label if rows else None,
    )


@lru_cache(maxsize=128)
def _cached_exchange_resolution(
    calendar_id: str,
    calendar_class: type[Any],
    start: pd.Timestamp,
    end_exclusive: pd.Timestamp,
) -> CalendarWindowResolution:
    from exchange_calendars import __version__
    from exchange_calendars.errors import NoSessionsError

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
        timezone = calendar_registration(calendar_id).timezone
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
        calendar_rules_version=f"exchange_calendars-{__version__}",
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


def _registered_schedule_bytes(entry: CalendarRegistration) -> bytes:
    root = Path(__file__).resolve().parents[1] / "workspace/datasets"
    path = (root / (entry.path or "")).resolve()
    if not path.is_relative_to(root.resolve()):
        raise _error("calendar_registration_invalid", "schedule path must stay in workspace/datasets")
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise _error("calendar_source_missing", f"schedule unavailable: {path}") from exc
    if hashlib.sha256(raw).hexdigest() != entry.sha256:
        raise _error("calendar_source_hash", f"schedule hash mismatch: {path}")
    return raw


@lru_cache(maxsize=16)
def _registered_session_rows(entry: CalendarRegistration) -> tuple[SessionWindow, ...]:
    frame = pd.read_csv(io.BytesIO(_registered_schedule_bytes(entry)), dtype=str, keep_default_na=False)
    required = ("session_label", "open_timestamp", "close_timestamp")
    if tuple(frame.columns) != required:
        raise _error("calendar_source_invalid", "schedule requires session_label, open_timestamp and close_timestamp")
    coverage_start = date.fromisoformat(entry.coverage_start or "")
    coverage_end = date.fromisoformat(entry.coverage_end_exclusive or "")
    rows = []
    previous = ""
    for label, opened, closed in frame.itertuples(index=False, name=None):
        if not _DATE_RE.fullmatch(label) or label <= previous:
            raise _error("calendar_source_invalid", f"invalid or unordered schedule label {label}")
        try:
            day = date.fromisoformat(label)
        except ValueError as exc:
            raise _error("calendar_source_invalid", f"invalid schedule label {label}") from exc
        if not (coverage_start <= day < coverage_end):
            raise _error("calendar_source_invalid", f"schedule label {label} is outside declared coverage")
        if not _DATETIME_RE.fullmatch(opened) or not _DATETIME_RE.fullmatch(closed):
            raise _error("calendar_source_invalid", f"session {label} requires timezone-aware timestamps")
        open_time = _parse_utc_instant(opened, field="open_timestamp")
        close_time = _parse_utc_instant(closed, field="close_timestamp")
        if open_time >= close_time:
            raise _error("calendar_source_invalid", f"session {label} open must precede close")
        rows.append(SessionWindow(label, open_time, close_time))
        previous = label
    return tuple(rows)


def _session_csv_resolution(
    calendar_id: str, entry: CalendarRegistration, start: pd.Timestamp, end_exclusive: pd.Timestamp,
) -> CalendarWindowResolution:
    first, last = _session_label_bounds(start, end_exclusive)
    coverage_start = date.fromisoformat(entry.coverage_start or "")
    coverage_end = date.fromisoformat(entry.coverage_end_exclusive or "")
    if first < coverage_start or last >= coverage_end:
        raise _error("calendar_out_of_bounds", f"{calendar_id} request exceeds registered schedule coverage")
    rows = tuple(row for row in _registered_session_rows(entry) if first.isoformat() <= row.session_label <= last.isoformat())
    return CalendarWindowResolution(
        calendar_id=calendar_id, requested_start=start, requested_end_exclusive=end_exclusive,
        sessions=rows, timezone=entry.timezone, calendar_rules_version=entry.version,
        package_bound_min=pd.Timestamp(coverage_start, tz="UTC"),
        package_bound_max=pd.Timestamp(coverage_end, tz="UTC"),
        construction_start=None, construction_end_inclusive=None,
        materialized_first_session=rows[0].session_label if rows else None,
        materialized_last_session=rows[-1].session_label if rows else None,
    )


def _observed_resolution(calendar_id: str, entry: CalendarRegistration, start: pd.Timestamp, end_exclusive: pd.Timestamp) -> CalendarWindowResolution:
    """Bounded observed-date authority, with modeled day bounds, not a release schedule."""
    raw = _registered_schedule_bytes(entry)
    dates = pd.to_datetime(pd.read_csv(io.BytesIO(raw), usecols=["DATE"])["DATE"], format="%m/%d/%Y")
    if dates.empty or dates.duplicated().any() or not dates.is_monotonic_increasing:
        raise _error("calendar_source_invalid", "bounded VIX observation dates are invalid")
    # Observations are labeled by New York date, while the ingress window is
    # UTC. Include every modeled local-day session intersecting that same
    # half-open window, including the local date before a UTC-midnight start.
    first = start.tz_convert(entry.timezone).date()
    last = (end_exclusive - _NANOSECOND).tz_convert(entry.timezone).date()
    if first < dates.iloc[0].date() or last > dates.iloc[-1].date():
        raise _error("calendar_out_of_bounds", "requested window exceeds bounded VIX observations")
    rows = []
    for value in dates:
        day = value.date()
        if first <= day <= last:
            opening = pd.Timestamp(day).tz_localize(entry.timezone)
            closing = (pd.Timestamp(day + timedelta(days=1)).tz_localize(entry.timezone) - pd.Timedelta(seconds=1))
            rows.append(SessionWindow(day.isoformat(), opening.tz_convert("UTC"), closing.tz_convert("UTC")))
    return CalendarWindowResolution(
        calendar_id=calendar_id, requested_start=start, requested_end_exclusive=end_exclusive,
        sessions=tuple(rows), timezone=entry.timezone,
        calendar_rules_version=entry.version,
        package_bound_min=pd.Timestamp(dates.iloc[0], tz="UTC"), package_bound_max=pd.Timestamp(dates.iloc[-1], tz="UTC"),
        construction_start=None, construction_end_inclusive=None,
        materialized_first_session=rows[0].session_label if rows else None,
        materialized_last_session=rows[-1].session_label if rows else None,
    )
def resolve_calendar_window(
    calendar_id: Any,
    start: Any,
    end_exclusive: Any,
) -> CalendarWindowResolution:
    """Resolve an explicit left-closed/right-open calendar window.

    The caller supplies both boundaries explicitly.
    """

    entry = calendar_registration(calendar_id)
    normalized_calendar = calendar_id.strip()
    requested_start = _parse_utc_instant(start, field="start")
    requested_end = _parse_utc_instant(end_exclusive, field="end_exclusive")
    if requested_start >= requested_end:
        raise _error(
            "window_order",
            "start must be strictly earlier than end_exclusive",
        )
    if entry.resolver == "continuous_utc":
        resolution = _crypto_resolution(requested_start, requested_end)
    elif entry.resolver == "observed_dates":
        resolution = _observed_resolution(normalized_calendar, entry, requested_start, requested_end)
    elif entry.resolver == "session_csv":
        resolution = _session_csv_resolution(normalized_calendar, entry, requested_start, requested_end)
    elif entry.resolver == "exchange_calendars":
        resolution = _exchange_resolution(normalized_calendar, requested_start, requested_end)
    else:
        raise _error("calendar_registration_invalid", f"{normalized_calendar} has an unknown resolver")
    if (
        resolution.calendar_id != normalized_calendar
        or resolution.timezone != entry.timezone
        or resolution.calendar_rules_version != entry.version
    ):
        raise _error("calendar_identity_mismatch", f"{normalized_calendar} resolved identity differs from registry")
    return resolution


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
