"""Exact provider bar timestamp normalization for session-aligned bars."""

from __future__ import annotations

from typing import Any

import pandas as pd

from runtime_contracts.calendar_windows import (
    CalendarWindowError,
    resolve_calendar_window,
)


def typed_intraday_duration(bar_spec: Any) -> pd.Timedelta:
    if (
        not isinstance(bar_spec, dict)
        or bar_spec.get("aggregation") != "time"
        or bar_spec.get("unit") not in {"minute", "hour"}
    ):
        raise ValueError("Provider intraday bar_spec requires minute or hour time bars")
    step = bar_spec.get("step")
    if not isinstance(step, int) or isinstance(step, bool) or step < 1:
        raise ValueError("Provider intraday BarSpec step must be positive")
    if bar_spec["unit"] == "minute":
        return pd.Timedelta(step, unit="minute")
    return pd.Timedelta(step, unit="hour")


def normalize_native_bar_open_keys(
    row_keys: pd.DatetimeIndex,
    *,
    bar_spec: Any,
    timestamp_convention: str,
    calendar_id: str,
) -> pd.DatetimeIndex:
    """Convert native bar-open keys without extending a partial bar past close."""

    if timestamp_convention not in {"bar_open", "bar_close"}:
        raise ValueError("Provider requires timestamp_convention=bar_open or bar_close")
    if row_keys.tz is None:
        raise ValueError("Provider intraday row keys must be timezone-aware")

    duration = typed_intraday_duration(bar_spec)
    if calendar_id == "CRYPTO_24_7":
        return row_keys if timestamp_convention == "bar_open" else row_keys + duration
    opens, closes, _, _ = resolve_session_bar_bounds(
        row_keys,
        bar_spec=bar_spec,
        # Incoming provider keys always label bar opens; the requested
        # convention below controls the output, not interpretation of input.
        timestamp_convention="bar_open",
        calendar_id=calendar_id,
    )
    return opens if timestamp_convention == "bar_open" else closes


def resolve_xnys_session_bar_bounds(
    row_keys: pd.DatetimeIndex,
    *,
    bar_spec: Any,
    timestamp_convention: str,
) -> tuple[
    pd.DatetimeIndex,
    pd.DatetimeIndex,
    list[str],
    dict[str, tuple[pd.Timestamp, pd.Timestamp]],
]:
    """Backward-compatible XNYS wrapper around the explicit resolver."""

    return resolve_session_bar_bounds(
        row_keys,
        bar_spec=bar_spec,
        timestamp_convention=timestamp_convention,
        calendar_id="XNYS",
    )


def resolve_session_bar_bounds(
    row_keys: pd.DatetimeIndex,
    *,
    bar_spec: Any,
    timestamp_convention: str,
    calendar_id: str,
) -> tuple[
    pd.DatetimeIndex,
    pd.DatetimeIndex,
    list[str],
    dict[str, tuple[pd.Timestamp, pd.Timestamp]],
]:
    """Resolve exact session-open-aligned bars from explicit schedule metadata."""

    if timestamp_convention not in {"bar_open", "bar_close"}:
        raise ValueError("Provider requires timestamp_convention=bar_open or bar_close")
    if row_keys.empty:
        raise ValueError("Provider intraday row keys must not be empty")
    if row_keys.tz is None:
        raise ValueError("Provider intraday row keys must be timezone-aware")

    duration = typed_intraday_duration(bar_spec)
    utc_keys = row_keys.tz_convert("UTC")
    first = utc_keys.min().normalize()
    last = utc_keys.max().normalize() + pd.Timedelta(days=1)
    try:
        resolution = resolve_calendar_window(
            calendar_id,
            first.isoformat().replace("+00:00", "Z"),
            last.isoformat().replace("+00:00", "Z"),
        )
    except CalendarWindowError as exc:
        raise ValueError(f"calendar {calendar_id} cannot resolve session schedule: {exc}") from exc
    opens: list[pd.Timestamp] = []
    closes: list[pd.Timestamp] = []
    labels: list[str] = []
    windows: dict[str, tuple[pd.Timestamp, pd.Timestamp]] = {}
    for row_key in utc_keys:
        matching = [
            row
            for row in resolution.sessions
            if (
                row.open_timestamp <= row_key < row.close_timestamp
                if timestamp_convention == "bar_open"
                else row.open_timestamp < row_key <= row.close_timestamp
            )
        ]
        if len(matching) != 1:
            raise ValueError(f"Provider timestamp {row_key} is not inside one {calendar_id} session")
        session = matching[0]
        session_open = session.open_timestamp
        session_close = session.close_timestamp
        if timestamp_convention == "bar_open":
            opened = row_key
            closed = min(opened + duration, session_close)
        else:
            closed = row_key
            if closed == session_close:
                elapsed = session_close - session_open
                bucket_index = int((elapsed - pd.Timedelta(1, unit="ns")) // duration)
                opened = session_open + bucket_index * duration
            else:
                opened = closed - duration
        if (
            opened < session_open
            or closed > session_close
            or (opened - session_open) % duration != pd.Timedelta(0)
            or min(opened + duration, session_close) != closed
        ):
            raise ValueError(
                f"Provider bar {opened}..{closed} is not an exact "
                "session-open-aligned XNYS bar"
            )
        opens.append(opened)
        closes.append(closed)
        label = session.session_label
        labels.append(label)
        windows.setdefault(label, (session_open, session_close))
    return (
        pd.DatetimeIndex(opens, name=row_keys.name),
        pd.DatetimeIndex(closes, name=row_keys.name),
        labels,
        windows,
    )
