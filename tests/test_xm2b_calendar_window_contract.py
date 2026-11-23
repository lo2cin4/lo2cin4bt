from __future__ import annotations

from datetime import date

import pandas as pd
import pytest
from exchange_calendars.errors import NoSessionsError

from runtime_contracts.calendar_windows import (
    CalendarWindowError,
    resolve_calendar_window,
)


def test_xnys_2000_window_uses_explicit_requested_bounds_and_fixed_labels() -> None:
    result = resolve_calendar_window(
        "XNYS", "2000-01-03", "2000-01-08"
    )

    assert result.requested_start == pd.Timestamp("2000-01-03", tz="UTC")
    assert result.requested_end_exclusive == pd.Timestamp("2000-01-08", tz="UTC")
    assert [item.session_label for item in result.sessions] == [
        "2000-01-03",
        "2000-01-04",
        "2000-01-05",
        "2000-01-06",
        "2000-01-07",
    ]
    assert result.package_bound_min is None
    assert result.package_bound_max is None


def test_single_day_holiday_is_empty_and_end_exclusive_excludes_next_session() -> None:
    holiday = resolve_calendar_window("XNYS", "2024-07-04", "2024-07-05")
    assert holiday.sessions == ()
    assert holiday.requested_end_exclusive == pd.Timestamp(
        "2024-07-05", tz="UTC"
    )

    one_session = resolve_calendar_window("XNYS", "2024-07-03", "2024-07-04")
    assert [item.session_label for item in one_session.sessions] == ["2024-07-03"]


def test_xnys_excludes_regular_election_day_closure_before_1970() -> None:
    result = resolve_calendar_window("XNYS", "1962-11-05", "1962-11-08")

    assert [item.session_label for item in result.sessions] == [
        "1962-11-05",
        "1962-11-07",
    ]


def test_holiday_start_can_reach_next_session_without_using_observed_rows() -> None:
    result = resolve_calendar_window("XNYS", "2024-07-04", "2024-07-08")
    assert [item.session_label for item in result.sessions] == [
        "2024-07-05",
    ]


def test_fixed_historical_dst_and_half_day_oracles() -> None:
    before_dst = resolve_calendar_window("XNYS", "2006-03-13", "2006-03-14")
    after_dst = resolve_calendar_window("XNYS", "2007-03-12", "2007-03-13")
    half_day = resolve_calendar_window("XNYS", "2024-07-03", "2024-07-04")

    assert before_dst.sessions[0].open_timestamp == pd.Timestamp(
        "2006-03-13T14:30:00Z"
    )
    assert after_dst.sessions[0].open_timestamp == pd.Timestamp(
        "2007-03-12T13:30:00Z"
    )
    assert half_day.sessions[0].close_timestamp == pd.Timestamp(
        "2024-07-03T17:00:00Z"
    )


def test_xkrx_true_class_bounds_are_reported_and_enforced() -> None:
    result = resolve_calendar_window("XKRX", "1956-01-01", "1956-01-03")
    assert result.package_bound_min == pd.Timestamp("1956-01-01", tz="UTC")
    assert result.package_bound_max == pd.Timestamp("2050-12-31", tz="UTC")
    assert [item.session_label for item in result.sessions] == [
        "1956-01-02",
    ]

    edge = resolve_calendar_window("XKRX", "2050-12-31", "2051-01-01")
    assert edge.sessions == ()
    assert edge.construction_end_inclusive == pd.Timestamp(
        "2050-12-31", tz="UTC"
    )

    with pytest.raises(CalendarWindowError, match="outside_package_bounds"):
        resolve_calendar_window("XKRX", "1955-12-31", "1956-01-02")
    with pytest.raises(CalendarWindowError, match="outside_package_bounds"):
        resolve_calendar_window("XKRX", "2051-01-01", "2051-01-02")


def test_crypto_24_7_is_explicit_utc_and_includes_weekend_labels() -> None:
    result = resolve_calendar_window(
        "CRYPTO_24_7", "2024-07-06", "2024-07-08"
    )
    assert result.timezone == "UTC"
    assert [item.session_label for item in result.sessions] == [
        "2024-07-06",
        "2024-07-07",
    ]
    assert result.sessions[0].open_timestamp == pd.Timestamp("2024-07-06T00:00:00Z")
    assert result.sessions[0].close_timestamp == pd.Timestamp("2024-07-07T00:00:00Z")


def test_crypto_nanosecond_end_boundary_changes_last_session_label() -> None:
    at_midnight = resolve_calendar_window(
        "CRYPTO_24_7", "2024-07-08T00:00:00Z", "2024-07-09T00:00:00Z"
    )
    after_midnight = resolve_calendar_window(
        "CRYPTO_24_7",
        "2024-07-08T00:00:00Z",
        "2024-07-09T00:00:00.000000001Z",
    )
    assert [item.session_label for item in at_midnight.sessions] == ["2024-07-08"]
    assert [item.session_label for item in after_midnight.sessions] == [
        "2024-07-08",
        "2024-07-09",
    ]


@pytest.mark.parametrize(
    "calendar_id,start,end,error",
    [
        ("UNKNOWN", "2024-01-01", "2024-01-02", "unknown_calendar"),
        ("XNYS", "2024-01-02", "2024-01-01", "window_order"),
        ("XNYS", "2024-01-01", "2024-01-01", "window_order"),
        ("XNYS", "not-a-date", "2024-01-02", "invalid_timestamp"),
        ("XNYS", "2024-01-01", "now", "implicit_timestamp"),
        ("XNYS", "12:00:00Z", "2024-01-02", "timestamp"),
        ("XNYS", "2024-01-01T00:00:00.1234567890Z", "2024-01-02", "timestamp"),
        ("XNYS", "2024-01-01", "March 1, 2024", "timestamp"),
    ],
)
def test_unknown_invalid_and_non_positive_windows_fail_closed(
    calendar_id: str, start: str, end: str, error: str
) -> None:
    with pytest.raises(CalendarWindowError, match=error):
        resolve_calendar_window(calendar_id, start, end)


@pytest.mark.parametrize(
    "start,end",
    [
        (date(2024, 1, 1), "2024-01-02"),
        ("2024-01-01T00:00:00", "2024-01-02"),
        ("NaT", "2024-01-02"),
        ("2024-01-01", True),
        ("2024-01-01", 1704153600),
    ],
)
def test_implicit_or_non_string_timestamp_inputs_are_rejected(
    start: object, end: object
) -> None:
    with pytest.raises(CalendarWindowError, match="timestamp"):
        resolve_calendar_window("XNYS", start, end)


def test_iso_timestamp_outside_signed_nanosecond_range_is_typed_error() -> None:
    with pytest.raises(CalendarWindowError, match="timestamp_out_of_range"):
        resolve_calendar_window(
            "XNYS", "0001-01-01T00:00:00Z", "0001-01-02T00:00:00Z"
        )


def test_offset_equivalent_instants_and_nanoseconds_are_preserved() -> None:
    result = resolve_calendar_window(
        "XNYS",
        "2024-07-02T20:00:00-04:00",
        "2024-07-03T00:00:00.000000001-04:00",
    )
    assert result.requested_start == pd.Timestamp("2024-07-03T00:00:00Z")
    assert result.requested_end_exclusive == pd.Timestamp(
        "2024-07-03T04:00:00.000000001Z"
    )


def test_calendar_constructor_receives_explicit_padding_bounds(monkeypatch) -> None:
    import runtime_contracts.calendar_windows as module

    original = module._CALENDAR_CLASS_MAP["XNYS"]
    calls: list[tuple[object, object]] = []

    class SpyCalendar(original):
        def __init__(self, *args, **kwargs):
            calls.append((kwargs.get("start"), kwargs.get("end")))
            super().__init__(*args, **kwargs)

    monkeypatch.setitem(module._CALENDAR_CLASS_MAP, "XNYS", SpyCalendar)
    resolve_calendar_window("XNYS", "2000-01-03", "2000-01-08")
    assert calls
    assert calls[0][0] is not None
    assert calls[0][1] is not None


def test_repeated_calendar_resolution_is_bounded_and_class_aware(monkeypatch) -> None:
    import runtime_contracts.calendar_windows as module

    original = module._CALENDAR_CLASS_MAP["XNYS"]
    first_calls: list[tuple[object, object]] = []

    class FirstSpyCalendar(original):
        def __init__(self, *args, **kwargs):
            first_calls.append((kwargs.get("start"), kwargs.get("end")))
            super().__init__(*args, **kwargs)

    monkeypatch.setitem(module._CALENDAR_CLASS_MAP, "XNYS", FirstSpyCalendar)
    first = resolve_calendar_window("XNYS", "2024-07-08", "2024-07-09")
    repeated = resolve_calendar_window("XNYS", "2024-07-08", "2024-07-09")
    assert repeated == first
    assert len(first_calls) == 1

    changed_window = resolve_calendar_window("XNYS", "2024-07-08", "2024-07-10")
    assert changed_window != first
    assert len(first_calls) == 2

    replacement_calls: list[tuple[object, object]] = []

    class ReplacementSpyCalendar(original):
        def __init__(self, *args, **kwargs):
            replacement_calls.append((kwargs.get("start"), kwargs.get("end")))
            super().__init__(*args, **kwargs)

    monkeypatch.setitem(module._CALENDAR_CLASS_MAP, "XNYS", ReplacementSpyCalendar)
    replaced = resolve_calendar_window("XNYS", "2024-07-08", "2024-07-09")
    assert replaced == first
    assert len(replacement_calls) == 1


def test_no_sessions_path_does_not_construct_a_default_calendar(monkeypatch) -> None:
    import runtime_contracts.calendar_windows as module

    original = module._CALENDAR_CLASS_MAP["XNYS"]
    calls: list[tuple[object, object]] = []

    class EmptyCalendar(original):
        def __init__(self, *args, **kwargs):
            calls.append((kwargs.get("start"), kwargs.get("end")))
            raise NoSessionsError()

    monkeypatch.setitem(module._CALENDAR_CLASS_MAP, "XNYS", EmptyCalendar)
    result = resolve_calendar_window("XNYS", "2024-07-04", "2024-07-05")
    assert result.sessions == ()
    assert result.timezone == "America/New_York"
    assert calls and calls[0][0] is not None and calls[0][1] is not None
