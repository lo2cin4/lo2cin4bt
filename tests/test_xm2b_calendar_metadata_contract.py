"""B1b contract tests for explicit schedule producer/transport metadata."""

from __future__ import annotations

import pandas as pd
import pytest

from dataloader.connectors.arrow_ingress import (
    _transport_session_windows,
    validate_session_windows,
)
from dataloader.ingress_descriptors import _IngressDescriptorMixin
from dataloader.provider_bar_time import normalize_native_bar_open_keys
from runtime_contracts.calendar_windows import resolve_calendar_window


class _Observer:
    def reserve_before_materialize(self, **_: object) -> None:
        return None


def _request(**overrides: object) -> dict[str, object]:
    request: dict[str, object] = {
        "source_calendar_id": "XNYS",
        "window": {
            "start": "2000-01-01T00:00:00Z",
            "end_exclusive": "2000-01-10T00:00:00Z",
        },
        "bar_spec": {"aggregation": "time", "unit": "day", "step": 1},
    }
    request.update(overrides)
    return request


def test_producer_materializes_historical_schedule_without_default_loaded_window() -> None:
    values = _IngressDescriptorMixin._materialize_v3_session_metadata(
        calendar_id="XNYS",
        start="2000-01-01T00:00:00Z",
        end_exclusive="2000-01-10T00:00:00Z",
        observer=_Observer(),
        canonical_source_id="execution:fixture",
    )
    assert values
    assert values[0]["session_label"] == "2000-01-03"
    assert values[-1]["session_label"] == "2000-01-07"


def test_transport_keeps_complete_schedule_when_daily_rows_are_missing() -> None:
    all_windows = _transport_session_windows(_request())
    reduced = _transport_session_windows(
        _request(), accepted_event_labels={"2000-01-03"}
    )
    assert [item["session_label"] for item in reduced] == [
        item["session_label"] for item in all_windows
    ]
    assert len(all_windows) == 5


def test_transport_rejects_unknown_calendar_instead_of_empty_schedule() -> None:
    with pytest.raises(Exception, match="calendar|unsupported|unknown"):
        _transport_session_windows(
            _request(source_calendar_id="NOT_A_CERTIFIED_CALENDAR")
        )


def test_existing_schedule_must_match_declared_calendar_window() -> None:
    with pytest.raises(Exception, match="session|calendar|metadata"):
        _transport_session_windows(
            _request(
                session_windows=[
                    {
                        "session_label": "2000-01-04",
                        "open_timestamp": "2000-01-04T14:30:00Z",
                        "close_timestamp": "2000-01-04T21:00:00Z",
                    }
                ]
            )
        )


def test_session_metadata_validation_rejects_duplicate_and_bad_order() -> None:
    with pytest.raises(Exception, match="duplicate|order|session"):
        validate_session_windows(
            _request(),
            [
                {
                    "session_label": "2000-01-04",
                    "open_timestamp": "2000-01-04T14:30:00Z",
                    "close_timestamp": "2000-01-04T21:00:00Z",
                },
                {
                    "session_label": "2000-01-04",
                    "open_timestamp": "2000-01-04T14:30:00Z",
                    "close_timestamp": "2000-01-04T21:00:00Z",
                },
            ],
        )


def test_holiday_empty_schedule_is_valid_but_row_date_is_not() -> None:
    resolution = resolve_calendar_window(
        "XNYS", "2000-01-01T00:00:00Z", "2000-01-02T00:00:00Z"
    )
    assert resolution.sessions == ()
    with pytest.raises(Exception, match="missing|session"):
        validate_session_windows(
            _request(
                window={
                    "start": "2000-01-01T00:00:00Z",
                    "end_exclusive": "2000-01-02T00:00:00Z",
                }
            ),
            [],
            row_labels={"2000-01-01"},
        )


def test_xnys_historical_dst_and_half_day_are_schedule_evidence() -> None:
    old = resolve_calendar_window(
        "XNYS", "2006-03-01T00:00:00Z", "2006-04-05T00:00:00Z"
    )
    new = resolve_calendar_window(
        "XNYS", "2007-03-01T00:00:00Z", "2007-04-05T00:00:00Z"
    )
    old_open = next(row.open_timestamp for row in old.sessions if row.session_label == "2006-03-31")
    new_open = next(row.open_timestamp for row in new.sessions if row.session_label == "2007-03-12")
    assert old_open.hour == 14
    assert new_open.hour == 13
    half_day = resolve_calendar_window(
        "XNYS", "2000-11-24T00:00:00Z", "2000-11-25T00:00:00Z"
    )
    assert half_day.sessions[0].close_timestamp.hour == 18


def test_bar_time_rejects_unsupported_calendar_and_uses_explicit_session() -> None:
    keys = pd.DatetimeIndex([pd.Timestamp("2000-01-04T14:30:00Z")])
    with pytest.raises(ValueError, match="calendar|supported"):
        normalize_native_bar_open_keys(
            keys,
            bar_spec={"aggregation": "time", "unit": "hour", "step": 1},
            timestamp_convention="bar_open",
            calendar_id="NOT_A_CERTIFIED_CALENDAR",
        )
    result = normalize_native_bar_open_keys(
        keys,
        bar_spec={"aggregation": "time", "unit": "hour", "step": 1},
        timestamp_convention="bar_open",
        calendar_id="XNYS",
    )
    assert result[0] == pd.Timestamp("2000-01-04T14:30:00Z")
