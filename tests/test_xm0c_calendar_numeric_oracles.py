from __future__ import annotations

import json
from pathlib import Path

import exchange_calendars as xcals
import pytest

from backtester.EngineRequest_backtester import build_engine_request
from runtime_contracts.timeframe_contracts import validate_calendar_window_start


ROOT = Path(__file__).resolve().parents[1]
PUBLIC_FIXTURE = (
    ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
)


def _vix_like_public_config() -> dict:
    """Build a disposable public-fixture config; no private strategy is changed."""
    config = json.loads(PUBLIC_FIXTURE.read_text(encoding="utf-8"))
    feature = config["data"]["external_features"][0]
    feature["feature_id"] = "vix_close"
    feature["source"]["symbol"] = "^VIX"
    feature["calendar_id"] = "XNYS"
    feature["alignment"]["destination_calendar_id"] = "XNYS"
    config["computed_fields"][0]["name"] = "vix_return"
    config["computed_fields"][0]["source"] = "vix_close"
    config["computed_fields"][0]["evaluation_domain"]["feature_id"] = "vix_close"
    config["signals"]["position_decision"]["field"] = "vix_return"
    return config


def test_xnys_default_window_and_two_explicit_windows_are_observable() -> None:
    """Characterize library bounds without treating them as exchange founding dates."""
    default_calendar = xcals.get_calendar("XNYS")
    assert default_calendar.first_session is not None
    assert default_calendar.last_session is not None

    for end in ("2007-01-05", "2026-01-05"):
        calendar = xcals.get_calendar("XNYS", start="2006-09-11", end=end)
        sessions = calendar.sessions_in_range("2006-09-11", end)
        assert sessions[0].date().isoformat() == "2006-09-11"
        assert sessions[-1].date().isoformat() == end
        assert sessions.is_monotonic_increasing
        assert not sessions.has_duplicates


def test_engine_request_accepts_explicit_xnys_2000_historical_boundary() -> None:
    config = _vix_like_public_config()
    config["data"]["start_date"] = "2000-01-03"
    config["data"]["external_features"][0]["source"]["window"]["start"] = (
        "2000-01-03T00:00:00Z"
    )
    request = build_engine_request(config)
    assert request["data_requirements"]["external_features"][0]["source"][
        "window"
    ]["start"] == "2000-01-03T00:00:00Z"


def test_engine_request_preserves_explicit_first_session_window_and_250_contract() -> None:
    config = _vix_like_public_config()
    config["data"]["start_date"] = "2007-10-01"
    config["data"]["external_features"][0]["source"]["window"] = {
        "start": "2006-09-11T00:00:00Z",
        "end_exclusive": "2007-10-01T00:00:00Z",
    }
    config["data"]["external_features"][0]["availability"]["lag"] = "PT1S"
    config["computed_fields"][0]["period"] = 250

    request = build_engine_request(config)

    requirements = request["data_requirements"]["external_features"][0]
    assert requirements["source"]["window"]["start"] == "2006-09-11T00:00:00Z"
    assert request["strategy"]["decision_plan"]["computed_fields"][0]["period"] == 250
    assert requirements["availability"]["lag"] == "PT1S"


def test_engine_request_guard_uses_true_xkrx_package_bounds() -> None:
    validate_calendar_window_start(
        "1956-01-02",
        "XKRX",
        field="data.start_date",
    )
    with pytest.raises(ValueError, match="outside_package_bounds"):
        validate_calendar_window_start(
            "1955-12-31",
            "XKRX",
            field="data.start_date",
        )
