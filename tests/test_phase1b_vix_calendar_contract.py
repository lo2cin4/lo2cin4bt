from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

import pytest

from backtester.EngineRequest_backtester import build_engine_request


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = (
    ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
)
from tests.support.v230_calendar_chain_fixture import _qqq_vix_regression_config


def _vix_like_config() -> dict:
    config = json.loads(FIXTURE.read_text(encoding="utf-8"))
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


def test_preopen_persistent_position_requires_reference_proof() -> None:
    from backtester.StrategyRunConfig_backtester import _validate_position_decision_contract
    from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
    config = _vix_like_config()
    config["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    config["data"].pop("tradable_benchmark", None)
    config["fill_model"]["actions"] = config["fill_model"]["actions"][:1]
    config["signals"]["position_decision"]["same_target_policy"] = "hold_until_change"
    _validate_position_decision_contract(config)
    preflight_execution_capability(build_engine_request(config))
    bad = deepcopy(config)
    bad["data"]["external_features"][0]["alignment"]["order_cutoff"]["comparison"] = "unknown"
    with pytest.raises(ValueError):
        _validate_position_decision_contract(bad)


def test_external_feature_window_outside_supported_timestamp_range_fails_at_engine_request() -> None:
    config = _vix_like_config()
    config["data"]["external_features"][0]["source"]["window"]["start"] = (
        "0001-01-01T00:00:00Z"
    )

    with pytest.raises(ValueError, match="timestamp_out_of_range"):
        build_engine_request(config)


def test_execution_window_outside_supported_timestamp_range_fails_before_dataloader() -> None:
    config = _vix_like_config()
    config["data"]["start_date"] = "0001-01-01"

    with pytest.raises(ValueError, match="timestamp_out_of_range"):
        build_engine_request(config)


def test_public_vix_like_config_accepts_explicit_xnys_2000_window() -> None:
    config = _vix_like_config()
    config["data"]["start_date"] = "2000-01-03"
    config["data"]["external_features"][0]["source"]["window"] = {
        "start": "2000-01-03T00:00:00Z",
        "end_exclusive": "2025-03-15T00:00:00Z",
    }

    request = build_engine_request(config)

    assert request["data_requirements"]["external_features"][0]["source"][
        "window"
    ]["start"] == "2000-01-03T00:00:00Z"


def test_calendar_guard_does_not_clamp_250d_or_change_feature_lag_contract() -> None:
    config = _vix_like_config()
    config["data"]["start_date"] = "2007-10-01"
    feature = config["data"]["external_features"][0]
    feature["source"]["window"] = {
        "start": "2006-09-11T00:00:00Z",
        "end_exclusive": "2007-10-01T00:00:00Z",
    }
    feature["availability"]["lag"] = "PT1S"
    config["computed_fields"][0]["period"] = 250

    request = build_engine_request(config)

    assert request["data_requirements"]["external_features"][0]["source"]["window"]["start"] == (
        "2006-09-11T00:00:00Z"
    )
    assert request["strategy"]["decision_plan"]["computed_fields"][0]["period"] == 250
    assert request["data_requirements"]["external_features"][0]["availability"]["lag"] == "PT1S"


def test_invalid_calendar_window_does_not_silently_clamp_input() -> None:
    config = _vix_like_config()
    original = deepcopy(config["data"]["external_features"][0]["source"]["window"])
    config["data"]["external_features"][0]["source"]["window"]["start"] = (
        "0001-01-01T00:00:00Z"
    )

    with pytest.raises(ValueError, match="timestamp_out_of_range"):
        build_engine_request(config)

    assert config["data"]["external_features"][0]["source"]["window"]["start"] == (
        "0001-01-01T00:00:00Z"
    )
    assert original["end_exclusive"] == "2025-03-15T00:00:00Z"


def test_vix_regression_config_preserves_warmup_alignment_and_no_lookahead_contract() -> None:
    config = _qqq_vix_regression_config(
        "2006-09-11", "2026-09-10", calendar_timezone="America/New_York"
    )
    feature = config["data"]["external_features"][0]
    request = build_engine_request(config)

    assert config["data"]["start_date"] == "2006-09-11"
    assert feature["source"]["window"]["start"] == "2006-09-11T00:00:00Z"
    assert config["computed_fields"][0]["period"] == 250
    assert feature["availability"]["lag"] == "PT1S"
    assert feature["alignment"]["session_relation"] == "same_official_session_label"
    assert feature["alignment"]["carry_policy"] == "forbidden"
    assert feature["alignment"]["order_cutoff"]["comparison"] == (
        "available_time <= order_cutoff < destination_session_open"
    )
    assert config["fill_model"]["actions"] == [
        {"signal": "entry", "offset_bars": 1, "price": "open", "action": "enter"},
        {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"},
    ]
    assert request["strategy"]["decision_plan"]["computed_fields"][0]["period"] == 250
    assert request["data_requirements"]["external_features"][0]["source"]["window"]["start"] == (
        "2006-09-11T00:00:00Z"
    )
