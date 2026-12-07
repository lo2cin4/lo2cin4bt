"""Tests for Wave 5B (M2) multi-calendar config schema, validation, and backward compatibility."""

from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
from typing import Any

import exchange_calendars
from jsonschema import Draft202012Validator
import pandas as pd
import pytest

from backtester.EngineRequest_backtester import (
    build_engine_request,
    engine_request_hash,
    strategy_run_from_engine_request,
    validate_engine_request,
)
from backtester.StrategyRunConfig_backtester import (
    StrategyRunConfigError,
    normalize_strategy_run_config,
)
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from runtime_transport.engine_service_client import EngineServiceError
from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle
from tests.test_engine_request_contract import _engine_request_validator


REPO_ROOT = Path(__file__).resolve().parents[1]
EXAMPLE_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json"
)
SCHEMA_PATH = (
    REPO_ROOT / "backtester" / "contracts" / "strategy" / "strategy-run.schema.json"
)


def _base_config() -> dict[str, Any]:
    return json.loads(EXAMPLE_PATH.read_text(encoding="utf-8"))


def test_legacy_config_omits_calendar_fields_and_preserves_request_hash() -> None:
    config = _base_config()
    config.setdefault("simulation", {}).setdefault("account", {})["balance_mode"] = "normalized_equity"
    req = build_engine_request(config, request_id="req-m2-legacy")
    data_req = req["data_requirements"]
    assert "calendar" not in data_req
    assert "asset_calendars" not in data_req
    assert "calendar_overrides" not in data_req
    assert "asset_calendars" not in data_req["provider_config"]
    assert "calendar_overrides" not in data_req["provider_config"]
    assert req["request_hash"] == "614dc6dc2a07f048f543f844ecbdd35db3f27b3c4c852ea2f36b54134e18cc34"
    assert req["request_hash"] == engine_request_hash(req)
    validate_engine_request(req)


def test_valid_multi_calendar_config_propagates_and_round_trips() -> None:
    config = deepcopy(_base_config())
    symbols = list(config["universe"]["symbols"])
    assert len(symbols) >= 2
    s0, s1 = symbols[0], symbols[1]
    config["data"]["calendar"] = "CRYPTO_24_7"
    config["data"]["asset_calendars"] = {
        s0: "XNYS",
        s1: "XHKG",
    }
    config["data"]["calendar_overrides"] = {
        "XHKG": {"extra_holidays": ["2024-09-30"]},
        s0: {"extra_trading_days": ["2024-03-30"]},
    }

    # Draft 2020-12 JSON schema accepts optional multi-calendar fields.
    Draft202012Validator(json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))).validate(
        config
    )

    normalized = normalize_strategy_run_config(config)
    assert normalized["data"]["calendar"] == "CRYPTO_24_7"
    assert normalized["data"]["asset_calendars"] == {s0: "XNYS", s1: "XHKG"}

    req = build_engine_request(config, request_id="req-m2-multi")
    data_req = req["data_requirements"]
    assert data_req["calendar"] == "CRYPTO_24_7"
    assert data_req["bar_time"]["session_model"]["calendar_id"] == "XNYS"
    assert "calendar" not in data_req["provider_config"]
    assert data_req["asset_calendars"] == {s0: "XNYS", s1: "XHKG"}
    assert data_req["calendar_overrides"] == {
        "XHKG": {"extra_holidays": ["2024-09-30"]},
        s0: {"extra_trading_days": ["2024-03-30"]},
    }
    # Not duplicated inside provider_config:
    assert "asset_calendars" not in data_req["provider_config"]
    assert "calendar_overrides" not in data_req["provider_config"]
    _engine_request_validator().validate(req)
    validate_engine_request(req)

    round_tripped = strategy_run_from_engine_request(req)
    assert round_tripped["data"]["calendar"] == "CRYPTO_24_7"
    assert round_tripped["data"]["asset_calendars"] == {s0: "XNYS", s1: "XHKG"}
    assert round_tripped["data"]["calendar_overrides"] == {
        "XHKG": {"extra_holidays": ["2024-09-30"]},
        s0: {"extra_trading_days": ["2024-03-30"]},
    }


@pytest.mark.parametrize("bad_calendar", ["UNKNOWN_EXCH", "xnys", "", "NYSE"])
def test_rejects_unknown_calendar_id_in_asset_calendars(bad_calendar: str) -> None:
    config = deepcopy(_base_config())
    s0 = config["universe"]["symbols"][0]
    config["data"]["asset_calendars"] = {s0: bad_calendar}

    with pytest.raises(StrategyRunConfigError, match="unsupported calendar id"):
        normalize_strategy_run_config(config)


def test_rejects_empty_or_unknown_symbol_in_asset_calendars() -> None:
    config = deepcopy(_base_config())
    config["data"]["asset_calendars"] = {"": "XNYS"}
    with pytest.raises(StrategyRunConfigError, match="empty symbol key"):
        normalize_strategy_run_config(config)

    config2 = deepcopy(_base_config())
    config2["data"]["asset_calendars"] = {"NOT_IN_UNIVERSE": "XNYS"}
    with pytest.raises(StrategyRunConfigError, match="unknown symbol"):
        normalize_strategy_run_config(config2)


@pytest.mark.parametrize(
    "bad_date",
    ["2024-3-28", "2024-02-30", "2024/03/28", "2024-03-28T00:00:00Z", "not-a-date"],
)
def test_rejects_malformed_dates_in_calendar_overrides(bad_date: str) -> None:
    config = deepcopy(_base_config())
    config["data"]["calendar_overrides"] = {"XHKG": {"extra_holidays": [bad_date]}}

    with pytest.raises(StrategyRunConfigError, match="YYYY-MM-DD|valid calendar date"):
        normalize_strategy_run_config(config)


def test_rejects_overlap_and_unknown_keys_in_calendar_overrides() -> None:
    config = deepcopy(_base_config())
    config["data"]["calendar_overrides"] = {
        "EXPLICIT": {
            "extra_holidays": ["2024-03-29"],
            "extra_trading_days": ["2024-03-29"],
        }
    }
    with pytest.raises(StrategyRunConfigError, match="both extra_holidays and extra_trading_days"):
        normalize_strategy_run_config(config)

    config2 = deepcopy(_base_config())
    config2["data"]["calendar_overrides"] = {"UNKNOWN_KEY": {"extra_holidays": ["2024-03-29"]}}
    with pytest.raises(StrategyRunConfigError, match="supported calendar id or declared symbol"):
        normalize_strategy_run_config(config2)

    config3 = deepcopy(_base_config())
    config3["data"]["calendar_overrides"] = {"XHKG": {"unexpected_field": []}}
    with pytest.raises(StrategyRunConfigError, match="unsupported fields"):
        normalize_strategy_run_config(config3)


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("calendar", "BOGUS_CAL", "unsupported calendar id"),
        ("calendar", None, "unsupported calendar id"),
        ("asset_calendars", {"VOO": "BOGUS_CAL"}, "unsupported calendar id"),
        ("asset_calendars", {"voo": "XNYS"}, "unknown symbol"),
        ("asset_calendars", None, "must be an object"),
        ("calendar_overrides", {" XHKG": {}}, "supported calendar id or declared symbol"),
        ("calendar_overrides", {"XHKG": {"extra_holidays": ["0000-01-01"]}}, "calendar date"),
        ("calendar_overrides", None, "must be an object"),
    ],
)
def test_config_and_engine_request_fail_closed(field: str, value: object, message: str) -> None:
    config = _base_config()
    request = build_engine_request(config, request_id="req-m2-mutate")
    config["data"][field] = value
    with pytest.raises(StrategyRunConfigError, match=message):
        normalize_strategy_run_config(config)

    request["data_requirements"][field] = value
    request["request_hash"] = engine_request_hash(request)
    if value is None:
        native_message = "expected a string" if field == "calendar" else "expected a map"
        native_code = "invalid_request"
    else:
        native_message = {"unsupported calendar id": "unsupported exchange calendar id",
                          "calendar date": "invalid date"}.get(message, message)
        native_code = "operation_failed"
    with pytest.raises(ValueError, match=native_message) as error:
        validate_engine_request(request)
    assert error.value.code == native_code


def test_python_and_rust_agree_on_calendar_request_hash_and_validation() -> None:
    config = _base_config()
    config["data"].update(
        calendar="WEEKDAY_ONLY",
        asset_calendars={"VOO": "XNYS", "QQQ": "CRYPTO_24_7", "IWM": "XHKG", "GLD": "EXPLICIT"},
        calendar_overrides={
            "XHKG": {"extra_holidays": ["2024-09-30"], "extra_trading_days": []},
            "GLD": {"extra_holidays": ["2024-03-29"], "extra_trading_days": ["2024-03-30"]},
        },
    )
    request = build_engine_request(config, request_id="req-m2-rust-wire")
    result = _ENGINE_SERVICE_CLIENT.request("validate_engine_request", request, timeout=60)
    assert result == {
        "valid": True,
        "request_id": request["request_id"],
        "request_hash": request["request_hash"],
    }
    request["data_requirements"]["calendar_overrides"]["XHKG"]["extra_holidays"] = ["2024-2-29"]
    request["request_hash"] = engine_request_hash(request)
    with pytest.raises(EngineServiceError, match="invalid date"):
        _ENGINE_SERVICE_CLIENT.request("validate_engine_request", request, timeout=60)


@pytest.mark.parametrize(
    ("calendar", "asset_calendars", "overrides", "cutoff", "ready"),
    [
        (calendar, {}, {}, "2024-03-15", False)
        for calendar in ["CRYPTO_24_7", "XNYS", "XHKG", "WEEKDAY_ONLY", "EXPLICIT"]
    ]
    + [
        ("XNYS", {}, {}, "2024-03-28", True),
        ("XNYS", {"BTCUSDT": "CRYPTO_24_7"}, {}, "2024-03-28", False),
        ("XHKG", {}, {}, "2024-09-27", False),
        ("XHKG", {}, {"XHKG": {"extra_holidays": ["2024-09-30"]}}, "2024-09-27", True),
        ("EXPLICIT", {}, {"EXPLICIT": {"extra_holidays": ["2024-03-29"]}}, "2024-03-28", True),
        (
            "EXPLICIT",
            {},
            {"EXPLICIT": {"extra_holidays": ["2024-03-29"], "extra_trading_days": ["2024-03-30"]}},
            "2024-03-28",
            False,
        ),
    ],
)
def test_final_month_end_controls_rank_readiness_in_rust(
    calendar: str,
    asset_calendars: dict[str, str],
    overrides: dict[str, dict[str, list[str]]],
    cutoff: str,
    ready: bool,
    tmp_path: Path,
) -> None:
    example = EXAMPLE_PATH.with_name(
        "strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json"
    )
    config = json.loads(example.read_text(encoding="utf-8"))
    history_start = "2024-08-30" if cutoff == "2024-09-27" else "2024-02-29"
    # Both synthetic assets share one sealed execution stream. The calendar
    # settings affect only computed-field readiness on the final score date.
    symbols = ["AAPL", "BTCUSDT"]
    config["universe"]["symbols"] = symbols
    config["selection"].update(long_top_n=1, short_bottom_n=1)
    config["risk"]["max_positions"] = 2
    config["computed_fields"][0].update(start_lag=1, end_lag=0)
    config["simulation"] = {"account": {"balance_mode": "normalized_equity", "starting_balance": 100.0}}
    data = config["data"]
    data.pop("benchmark", None)
    data.pop("tradable_benchmark", None)
    data.update(
        start_date=history_start,
        end_date=(pd.Timestamp(cutoff) + pd.Timedelta(days=1)).date().isoformat(),
        evaluation_policy={"contract_version": "evaluation-policy.v1", "start_mode": "prehistory"},
        evaluation_window={"history_start": history_start, "score_start": cutoff, "score_end": cutoff},
        calendar=calendar,
        asset_calendars=asset_calendars,
        calendar_overrides=overrides,
    )
    request = build_engine_request(config)
    # Use only actual source sessions that also exist on the computation calendar.
    sessions = exchange_calendars.get_calendar("XNYS").sessions_in_range(history_start, cutoff)
    if calendar == "XHKG":
        hong_kong = exchange_calendars.get_calendar("XHKG").sessions_in_range(history_start, cutoff)
        sessions = sessions.intersection(hong_kong)
    close = pd.DataFrame(
        {"AAPL": [100.0 + row for row in range(len(sessions))], "BTCUSDT": 100.0},
        index=sessions,
    )
    bundle = seal_execution_only_v3_bundle(
        market_data={"close": close}, engine_request=request, output_root=tmp_path / "bundle"
    )
    runner = UnifiedBacktestRunnerBacktester()
    run_args = {
        "market_data_bundle": bundle,
        "engine_request": request,
        "export_config": {"output_dir": str(tmp_path / "export"), "rust_direct_artifacts": False},
    }
    if asset_calendars:
        with pytest.raises(RuntimeError, match="shared schedule requires one common exchange calendar"):
            runner.run(**run_args)
    elif ready:
        assert len(runner.run(**run_args)["portfolio_results"]) == 1
    else:
        with pytest.raises(RuntimeError, match="prehistory_dependency_not_ready: root=rank_by"):
            runner.run(**run_args)
