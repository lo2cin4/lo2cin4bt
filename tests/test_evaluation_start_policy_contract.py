from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]
from jsonschema.exceptions import ValidationError
from referencing import Registry, Resource


REPO_ROOT = Path(__file__).resolve().parents[1]
STRATEGY_SCHEMA = json.loads(
    (REPO_ROOT / "backtester/contracts/strategy/strategy-run.schema.json").read_text(
        encoding="utf-8"
    )
)
ENGINE_SCHEMA = json.loads(
    (REPO_ROOT / "backtester/contracts/runtime/engine-request-v2.schema.json").read_text(
        encoding="utf-8"
    )
)
SOURCE = (
    REPO_ROOT
    / "backtester/contracts/strategy/examples/"
    / "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json"
)
LEGACY_REQUEST_HASH = "24f7f2375fbf3d8e27620cfe9533568cc170e8b7bf4ee1623cb737d602a38dd1"


def _config() -> dict:
    return json.loads(SOURCE.read_text(encoding="utf-8"))


def _engine_validator() -> Draft202012Validator:
    runtime = REPO_ROOT / "backtester/contracts/runtime"
    bar_time = json.loads(
        (runtime / "bar-time-contract-v1.schema.json").read_text(encoding="utf-8")
    )
    external = json.loads(
        (runtime / "external-feature-time-v1.schema.json").read_text(encoding="utf-8")
    )
    registry = Registry().with_resource(
        bar_time["$id"], Resource.from_contents(bar_time)
    ).with_resource(external["$id"], Resource.from_contents(external))
    return Draft202012Validator(ENGINE_SCHEMA, registry=registry)


def _policy(mode: str = "prehistory") -> dict:
    return {"contract_version": "evaluation-policy.v1", "start_mode": mode}


def _window(*, history_start: str = "2024-01-02", score_start: str = "2024-01-05") -> dict:
    return {
        "history_start": history_start,
        "score_start": score_start,
        "score_end": "2024-01-11",
    }


def test_legacy_absence_preserves_request_shape_and_hash() -> None:
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config

    normalized = normalize_strategy_run_config(_config())
    request = build_engine_request(normalized)
    assert "evaluation_policy" not in normalized["data"]
    assert "evaluation_policy" not in request["data_requirements"]
    assert request["request_hash"] == LEGACY_REQUEST_HASH


@pytest.mark.parametrize("mode", ["prehistory", "cold_start"])
def test_both_modes_round_trip_python_and_schema(mode: str) -> None:
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config

    config = _config()
    config["data"]["evaluation_policy"] = _policy(mode)
    Draft202012Validator(STRATEGY_SCHEMA).validate(config)
    normalized = normalize_strategy_run_config(config)
    request = build_engine_request(normalized)

    assert normalized["data"]["evaluation_policy"] == _policy(mode)
    assert request["data_requirements"]["evaluation_policy"] == _policy(mode)
    _engine_validator().validate(request)


@pytest.mark.parametrize(
    "invalid",
    [
        {"contract_version": "evaluation-policy.v2", "start_mode": "prehistory"},
        {"contract_version": "evaluation-policy.v1", "start_mode": "unknown"},
        {
            "contract_version": "evaluation-policy.v1",
            "start_mode": "prehistory",
            "extra": True,
        },
        None,
        {"contract_version": "evaluation-policy.v1"},
        {"start_mode": "prehistory"},
        {"contract_version": "evaluation-policy.v1", "start_mode": []},
        {"contract_version": "evaluation-policy.v1", "start_mode": 1},
    ],
)
def test_invalid_policy_is_rejected_at_python_boundary(invalid: object) -> None:
    from backtester.StrategyRunConfig_backtester import (
        StrategyRunConfigError,
        normalize_strategy_run_config,
    )

    config = _config()
    config["data"]["evaluation_policy"] = invalid
    with pytest.raises(StrategyRunConfigError):
        normalize_strategy_run_config(config)


def test_policy_is_additive_and_changes_request_hash() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    legacy = build_engine_request(_config())
    opted_in = copy.deepcopy(_config())
    opted_in["data"]["evaluation_policy"] = _policy("cold_start")
    opted_in_request = build_engine_request(opted_in)
    assert opted_in_request["request_hash"] != legacy["request_hash"]
    assert opted_in_request["data_requirements"]["evaluation_policy"] == _policy(
        "cold_start"
    )


@pytest.mark.parametrize(
    ("mode", "history_start", "score_start"),
    [
        ("cold_start", "2024-01-02", "2024-01-02"),
        ("prehistory", "2024-01-02", "2024-01-05"),
    ],
)
def test_explicit_evaluation_window_round_trips_through_public_config_and_autorunner(
    tmp_path: Path, mode: str, history_start: str, score_start: str
) -> None:
    from autorunner.ConfigLoader_autorunner import ConfigLoader
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config

    config = _config()
    config["data"]["start_date"] = "2024-01-02"
    config["data"]["end_date"] = "2024-01-12"
    config["data"]["evaluation_policy"] = _policy(mode)
    config["data"]["evaluation_window"] = _window(
        history_start=history_start, score_start=score_start
    )
    Draft202012Validator(STRATEGY_SCHEMA).validate(config)

    normalized = normalize_strategy_run_config(config)
    request = build_engine_request(normalized)
    config_path = tmp_path / f"{mode}.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    loaded = ConfigLoader().load_config(str(config_path))

    assert loaded is not None
    assert request["workflow"]["window"] == {
        "history_start": history_start,
        "start": score_start,
        "end": "2024-01-11",
    }
    assert request["data_requirements"]["start_date"] == "2024-01-02"
    assert request["data_requirements"]["end_date"] == "2024-01-12"
    assert "evaluation_window" not in request["data_requirements"]["provider_config"]
    assert loaded.engine_request == request


def test_cold_and_prehistory_public_configs_have_distinct_request_identity() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    cold = _config()
    cold["data"].update(
        {
            "start_date": "2024-01-02",
            "end_date": "2024-01-12",
            "evaluation_policy": _policy("cold_start"),
            "evaluation_window": _window(
                history_start="2024-01-02", score_start="2024-01-02"
            ),
        }
    )
    prehistory = copy.deepcopy(cold)
    prehistory["data"]["evaluation_policy"] = _policy("prehistory")
    prehistory["data"]["evaluation_window"] = _window()

    cold_request = build_engine_request(cold, request_id="cold-start")
    prehistory_request = build_engine_request(prehistory, request_id="prehistory")

    assert cold_request["request_id"] != prehistory_request["request_id"]
    assert cold_request["request_hash"] != prehistory_request["request_hash"]
    assert cold_request["workflow"]["window"]["start"] == "2024-01-02"
    assert prehistory_request["workflow"]["window"]["start"] == "2024-01-05"
    assert cold_request["data_requirements"]["start_date"] == prehistory_request[
        "data_requirements"
    ]["start_date"] == "2024-01-02"
    assert cold_request["data_requirements"]["end_date"] == prehistory_request[
        "data_requirements"
    ]["end_date"] == "2024-01-12"


@pytest.mark.parametrize(
    ("mode", "window", "start_date", "end_date"),
    [
        ("prehistory", {"history_start": "2024-01-02", "score_start": "2024-01-06", "score_end": "2024-01-11"}, "2024-01-02", "2024-01-12"),
        ("prehistory", {"history_start": "2024-01-02", "score_start": "2024-01-05", "score_end": "2024-01-12"}, "2024-01-02", "2024-01-12"),
        ("prehistory", {"history_start": "2024-01-05", "score_start": "2024-01-02", "score_end": "2024-01-11"}, "2024-01-02", "2024-01-12"),
        ("prehistory", {"history_start": "2024-01-02", "score_start": "2024-01-05", "score_end": "2024-01-11", "extra": True}, "2024-01-02", "2024-01-12"),
        ("cold_start", {"history_start": "2024-01-02", "score_start": "2024-01-05", "score_end": "2024-01-11"}, "2024-01-02", "2024-01-12"),
        ("prehistory", {"history_start": "2024-01-02", "score_start": "2024-01-05", "score_end": "2024-01-15"}, "2024-01-02", "2024-01-17"),
        ("prehistory", {"history_start": "2024-02-30", "score_start": "2024-03-01", "score_end": "2024-03-04"}, "2024-02-01", "2024-03-05"),
    ],
)
def test_invalid_explicit_window_is_rejected_by_schema_or_normalizer(
    mode: str, window: dict, start_date: str, end_date: str
) -> None:
    from backtester.StrategyRunConfig_backtester import (
        StrategyRunConfigError,
        normalize_strategy_run_config,
    )

    config = _config()
    config["data"].update(
        {
            "start_date": start_date,
            "end_date": end_date,
            "evaluation_policy": _policy(mode),
            "evaluation_window": window,
        }
    )
    try:
        Draft202012Validator(STRATEGY_SCHEMA).validate(config)
    except ValidationError:
        return
    with pytest.raises(StrategyRunConfigError):
        normalize_strategy_run_config(config)


def test_explicit_window_requires_policy_and_engine_window_conflicts_are_rejected() -> None:
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.StrategyRunConfig_backtester import (
        StrategyRunConfigError,
        normalize_strategy_run_config,
    )

    config = _config()
    config["data"].update(
        {
            "start_date": "2024-01-02",
            "end_date": "2024-01-12",
            "evaluation_window": _window(),
        }
    )
    with pytest.raises(StrategyRunConfigError, match="evaluation_policy"):
        normalize_strategy_run_config(config)

    config["data"]["evaluation_policy"] = _policy("prehistory")
    with pytest.raises(ValueError, match="conflict"):
        build_engine_request(
            config,
            window={
                "history_start": "2024-01-02",
                "start": "2024-01-02",
                "end": "2024-01-11",
            },
        )


def test_explicit_window_is_rejected_for_matrix_workflows() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    config = _config()
    config["platform"]["workflow_id"] = "parameter_matrix"
    config["data"].update(
        {
            "start_date": "2024-01-02",
            "end_date": "2024-01-12",
            "evaluation_policy": _policy("prehistory"),
            "evaluation_window": _window(),
        }
    )
    with pytest.raises(ValueError, match="Matrix and WFA.*unsupported"):
        build_engine_request(config)

    config["platform"]["workflow_id"] = "single_backtest"
    with pytest.raises(ValueError, match="Matrix and WFA.*unsupported"):
        build_engine_request(
            config,
            run_scope="validation_test_window",
            window={
                "history_start": "2024-01-02",
                "start": "2024-01-05",
                "end": "2024-01-11",
            },
        )


def test_schema_rejects_null_unknown_and_missing_policy_members() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    request = build_engine_request(_config())
    data = request["data_requirements"]
    data["evaluation_policy"] = None
    assert list(_engine_validator().iter_errors(request))

    data["evaluation_policy"] = {"contract_version": "evaluation-policy.v1"}
    assert list(_engine_validator().iter_errors(request))

    data["evaluation_policy"] = _policy()
    data["evaluation_policy"]["unknown"] = 1
    assert list(_engine_validator().iter_errors(request))
