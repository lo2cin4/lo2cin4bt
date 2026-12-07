from __future__ import annotations

import json
import copy
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]
RETIRED_ACTION = "apply_" + "target_" + "weight"
RETIRED_FIELD = "target_" + "weight_" + "field"


def _read(path: str) -> str:
    return (REPO_ROOT / path).read_text(encoding="utf-8")


def test_public_and_rust_execution_surfaces_have_one_position_decision_route() -> None:
    active_surfaces = [
        "backtester/StrategyRunConfig_backtester.py",
        "backtester/ops/support_checker.py",
        "backtester/contracts/runtime/engine-request-v2.schema.json",
        "rust/lo2cin4bt_core/src/engine_request.rs",
        "rust/lo2cin4bt_core/src/engine_runtime.rs",
        "rust/lo2cin4bt_core/src/signal_timeline.rs",
        "rust/lo2cin4bt_core/src/timeline.rs",
    ]
    for relative_path in active_surfaces:
        source = _read(relative_path)
        if relative_path.endswith(".rs"):
            # Rejection fixtures may name retired fields; inspect the runtime,
            # not the test module that proves those fields are refused.
            source = source.split("#[cfg(test)]\nmod tests {", 1)[0]
        assert RETIRED_ACTION not in source, relative_path
        assert RETIRED_FIELD not in source, relative_path


def test_engine_request_action_enum_exposes_position_decision_only() -> None:
    schema = json.loads(
        _read("backtester/contracts/runtime/engine-request-v2.schema.json")
    )
    actions = schema["$defs"]["decisionPlan"]["properties"]["required_actions"][
        "items"
    ]["enum"]
    assert "apply_position_decision" in actions
    assert RETIRED_ACTION not in actions


def test_retired_dynamic_target_contract_is_replaced_not_aliased() -> None:
    retired_contract_stem = "dynamic-" + "target-same-session-action-v1"
    old_schema = REPO_ROOT / (
        f"backtester/contracts/runtime/{retired_contract_stem}.schema.json"
    )
    old_example = REPO_ROOT / (
        f"backtester/contracts/runtime/examples/{retired_contract_stem}.example.json"
    )
    new_schema = REPO_ROOT / (
        "backtester/contracts/runtime/position-decision-same-session-action-v1.schema.json"
    )
    new_example = REPO_ROOT / (
        "backtester/contracts/runtime/examples/"
        "position-decision-same-session-action-v1.example.json"
    )
    assert not old_schema.exists()
    assert not old_example.exists()
    assert new_schema.is_file()
    assert new_example.is_file()


def test_public_market_data_contract_exposes_v3_only() -> None:
    retired_version = "market_data_bundle." + "v2"
    authority_schema = json.loads(
        _read(
            "backtester/contracts/runtime/provider-connector-authority-v1.schema.json"
        )
    )
    assert authority_schema["properties"]["bundle_contract"] == {
        "const": "market_data_bundle.v3"
    }
    assert not (
        REPO_ROOT / "backtester/contracts/runtime/market-data-bundle-v2.schema.json"
    ).exists()
    assert not (
        REPO_ROOT
        / "backtester/contracts/runtime/examples/market-data-bundle-v2.example.json"
    ).exists()
    assert retired_version not in json.dumps(authority_schema, sort_keys=True)


def test_public_allocation_contract_exposes_only_executable_methods() -> None:
    config_module = __import__(
        "backtester.StrategyRunConfig_backtester", fromlist=["dummy"]
    )
    schema = json.loads(_read("backtester/contracts/strategy/strategy-run.schema.json"))
    methods = schema["properties"]["allocation"]["properties"]["method"]["enum"]
    expected = {
        "equal_weight",
        "equal_weight_long_short",
        "fixed_weights",
        "position_state",
        "calendar_event_overlay",
    }

    assert set(methods) == expected
    assert config_module.ALLOCATION_METHOD_IDS == {"", *expected}


@pytest.mark.parametrize(
    "method",
    [
        "fixed_weight_profiles",
        "position_target_weight",
        "target_weight_frame",
        "target_weights_frame",
        "explicit_target_weights",
    ],
)
def test_retired_allocation_methods_fail_at_python_boundary(method: str) -> None:
    config_module = __import__(
        "backtester.StrategyRunConfig_backtester", fromlist=["dummy"]
    )
    config = json.loads(
        _read(
            "backtester/contracts/strategy/examples/"
            "strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"
        )
    )
    config["data"].pop("tradable_benchmark", None)
    config["allocation"]["method"] = method

    with pytest.raises(config_module.StrategyRunConfigError, match="allocation.method"):
        config_module.normalize_strategy_run_config(config)


@pytest.mark.parametrize(
    ("example", "method"),
    [
        (
            "strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json",
            "fixed_weights",
        ),
        (
            "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json",
            "calendar_event_overlay",
        ),
    ],
)
def test_profile_allocation_route_overlap_fails_closed(
    example: str, method: str
) -> None:
    config_module = __import__(
        "backtester.StrategyRunConfig_backtester", fromlist=["dummy"]
    )
    request_module = __import__(
        "backtester.EngineRequest_backtester", fromlist=["dummy"]
    )
    config = json.loads(_read(f"backtester/contracts/strategy/examples/{example}"))
    # Test allocation classification against synthetic historical weights.
    config["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    config["data"].pop("tradable_benchmark", None)
    changed = copy.deepcopy(config)
    changed["allocation"]["method"] = method

    with pytest.raises(config_module.StrategyRunConfigError, match="allocation.method"):
        config_module.normalize_strategy_run_config(changed)

    request = request_module.build_engine_request(config)
    request["strategy"]["decision_plan"]["allocation"]["method"] = method
    request["request_hash"] = request_module.engine_request_hash(request)
    with pytest.raises(ValueError, match="allocation.method"):
        request_module.validate_engine_request(request)
