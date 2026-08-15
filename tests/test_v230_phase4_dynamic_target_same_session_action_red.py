from __future__ import annotations

import copy
import json
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

from backtester.EngineRequest_backtester import build_engine_request
from backtester.StrategyRunConfig_backtester import (
    StrategyRunConfigError,
    normalize_strategy_run_config,
)


ROOT = Path(__file__).resolve().parents[1]
CONTRACT_PATH = (
    ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "position-decision-same-session-action-v1.schema.json"
)
EXAMPLE_PATH = (
    ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "position-decision-same-session-action-v1.example.json"
)
STRATEGY_PATH = (
    ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
)
EXTERNAL_FEATURE_SCHEMA_PATH = (
    ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "external-feature-time-v1.schema.json"
)
EXTERNAL_FEATURE_EXAMPLE_PATH = (
    ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "external-feature-time-v1.example.json"
)

CANONICAL_AVAILABILITY_ORDER = (
    "available_time <= order_cutoff < destination_session_open"
)


def _json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _assert_typed_strategy_error(
    error: StrategyRunConfigError, expected_code: str
) -> None:
    assert getattr(error, "error_code", None) == expected_code


def test_generic_position_decision_same_session_contract_is_complete() -> None:
    contract = _json(CONTRACT_PATH)
    example = _json(EXAMPLE_PATH)

    Draft202012Validator(contract).validate(example)
    assert example["action"] == {
        "action_id": "apply_position_decision",
        "decision": {
            "kind": "long_short_flat",
            "field": "source_session_return",
            "positive": "long",
            "negative": "short",
            "zero": "flat",
            "missing": "no_action",
        },
        "entry": {"offset_bars": 0, "price": "open"},
        "exit": {"action": "flatten", "offset_bars": 0, "price": "close"},
    }
    assert example["accounting_contract"] == {
        "entry_cost": "apply",
        "exit_cost": "apply",
        "slippage": "apply_both_legs",
        "close_state": "flat",
    }
    assert example["timing_contract"]["availability_order"] == (
        CANONICAL_AVAILABILITY_ORDER
    )
    assert example["risk_contract"] == {
        "target_weight_enforcement": "apply_strategy_run_risk_limits",
        "allow_short_true_negative_target": (
            "apply_if_within_strategy_run_risk_limits"
        ),
        "allow_short_false_negative_target": "typed_reject",
        "allow_short_false_error_code": "negative_target_short_forbidden",
        "allow_short_false_layers": ["profile", "risk", "account"],
        "direct_public_commands": [
            "validate_engine_request",
            "execute_engine_request",
            "execute_engine_request_batch",
        ],
    }
    assert example["error_contract"] == {
        "pre_session_dependency_proof_invalid": (
            "pre_session_dependency_proof_invalid"
        ),
        "negative_target_short_forbidden": "negative_target_short_forbidden",
        "sealed_execution_identity_mismatch": "sealed_execution_identity_mismatch",
    }

    cases = {case["case_id"]: case for case in example["cases"]}
    assert cases["eligible_signed_short"]["expected_open_weight"] == -1.0
    assert cases["eligible_signed_long"]["expected_open_weight"] == 1.0
    for case_id in ["ineligible_row", "nan_target", "missing_target"]:
        assert cases[case_id]["expected"] == "no_action"
        assert cases[case_id]["expected_open_weight"] is None
    assert cases["eligible_non_finite_target"] == {
        "case_id": "eligible_non_finite_target",
        "eligible": True,
        "allow_short": True,
        "target_state": "non_finite",
        "target_weight": None,
        "dependency_proof": "full_pre_session",
        "expected": "reject",
        "expected_open_weight": None,
    }
    assert cases["negative_target_when_short_forbidden"] == {
        "case_id": "negative_target_when_short_forbidden",
        "eligible": True,
        "allow_short": False,
        "target_state": "finite",
        "target_weight": -1.0,
        "dependency_proof": "full_pre_session",
        "expected": "reject",
        "expected_open_weight": None,
    }
    assert cases["ordinary_data_dependent_offset_zero"]["expected"] == "reject"
    assert example["no_action_policy"]["carry_forward"] == "forbidden"
    assert (
        example["identity_contract"]["single"] == example["identity_contract"]["batch"]
    )
    assert example["identity_contract"]["exact_fields"] == [
        "candidate_id",
        "engine_request_hash",
        "market_data_bundle_content_hash",
        "bar_time_contract_hash",
        "stream_graph_hash",
        "execution_stream_id",
        "decision_stream_id",
    ]
    assert example["identity_contract"]["batch_min_candidates"] == 2
    assert example["identity_contract"]["batch_order_contract"] == (
        "candidate_id_bound_order_independent"
    )
    assert example["identity_contract"]["mismatch_dimensions"] == [
        "engine_request_hash",
        "bar_time_contract_hash",
        "stream_graph_hash",
        "execution_stream_id",
        "decision_stream_id",
        "market_data_bundle_content_hash",
    ]
    for sequence in example["no_action_policy"]["sequence_cases"]:
        assert sequence["current_open_action_count"] == 0
        assert sequence["current_open_position_weight"] == 0.0
        assert sequence["current_close_position_weight"] == 0.0


def test_temporal_proof_matrix_has_one_fail_closed_comparison() -> None:
    timing = _json(EXAMPLE_PATH)["timing_contract"]
    cases = {case["case_id"]: case for case in timing["proof_cases"]}

    assert timing["availability_order"] == CANONICAL_AVAILABILITY_ORDER
    assert set(cases) == {
        "available_equal_cutoff",
        "available_after_cutoff",
        "cutoff_equal_destination_open",
        "cutoff_after_destination_open",
        "missing_dependency_proof",
        "tampered_dependency_proof",
    }
    for case in cases.values():
        if case["proof_status"] != "sealed":
            assert case["expected"] == "reject"
            continue
        available = _utc(case["available_time"])
        cutoff = _utc(case["order_cutoff"])
        destination_open = _utc(case["destination_session_open"])
        if cutoff >= destination_open:
            assert case["expected"] == "reject"
        elif available <= cutoff:
            assert case["expected"] == "eligible"
        else:
            assert case["expected"] == "no_action"


def test_contract_carries_a_non_kospi_non_sndk_generic_fixture() -> None:
    genericity = _json(EXAMPLE_PATH)["genericity_contract"]
    fixtures = genericity["fixtures"]

    assert genericity["public_execution_commands"] == [
        "execute_engine_request",
        "execute_engine_request_batch",
    ]
    assert genericity["required_result_assertions"] == [
        "signed_target",
        "both_leg_costs",
        "same_session_close_flat",
    ]

    assert genericity["forbidden_discriminators"] == [
        "base_strategy_id",
        "strategy_id",
        "provider_id",
        "symbol",
        "feature_id",
    ]
    assert any(
        fixture["source_feature_id"] != "kospi_close"
        and fixture["execution_symbol"] != "SNDK"
        and fixture["source_calendar_id"] != "XKRX"
        and fixture["execution_calendar_id"] != "XNYS"
        for fixture in fixtures
    )


def test_public_strategy_example_uses_the_generic_action_without_a_strategy_branch() -> (
    None
):
    strategy = _json(STRATEGY_PATH)

    assert strategy["signals"]["position_decision"]["field"] == "kospi_return"
    assert strategy["fill_model"]["actions"][0] == {
        "signal": "position_decision",
        "offset_bars": 0,
        "price": "open",
        "action": "apply_position_decision",
    }
    assert strategy["fill_model"]["actions"][1] == {
        "signal": "position_decision",
        "offset_bars": 0,
        "price": "close",
        "action": "flatten",
    }
    assert strategy["risk"]["allow_short"] is True
    assert strategy["data"]["external_features"][0]["alignment"]["carry_policy"] == (
        "forbidden"
    )


def test_shared_external_feature_contract_uses_the_same_availability_order() -> None:
    external_schema = _json(EXTERNAL_FEATURE_SCHEMA_PATH)
    external_example = _json(EXTERNAL_FEATURE_EXAMPLE_PATH)
    strategy = _json(STRATEGY_PATH)

    assert external_schema["properties"]["alignment"]["properties"]["order_cutoff"][
        "properties"
    ]["comparison"] == {"const": CANONICAL_AVAILABILITY_ORDER}
    assert (
        external_example["alignment"]["order_cutoff"]["comparison"]
        == CANONICAL_AVAILABILITY_ORDER
    )
    assert (
        strategy["data"]["external_features"][0]["alignment"]["order_cutoff"][
            "comparison"
        ]
        == CANONICAL_AVAILABILITY_ORDER
    )


def _non_kospi_strategy() -> dict[str, Any]:
    strategy = copy.deepcopy(_json(STRATEGY_PATH))
    strategy["platform"]["display_label"] = "Regional Signal | Generic Target"
    strategy["universe"]["symbols"] = ["GENERIC_TARGET"]
    feature = strategy["data"]["external_features"][0]
    feature["feature_id"] = "regional_market_close"
    feature["source"]["symbol"] = "REGIONAL_INDEX"
    strategy["computed_fields"] = [
        {
            "name": "regional_market_return",
            "op": "indicator.momentum",
            "source": "regional_market_close",
            "period": 1,
            "evaluation_domain": {
                "kind": "reference_stream",
                "feature_id": "regional_market_close",
            },
        },
    ]
    strategy["signals"] = {
        "position_decision": {
            "kind": "long_short_flat",
            "field": "regional_market_return",
            "positive": "long",
            "negative": "short",
            "zero": "flat",
            "missing": "no_action",
        }
    }
    strategy["allocation"]["long_weight"] = 0.35
    strategy["allocation"]["short_weight"] = -0.35
    strategy["metadata"]["strategy_id"] = "generic_cross_market_target_example"
    return strategy


def test_full_pre_session_proof_allows_offset_zero_position_decision_action() -> None:
    normalized = normalize_strategy_run_config(_json(STRATEGY_PATH))
    request = build_engine_request(normalized)

    assert normalized["fill_model"]["actions"][0]["action"] == (
        "apply_position_decision"
    )
    assert normalized["fill_model"]["actions"][0]["offset_bars"] == 0
    assert normalized["signals"]["position_decision"]["field"] == "kospi_return"
    assert request["strategy"]["profile_contract"]["allow_short"] is True
    assert request["strategy"]["profile_contract"]["long_short_mode"] == "long_short"


def test_non_kospi_non_sndk_strategy_uses_the_same_public_action() -> None:
    normalized = normalize_strategy_run_config(_non_kospi_strategy())

    assert normalized["universe"]["symbols"] == ["GENERIC_TARGET"]
    assert normalized["data"]["external_features"][0]["feature_id"] == (
        "regional_market_close"
    )
    assert normalized["fill_model"]["actions"][0] == {
        "signal": "position_decision",
        "offset_bars": 0,
        "price": "open",
        "action": "apply_position_decision",
    }


def test_ordinary_data_dependent_offset_zero_action_is_rejected_without_fallback() -> (
    None
):
    strategy = copy.deepcopy(_json(STRATEGY_PATH))
    strategy["data"]["external_features"] = []
    strategy["computed_fields"] = []
    strategy["signals"] = {
        "entry": {"field": "close", "op": "gt", "right_value": 0},
        "exit": {"field": "close", "op": "eq", "right_value": 0},
    }
    strategy["fill_model"]["actions"][0] = {
        "signal": "entry",
        "offset_bars": 0,
        "price": "open",
        "action": "flatten",
    }

    with pytest.raises(StrategyRunConfigError) as captured:
        normalize_strategy_run_config(strategy)
    _assert_typed_strategy_error(captured.value, "pre_session_dependency_proof_invalid")


def test_dynamic_negative_target_is_typed_rejected_when_short_is_forbidden() -> None:
    strategy = copy.deepcopy(_json(STRATEGY_PATH))
    strategy["risk"]["allow_short"] = False
    strategy["risk"]["long_short"] = "long_only"

    assert strategy["fill_model"]["actions"][0]["action"] == ("apply_position_decision")
    assert strategy["allocation"]["short_weight"] == -1.0
    assert strategy["signals"]["position_decision"]["field"] == "kospi_return"

    with pytest.raises(StrategyRunConfigError) as captured:
        normalize_strategy_run_config(strategy)
    _assert_typed_strategy_error(captured.value, "negative_target_short_forbidden")


def test_supported_negative_target_oracle_uses_the_same_short_forbidden_code() -> None:
    strategy = copy.deepcopy(_json(STRATEGY_PATH))
    strategy["risk"]["allow_short"] = False
    strategy["risk"]["long_short"] = "long_only"
    strategy["fill_model"]["actions"] = [
        {
            "signal": "entry",
            "offset_bars": 1,
            "price": "open",
            "action": "set_target_weights",
            "weights": {"SNDK": -1.0},
        },
        {
            "signal": "exit",
            "offset_bars": 1,
            "price": "open",
            "action": "exit",
        },
    ]

    with pytest.raises(StrategyRunConfigError) as captured:
        normalize_strategy_run_config(strategy)
    _assert_typed_strategy_error(captured.value, "negative_target_short_forbidden")
