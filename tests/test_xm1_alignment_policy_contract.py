from __future__ import annotations

from copy import deepcopy
import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator, ValidationError


ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "backtester" / "contracts" / "runtime" / "external-feature-time-v1.schema.json"
AUTHORITY_PATH = ROOT / "backtester" / "contracts" / "runtime" / "execution-capability-authority-v1.json"
PUBLIC_CONFIG = ROOT / "backtester" / "contracts" / "strategy" / "examples" / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"


def _config() -> dict[str, Any]:
    return json.loads(PUBLIC_CONFIG.read_text(encoding="utf-8"))


def _schema_validator() -> Draft202012Validator:
    return Draft202012Validator(json.loads(SCHEMA_PATH.read_text(encoding="utf-8")))


def _alignment(config: dict[str, Any]) -> dict[str, Any]:
    return config["data"]["external_features"][0]["alignment"]


def _asof_config() -> dict[str, Any]:
    config = _config()
    config["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    config["data"].pop("tradable_benchmark", None)
    data = config["data"]
    data["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1", "start_mode": "cold_start"
    }
    score_end = date.fromisoformat(data["end_date"]) - timedelta(days=1)
    data["evaluation_window"] = {
        "history_start": data["start_date"],
        "score_start": data["start_date"],
        "score_end": score_end.isoformat(),
    }
    alignment = _alignment(config)
    alignment["policy_version"] = "asof_available.v1"
    alignment["session_relation"] = "latest_available_at_destination_cutoff"
    alignment["carry_policy"] = "bounded_by_max_age"
    config["fill_model"]["actions"] = [
        {
            "signal": "position_decision",
            "offset_bars": 1,
            "price": "open",
            "action": "apply_position_decision",
        }
    ]
    return config


def _request(config: dict[str, Any]) -> dict[str, Any]:
    from backtester.EngineRequest_backtester import build_engine_request

    return build_engine_request(config)


def _preflight(request: dict[str, Any], **kwargs: Any) -> Any:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        preflight_execution_capability,
    )

    return preflight_execution_capability(engine_request=request, **kwargs)


def test_legacy_public_fixture_is_valid_and_builder_does_not_mutate_input() -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        preflight_execution_capability,
    )

    config = _config()
    before = deepcopy(config)
    _schema_validator().validate(config["data"]["external_features"][0])
    request = _request(config)
    assert config == before
    alignment = request["data_requirements"]["external_features"][0]["alignment"]
    assert "policy_version" not in alignment
    assert alignment["session_relation"] == "same_official_session_label"
    assert alignment["carry_policy"] == "forbidden"
    result = preflight_execution_capability(request)
    assert result.route_authority["owner"] == "rust_only"


def test_complete_asof_policy_is_a_schema_branch_and_active_at_static_preflight() -> None:
    config = _asof_config()
    _schema_validator().validate(config["data"]["external_features"][0])
    request = _request(config)
    alignment = request["data_requirements"]["external_features"][0]["alignment"]
    assert alignment["policy_version"] == "asof_available.v1"
    assert alignment["session_relation"] == "latest_available_at_destination_cutoff"
    result = _preflight(request)
    assert result.route_authority["owner"] == "rust_only"
    assert result.result_materialization == "full"


@pytest.mark.parametrize(
    "mutation",
    [
        lambda alignment: alignment.update(
            session_relation="latest_available_at_destination_cutoff",
            carry_policy="bounded_by_max_age",
        ),
        lambda alignment: alignment.update(
            policy_version="future.v9",
            session_relation="same_official_session_label",
            carry_policy="forbidden",
        ),
        lambda alignment: alignment.update(
            policy_version="asof_available.v1",
            session_relation="same_official_session_label",
            carry_policy="bounded_by_max_age",
        ),
    ],
)
def test_unknown_or_mixed_policy_shape_is_rejected_by_schema(mutation: Any) -> None:
    config = _config()
    mutation(_alignment(config))
    with pytest.raises(ValidationError):
        _schema_validator().validate(config["data"]["external_features"][0])


def test_direct_request_unknown_policy_fails_closed_without_schema_builder() -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    request = _request(_config())
    alignment = request["data_requirements"]["external_features"][0]["alignment"]
    alignment["policy_version"] = "future.v9"
    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(request)
    assert caught.value.code == "execution_capability_unknown_alignment_policy"
    assert caught.value.details["field_path"] == "data_requirements.external_features[0].alignment"
    assert caught.value.details["message"] == "unknown reference alignment policy"


@pytest.mark.parametrize("policy", [None, "legacy_strict", True, 7])
def test_direct_request_non_public_policy_values_fail_closed(policy: Any) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    request = _request(_config())
    alignment = request["data_requirements"]["external_features"][0]["alignment"]
    alignment["policy_version"] = policy
    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(request)
    assert caught.value.code == "execution_capability_unknown_alignment_policy"
    assert caught.value.details["field_path"] == "data_requirements.external_features[0].alignment"


def test_active_policy_in_any_feature_is_admitted_by_static_preflight() -> None:
    from backtester.EngineRequest_backtester import engine_request_hash

    config = _config()
    data = config["data"]
    data["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1", "start_mode": "cold_start"
    }
    score_end = date.fromisoformat(data["end_date"]) - timedelta(days=1)
    data["evaluation_window"] = {
        "history_start": data["start_date"],
        "score_start": data["start_date"],
        "score_end": score_end.isoformat(),
    }
    request = _request(config)
    second = deepcopy(request["data_requirements"]["external_features"][0])
    second["feature_id"] = "reserved_reference"
    second["alignment"]["policy_version"] = "asof_available.v1"
    second["alignment"]["session_relation"] = "latest_available_at_destination_cutoff"
    second["alignment"]["carry_policy"] = "bounded_by_max_age"
    request["data_requirements"]["external_features"].append(second)
    request["request_hash"] = engine_request_hash(request)
    result = _preflight(request)
    assert result.route_authority["owner"] == "rust_only"
    assert result.result_materialization == "full"


def test_direct_request_mixed_relation_and_carry_fails_closed() -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    request = _request(_config())
    alignment = request["data_requirements"]["external_features"][0]["alignment"]
    alignment["session_relation"] = "latest_available_at_destination_cutoff"
    alignment["carry_policy"] = "forbidden"
    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(request)
    assert caught.value.code == "execution_capability_alignment_policy_invalid"
    assert caught.value.details["field_path"] == "data_requirements.external_features[0].alignment"


@pytest.mark.parametrize(
    "mutation",
    [
        lambda authority: authority.pop("reference_alignment_policies"),
        lambda authority: authority["reference_alignment_policies"]["asof_available.v1"].__setitem__("status", "reserved"),
        lambda authority: authority["reference_alignment_policies"]["legacy_strict"].__setitem__("carry_policy", "bounded_by_max_age"),
    ],
)
def test_malformed_alignment_authority_fails_closed(tmp_path: Path, mutation: Any) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    mutation(authority)
    changed = tmp_path / "authority.json"
    changed.write_text(json.dumps(authority), encoding="utf-8")
    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(_request(_config()), authority_path=changed)
    assert caught.value.code == "execution_capability_alignment_authority_invalid"


def test_authority_declares_active_legacy_and_active_asof_policies() -> None:
    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    declarations = authority["reference_alignment_policies"]
    assert declarations["legacy_strict"] == {
        "policy_version": None,
        "session_relation": "same_official_session_label",
        "carry_policy": "forbidden",
        "status": "active",
    }
    assert declarations["asof_available.v1"] == {
        "policy_version": "asof_available.v1",
        "session_relation": "latest_available_at_destination_cutoff",
        "carry_policy": "bounded_by_max_age",
        "status": "active",
        "support": "supported_rust_v3_sealed_route",
    }
