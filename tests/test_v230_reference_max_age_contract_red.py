from __future__ import annotations

import copy
import json
import re
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

from runtime_contracts import timeframe_contracts
from backtester.EngineRequest_backtester import (
    engine_request_hash,
    validate_engine_request,
)
from backtester.StrategyRunConfig_backtester import (
    StrategyRunConfigError,
    normalize_strategy_run_config,
)
from dataloader.market_data_bundle import (
    ReferenceIngressArtifact,
    seal_execution_ingress_as_v3,
    seal_market_data_bundle_v3,
    validate_market_data_bundle_v3_manifest,
    validate_market_data_bundle_v3_replay,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_CONTRACTS = REPO_ROOT / "backtester" / "contracts" / "runtime"
EXTERNAL_SCHEMA = RUNTIME_CONTRACTS / "external-feature-time-v1.schema.json"
BUNDLE_SCHEMA = RUNTIME_CONTRACTS / "market-data-bundle-v3.schema.json"
INGRESS_SCHEMA = RUNTIME_CONTRACTS / "market-data-ingress-batch-v1.schema.json"
PROVIDER_EXAMPLE = (
    RUNTIME_CONTRACTS / "examples" / "external-feature-time-v1.example.json"
)
LOCAL_FILE_EXAMPLE = (
    RUNTIME_CONTRACTS / "examples" / "external-feature-time-local-file-v1.example.json"
)
BUNDLE_EXAMPLE = RUNTIME_CONTRACTS / "examples" / "market-data-bundle-v3.example.json"
ENGINE_REQUEST_EXAMPLES = (
    RUNTIME_CONTRACTS / "examples" / "engine-request-profile-fixtures-v2.json"
)
STRATEGY_EXAMPLE = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
)

MAX_AGE_BOUNDARIES = [
    ("PT9223372036S", "PT9223372037S"),
    ("PT153722867M", "PT153722868M"),
    ("PT2562047H", "PT2562048H"),
    ("P106751D", "P106752D"),
]
MALFORMED = "reference_max_age_duration_malformed"
ZERO = "reference_max_age_duration_zero"
OVERFLOW = "reference_max_age_duration_overflow"

EXPECTED_FRESHNESS_POLICY = {
    "basis": "destination_session_open_minus_selected_available_time",
    "max_age_field": "reference_stream.availability_identity.max_age",
    "comparison": "less_than_or_equal",
    "applies_after": "order_cutoff_selection",
    "stale_reason": "stale_by_max_age",
    "stale_value_policy": "null_no_carry",
}
EXPECTED_REASON_ENUM = [
    "eligible_available_by_cutoff",
    "destination_session_missing",
    "available_after_cutoff",
    "stale_by_max_age",
]


def _json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _max_age_contracts() -> list[dict[str, Any]]:
    external = _json(EXTERNAL_SCHEMA)["$defs"]
    bundle = _json(BUNDLE_SCHEMA)["$defs"]
    ingress = _json(INGRESS_SCHEMA)["$defs"]
    return [
        external["providerAvailability"]["properties"]["max_age"],
        external["localFileAvailability"]["properties"]["max_age"],
        bundle["providerAvailabilityIdentity"]["properties"]["max_age"],
        bundle["localAvailabilityIdentity"]["properties"]["max_age"],
        ingress["referenceMetadata"]["properties"]["availability_identity"][
            "properties"
        ]["max_age"],
    ]


def _engine_request_with_max_age(max_age: str) -> dict[str, Any]:
    request = copy.deepcopy(_json(ENGINE_REQUEST_EXAMPLES)["requests"][0])
    feature = copy.deepcopy(_json(PROVIDER_EXAMPLE))
    feature["availability"]["max_age"] = max_age
    alignment = feature["alignment"]
    alignment["destination_execution_stream_id"] = request["strategy"][
        "stream_binding"
    ]["execution_stream_id"]
    session_model = request["data_requirements"]["bar_time"]["session_model"]
    alignment["destination_calendar_id"] = session_model["calendar_id"]
    alignment["destination_timezone"] = session_model["timezone"]
    request["data_requirements"]["external_features"] = [feature]
    request["request_hash"] = engine_request_hash(request)
    return request


def _manifest_with_max_age(max_age: str) -> dict[str, Any]:
    manifest = copy.deepcopy(_json(BUNDLE_EXAMPLE))
    stream = manifest["reference_streams"][0]
    stream["availability_identity"]["max_age"] = max_age
    stream["feature_identity"]["availability"]["max_age"] = max_age
    return manifest


def test_max_age_is_one_explicit_closed_identity_across_all_reference_contracts() -> (
    None
):
    contracts = _max_age_contracts()
    patterns = {contract["pattern"] for contract in contracts}
    assert len(patterns) == 1
    assert all(contract["type"] == "string" for contract in contracts)
    assert all("default" not in contract for contract in contracts)

    external_defs = _json(EXTERNAL_SCHEMA)["$defs"]
    bundle_defs = _json(BUNDLE_SCHEMA)["$defs"]
    ingress_metadata = _json(INGRESS_SCHEMA)["$defs"]["referenceMetadata"]
    for availability in (
        external_defs["providerAvailability"],
        external_defs["localFileAvailability"],
        bundle_defs["providerAvailabilityIdentity"],
        bundle_defs["localAvailabilityIdentity"],
        ingress_metadata["properties"]["availability_identity"],
    ):
        assert availability["additionalProperties"] is False
        assert "max_age" in availability["required"]


@pytest.mark.parametrize("max_age", ["PT1S", "PT1M", "PT1H", "P1D"])
def test_positive_supported_max_age_format_is_valid_for_provider_and_local_file(
    max_age: str,
) -> None:
    validator = Draft202012Validator(_json(EXTERNAL_SCHEMA))
    for example_path in (PROVIDER_EXAMPLE, LOCAL_FILE_EXAMPLE):
        payload = copy.deepcopy(_json(example_path))
        payload["availability"]["max_age"] = max_age
        validator.validate(payload)


@pytest.mark.parametrize("max_age", ["", "P1W", "PT1.5H", "PT", "1D", "p1d"])
def test_malformed_max_age_format_is_rejected_by_the_public_schema(
    max_age: str,
) -> None:
    validator = Draft202012Validator(_json(EXTERNAL_SCHEMA))
    for example_path in (PROVIDER_EXAMPLE, LOCAL_FILE_EXAMPLE):
        payload = copy.deepcopy(_json(example_path))
        payload["availability"]["max_age"] = max_age
        assert not validator.is_valid(payload)


def test_zero_max_age_is_rejected_consistently_without_a_default_or_fallback() -> None:
    for contract in _max_age_contracts():
        pattern = contract["pattern"]
        for zero in ("PT0S", "PT0M", "PT0H", "P0D"):
            assert re.fullmatch(pattern, zero) is None


def test_mdbv3_mapping_policy_seals_the_complete_max_age_freshness_contract() -> None:
    schema_policy = _json(BUNDLE_SCHEMA)["$defs"]["mappingPolicy"]
    example_policy = _json(BUNDLE_EXAMPLE)["mapping_derivation_policy"]

    assert "freshness" in schema_policy["required"]
    freshness_schema = schema_policy["properties"]["freshness"]
    assert freshness_schema["additionalProperties"] is False
    assert set(freshness_schema["required"]) == set(EXPECTED_FRESHNESS_POLICY)
    assert {
        field: freshness_schema["properties"][field]["const"]
        for field in EXPECTED_FRESHNESS_POLICY
    } == EXPECTED_FRESHNESS_POLICY
    assert schema_policy["properties"]["reason_enum"]["const"] == (EXPECTED_REASON_ENUM)
    assert example_policy["freshness"] == EXPECTED_FRESHNESS_POLICY
    assert example_policy["reason_enum"] == EXPECTED_REASON_ENUM


@pytest.mark.parametrize(("maximum", "overflow"), MAX_AGE_BOUNDARIES)
def test_schema_grammar_and_python_semantics_share_the_checked_i64_ns_boundary(
    maximum: str,
    overflow: str,
) -> None:
    for contract in _max_age_contracts():
        assert re.fullmatch(contract["pattern"], maximum) is not None
        assert re.fullmatch(contract["pattern"], overflow) is not None

    assert timeframe_contracts.parse_external_feature_max_age_ns(maximum) > 0
    with pytest.raises(ValueError, match=f"^{OVERFLOW}$"):
        timeframe_contracts.parse_external_feature_max_age_ns(overflow)


@pytest.mark.parametrize(
    ("value", "code"),
    [("PT0S", ZERO), ("P1W", MALFORMED), ("P106752D", OVERFLOW)],
)
def test_python_duration_parser_preserves_stable_error_codes(
    value: str,
    code: str,
) -> None:
    with pytest.raises(ValueError, match=f"^{code}$"):
        timeframe_contracts.parse_external_feature_max_age_ns(value)


@pytest.mark.parametrize(
    ("value", "code"),
    [("PT0S", ZERO), ("P1W", MALFORMED), ("P106752D", OVERFLOW)],
)
def test_all_public_python_identities_preserve_duration_error_codes(
    value: str,
    code: str,
) -> None:
    config = copy.deepcopy(_json(STRATEGY_EXAMPLE))
    config["data"]["external_features"] = [copy.deepcopy(_json(PROVIDER_EXAMPLE))]
    config["data"]["external_features"][0]["availability"]["max_age"] = value
    with pytest.raises(StrategyRunConfigError, match=f"^{code}$"):
        normalize_strategy_run_config(config)

    from backtester.ExecutionCapabilityPreflight_backtester import ExecutionCapabilityPreflightError

    with pytest.raises(ExecutionCapabilityPreflightError) as error:
        validate_engine_request(_engine_request_with_max_age(value))
    assert error.value.code == code
    assert error.value.details["field_path"] == "request"

    feature = copy.deepcopy(_json(PROVIDER_EXAMPLE))
    feature["availability"]["max_age"] = value
    with pytest.raises(ValueError, match=f"^{code}$"):
        ReferenceIngressArtifact(
            feature_spec=feature,
            ingress_path="not-read-before-max-age-validation.parquet",
            connector_id="yfinance_python_v1",
            session_windows=(),
            calendar_rules_version="review-v1",
        )

    with pytest.raises(ValueError, match=f"^{code}$"):
        validate_market_data_bundle_v3_manifest(_manifest_with_max_age(value))


@pytest.mark.parametrize(("maximum", "overflow"), MAX_AGE_BOUNDARIES)
def test_public_config_and_engine_request_apply_semantics_after_schema(
    maximum: str,
    overflow: str,
) -> None:
    config = copy.deepcopy(_json(STRATEGY_EXAMPLE))
    config["data"]["external_features"] = [copy.deepcopy(_json(PROVIDER_EXAMPLE))]
    config["data"]["external_features"][0]["availability"]["max_age"] = maximum
    normalize_strategy_run_config(config)
    config["data"]["external_features"][0]["availability"]["max_age"] = overflow
    with pytest.raises(StrategyRunConfigError, match=f"^{OVERFLOW}$"):
        normalize_strategy_run_config(config)

    validate_engine_request(_engine_request_with_max_age(maximum))
    from backtester.ExecutionCapabilityPreflight_backtester import ExecutionCapabilityPreflightError

    with pytest.raises(ExecutionCapabilityPreflightError) as error:
        validate_engine_request(_engine_request_with_max_age(overflow))
    assert error.value.code == OVERFLOW
    assert error.value.details["field_path"] == "request"


@pytest.mark.parametrize(("maximum", "overflow"), MAX_AGE_BOUNDARIES)
def test_public_ingress_and_mdbv3_preflight_overflow_before_io_or_publish(
    tmp_path: Path,
    maximum: str,
    overflow: str,
) -> None:
    valid_feature = copy.deepcopy(_json(PROVIDER_EXAMPLE))
    valid_feature["availability"]["max_age"] = maximum
    artifact = ReferenceIngressArtifact(
        feature_spec=valid_feature,
        ingress_path=tmp_path / "missing-reference.parquet",
        connector_id="yfinance_python_v1",
        session_windows=(),
        calendar_rules_version="review-v1",
    )
    valid_feature["availability"]["max_age"] = overflow

    output = tmp_path / "must-not-publish"
    with pytest.raises(ValueError, match=f"^{OVERFLOW}$"):
        seal_execution_ingress_as_v3(
            ingress_path=tmp_path / "missing-execution.parquet",
            session_windows=(),
            spec={"external_features": [valid_feature]},
            provider_id="yfinance",
            connector_id="yfinance_python_v1",
            reference_ingresses=[artifact],
            output_root=output,
        )
    assert not output.exists()

    manifest = _manifest_with_max_age(overflow)
    with pytest.raises(ValueError, match=f"^{OVERFLOW}$"):
        validate_market_data_bundle_v3_manifest(manifest)
    with pytest.raises(ValueError, match=f"^{OVERFLOW}$"):
        seal_market_data_bundle_v3(
            manifest,
            tmp_path / "missing-ingress-root",
            tmp_path / "missing-output-root",
        )
    with pytest.raises(ValueError, match=f"^{OVERFLOW}$"):
        validate_market_data_bundle_v3_replay(
            manifest,
            tmp_path / "missing-bundle-root",
        )
    assert not output.exists()
