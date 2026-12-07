"""Independent R1 review probes for the complete reference identity boundary."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

from backtester.EngineRequest_backtester import (
    engine_request_hash,
    validate_engine_request,
)
from dataloader.market_data_bundle import MarketDataBundleV3
from tests.v230_contract_oracle import market_data_bundle_seal_hash


ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / "backtester" / "contracts" / "runtime"
PROVIDER_FEATURE = RUNTIME / "examples" / "external-feature-time-v1.example.json"
LOCAL_FEATURE = (
    RUNTIME / "examples" / "external-feature-time-local-file-v1.example.json"
)
MANIFEST = RUNTIME / "examples" / "market-data-bundle-v3.example.json"
ENGINE_FIXTURES = RUNTIME / "examples" / "engine-request-profile-fixtures-v2.json"


def _json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _delete_path(value: dict[str, Any], path: str) -> None:
    node = value
    parts = path.split(".")
    for part in parts[:-1]:
        node = node[part]
    del node[parts[-1]]


def _object_at(value: dict[str, Any], path: str) -> dict[str, Any]:
    node = value
    if not path:
        return node
    for part in path.split("."):
        node = node[part]
    return node


COMMON_REQUIRED = [
    "schema_version",
    "contract_id",
    "feature_id",
    "field",
    "bar_spec",
    "bar_spec.aggregation",
    "bar_spec.step",
    "bar_spec.unit",
    "bar_spec.price_type",
    "bar_spec.partial_final_bar_policy",
    "calendar_id",
    "timezone",
    "availability",
    "availability.model",
    "availability.lag",
    "availability.lag_semantics",
    "availability.identity_component",
    "availability.display_value",
    "availability.event_time_field",
    "availability.available_time_field",
    "availability.max_age",
    "alignment",
    "alignment.destination_execution_stream_id",
    "alignment.destination_calendar_id",
    "alignment.destination_timezone",
    "alignment.session_relation",
    "alignment.carry_policy",
    "alignment.order_cutoff",
    "alignment.order_cutoff.model",
    "alignment.order_cutoff.timestamp_field",
    "alignment.order_cutoff.destination_open_field",
    "alignment.order_cutoff.comparison",
    "alignment.close_action",
    "alignment.missing_destination_close",
    "validator_replay",
    "validator_replay.source",
    "validator_replay.policy",
    "validator_replay.evidence_fields",
]
PROVIDER_REQUIRED = [
    "source",
    "source.kind",
    "source.provider_id",
    "source.symbol",
    "source.window",
    "source.window.start",
    "source.window.end_exclusive",
]
LOCAL_REQUIRED = [
    "source",
    "source.kind",
    "source.path",
    "source.event_time_column",
    "source.available_time_column",
]


@pytest.mark.parametrize(
    ("example_path", "required_paths"),
    [
        (PROVIDER_FEATURE, COMMON_REQUIRED + PROVIDER_REQUIRED),
        (LOCAL_FEATURE, COMMON_REQUIRED + LOCAL_REQUIRED),
    ],
)
def test_external_feature_schema_requires_every_identity_field(
    example_path: Path,
    required_paths: list[str],
) -> None:
    validator = Draft202012Validator(
        _json(RUNTIME / "external-feature-time-v1.schema.json")
    )
    example = _json(example_path)
    validator.validate(example)

    for path in required_paths:
        missing = copy.deepcopy(example)
        _delete_path(missing, path)
        assert list(validator.iter_errors(missing)), f"schema accepts missing {path}"


@pytest.mark.parametrize(
    ("example_path", "object_paths"),
    [
        (
            PROVIDER_FEATURE,
            [
                "",
                "source",
                "source.window",
                "bar_spec",
                "availability",
                "alignment",
                "alignment.order_cutoff",
                "validator_replay",
            ],
        ),
        (
            LOCAL_FEATURE,
            [
                "",
                "source",
                "bar_spec",
                "availability",
                "alignment",
                "alignment.order_cutoff",
                "validator_replay",
            ],
        ),
    ],
)
def test_external_feature_schema_denies_unknown_fields_at_every_object_boundary(
    example_path: Path,
    object_paths: list[str],
) -> None:
    validator = Draft202012Validator(
        _json(RUNTIME / "external-feature-time-v1.schema.json")
    )
    example = _json(example_path)

    for path in object_paths:
        unknown = copy.deepcopy(example)
        _object_at(unknown, path)["review_unknown"] = True
        assert list(validator.iter_errors(unknown)), f"schema accepts unknown at {path}"


def test_display_value_is_excluded_from_sealed_result_identity() -> None:
    feature = _json(PROVIDER_FEATURE)
    request = _request_for_feature(feature)
    bundle = MarketDataBundleV3.open(MANIFEST)
    bundle.validate_against_engine_request(request)

    changed_display = copy.deepcopy(request)
    changed_display["data_requirements"]["external_features"][0]["availability"][
        "display_value"
    ] = "Presentation text changed without changing market-data identity"
    bundle.validate_against_engine_request(changed_display)

    sealed_identity = bundle.read_manifest()["reference_streams"][0]["feature_identity"]
    assert "display_value" not in sealed_identity["availability"]


def test_rehashed_manifest_identity_still_must_match_engine_request(
    tmp_path: Path,
) -> None:
    manifest = _json(MANIFEST)
    manifest["reference_streams"][0]["feature_identity"]["field"] = "open"
    content_hash = market_data_bundle_seal_hash(manifest)
    manifest["seal"]["content_hash"] = content_hash
    manifest["bundle_id"] = f"mdbv3-sha256-{content_hash}"
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    bundle = MarketDataBundleV3.open(manifest_path)
    request = _request_for_feature(_json(PROVIDER_FEATURE))
    with pytest.raises(ValueError, match="identity does not match EngineRequest"):
        bundle.validate_against_engine_request(request)


def _request_for_feature(feature: dict[str, Any]) -> dict[str, Any]:
    execution = _json(MANIFEST)["execution_stream"]
    return {
        "data_requirements": {
            "bundle_schema_version": "market_data_bundle.v3",
            "symbols": list(execution["symbols"]),
            "external_features": [feature],
            "bar_time": {
                "session_model": {
                    "calendar_id": execution["calendar_id"],
                    "timezone": execution["timezone"],
                    "session_scope": execution["session_scope"],
                },
                "price_model": {"price_basis": execution["price_basis"]},
                "streams": [
                    {
                        "stream_id": execution["stream_id"],
                        "source": {"provider_id": execution["provider_id"]},
                        "bar_spec": copy.deepcopy(execution["bar_spec"]),
                        "timestamp_semantics": copy.deepcopy(
                            execution["timestamp_semantics"]
                        ),
                    }
                ],
            },
        },
        "strategy": {"stream_binding": {"execution_stream_id": execution["stream_id"]}},
    }


def test_engine_request_boundary_requires_closed_external_feature_identity() -> None:
    fixture = _json(ENGINE_FIXTURES)["requests"][0]
    for mutation in ("missing", "unknown"):
        request = copy.deepcopy(fixture)
        feature = _json(PROVIDER_FEATURE)
        if mutation == "missing":
            del feature["availability"]["max_age"]
            expected = r"invalid_request: .*missing field .max_age."
        else:
            feature["alignment"]["review_unknown"] = True
            expected = r"invalid_request: .*unknown field .review_unknown."
        request["data_requirements"]["external_features"] = [feature]
        request["request_hash"] = engine_request_hash(request)
        with pytest.raises(ValueError, match=expected):
            validate_engine_request(request)


def test_alignment_identity_matches_the_formal_runtime_cutoff_order() -> None:
    expected = "available_time <= order_cutoff < destination_session_open"
    external_schema = _json(RUNTIME / "external-feature-time-v1.schema.json")
    bundle_schema = _json(RUNTIME / "market-data-bundle-v3.schema.json")
    manifest = _json(MANIFEST)

    assert manifest["mapping_derivation_policy"]["order_cutoff"] == {
        "basis": "destination_open_minus",
        "offset": "PT1S",
        "available_time_comparison": "less_than_or_equal",
    }
    assert (
        external_schema["properties"]["alignment"]["properties"]["order_cutoff"][
            "properties"
        ]["comparison"]["const"]
        == expected
    )
    assert (
        bundle_schema["$defs"]["externalAlignmentIdentity"]["properties"][
            "order_cutoff"
        ]["properties"]["comparison"]["const"]
        == expected
    )
    assert (
        manifest["reference_streams"][0]["feature_identity"]["alignment"][
            "order_cutoff"
        ]["comparison"]
        == expected
    )


def test_cutoff_boundary_fixture_matches_the_canonical_inclusive_order() -> None:
    fixture = _json(
        ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1.json"
    )
    cases = {case["case_id"]: case for case in fixture["cutoff_cases"]}

    assert cases["available_before"]["expected"] == "eligible"
    assert (
        cases["available_before"]["available_timestamp"]
        < cases["available_before"]["order_cutoff_timestamp"]
        < cases["available_before"]["destination_open_timestamp"]
    )
    assert cases["available_equal"]["expected"] == "eligible"
    assert (
        cases["available_equal"]["available_timestamp"]
        == cases["available_equal"]["order_cutoff_timestamp"]
        < cases["available_equal"]["destination_open_timestamp"]
    )
    assert cases["available_after"]["expected"] == "reject_after_cutoff"
    assert (
        cases["available_after"]["available_timestamp"]
        == cases["available_after"]["destination_open_timestamp"]
        > cases["available_after"]["order_cutoff_timestamp"]
    )
