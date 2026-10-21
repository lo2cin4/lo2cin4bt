from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator, ValidationError

ROOT = Path(__file__).resolve().parents[1]
PUBLIC_CONFIG = (
    ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
)
MDB_SCHEMA = ROOT / "backtester" / "contracts" / "runtime" / "market-data-bundle-v3.schema.json"


def _feature(policy: str | None = None, feature_id: str = "kospi_close") -> dict[str, Any]:
    feature = deepcopy(json.loads(PUBLIC_CONFIG.read_text(encoding="utf-8"))["data"]["external_features"][0])
    feature["feature_id"] = feature_id
    if policy == "asof_available.v1":
        feature["alignment"].update(
            {
                "policy_version": policy,
                "session_relation": "latest_available_at_destination_cutoff",
                "carry_policy": "bounded_by_max_age",
            }
        )
    return feature


def _builder_inputs(features: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any]]:
    data = json.loads(PUBLIC_CONFIG.read_text(encoding="utf-8"))["data"]
    stream = data["bar_time"]["streams"][0]
    spec = {
        "symbols": ["SNDK"],
        "adjustment_policy": data["bar_time"]["price_model"]["price_basis"],
        "execution_stream": {
            "stream_id": stream["stream_id"],
            "session_scope": data["bar_time"]["session_model"]["session_scope"],
            "bar_spec": stream["bar_spec"],
            "timestamp_semantics": stream["timestamp_semantics"],
        },
        "session_model": data["bar_time"]["session_model"],
    }
    request = {
        "execution_artifact": {
            "provider_id": "yfinance",
            "connector_id": "fixture_execution",
            "calendar_rules_version": "fixture-2024-v1",
            "session_windows": [],
        },
        "reference_artifacts": [
            {
                "feature_spec": feature,
                "connector_id": "fixture_reference",
                "calendar_rules_version": "fixture-2024-v1",
                "session_windows": [],
            }
            for feature in features
        ],
    }
    return spec, request


def _build(features: list[dict[str, Any]]) -> dict[str, Any]:
    from dataloader.market_data_bundle import build_v3_atomic_draft_manifest

    spec, request = _builder_inputs(features)
    return build_v3_atomic_draft_manifest(spec, request)


def test_builder_selects_v1_for_legacy_and_v2_for_any_asof_feature() -> None:
    legacy = _build([_feature()])
    assert legacy["mapping_derivation_policy"]["policy_id"] == "cross_market_session_eligibility.v1"
    assert legacy["mapping_derivation_policy"]["session_relation"] == "same_official_session_label"
    assert "policy_version" not in legacy["reference_streams"][0]["feature_identity"]["alignment"]

    asof = _build([_feature("asof_available.v1")])
    assert asof["mapping_derivation_policy"]["policy_id"] == "cross_market_session_eligibility.v2"
    assert asof["mapping_derivation_policy"]["session_relation"] == "latest_available_at_destination_cutoff"
    assert asof["mapping_derivation_policy"]["order_cutoff"]["available_time_comparison"] == "less_than_or_equal"
    assert asof["reference_streams"][0]["feature_identity"]["alignment"]["carry_policy"] == "bounded_by_max_age"
    Draft202012Validator(json.loads(MDB_SCHEMA.read_text(encoding="utf-8"))).validate(asof)
    invalid = deepcopy(asof)
    invalid["mapping_derivation_policy"]["policy_id"] = "cross_market_session_eligibility.v1"
    with pytest.raises(ValidationError):
        Draft202012Validator(json.loads(MDB_SCHEMA.read_text(encoding="utf-8"))).validate(invalid)


def test_mixed_strict_and_asof_manifest_uses_v2_mapping_without_erasing_identity() -> None:
    manifest = _build(
        [_feature(), _feature("asof_available.v1", feature_id="kospi_close_asof")]
    )
    assert manifest["mapping_derivation_policy"]["policy_id"] == "cross_market_session_eligibility.v2"
    identities = [stream["feature_identity"]["alignment"] for stream in manifest["reference_streams"]]
    assert "policy_version" not in identities[0]
    assert identities[1]["policy_version"] == "asof_available.v1"
    assert identities[1]["session_relation"] == "latest_available_at_destination_cutoff"
    assert set(manifest["tables"]["reference_rows"]) == {"kospi_close", "kospi_close_asof"}
    assert set(manifest["lineage"]["references"]) == {"kospi_close", "kospi_close_asof"}
    assert manifest["lineage"]["source_units"]["eligibility_mapping"][0]["unit_id"] == "cross_market_session_eligibility.v2"
