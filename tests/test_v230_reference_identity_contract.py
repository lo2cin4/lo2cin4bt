"""Focused contract tests for the complete MDBv3 reference identity."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

from dataloader.market_data_bundle import MarketDataBundleV3
from tests.v230_contract_oracle import market_data_bundle_seal_hash


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ROOT = REPO_ROOT / "backtester" / "contracts" / "runtime"
MANIFEST_PATH = RUNTIME_ROOT / "examples" / "market-data-bundle-v3.example.json"
FEATURE_PATH = RUNTIME_ROOT / "examples" / "external-feature-time-v1.example.json"


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _request(feature: dict[str, Any]) -> dict[str, Any]:
    execution = _load(MANIFEST_PATH)["execution_stream"]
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


def _set_path(payload: dict[str, Any], path: str, value: Any) -> None:
    node: dict[str, Any] = payload
    parts = path.split(".")
    for part in parts[:-1]:
        node = node[part]
    node[parts[-1]] = value


@pytest.mark.parametrize(
    ("path", "changed"),
    [
        ("source.window.start", "2024-03-02T00:00:00Z"),
        ("source.window.end_exclusive", "2024-07-09T00:00:00Z"),
        ("field", "open"),
        ("bar_spec.partial_final_bar_policy", "emit"),
        ("availability.max_age", "PT1H"),
        ("alignment.destination_execution_stream_id", "execution_other"),
        ("alignment.destination_calendar_id", "XNAS"),
        ("alignment.destination_timezone", "UTC"),
        ("alignment.session_relation", "different_session"),
        ("alignment.carry_policy", "allowed"),
        ("alignment.order_cutoff.model", "implicit"),
        ("alignment.order_cutoff.timestamp_field", "another_cutoff"),
        ("alignment.order_cutoff.destination_open_field", "another_open"),
        ("alignment.order_cutoff.comparison", "less_than"),
        ("alignment.close_action", "dynamic_close"),
        ("alignment.missing_destination_close", "skip"),
        ("validator_replay.source", "sealed_mapping"),
        ("validator_replay.policy", "trust_manifest"),
        ("validator_replay.evidence_fields", ["source_row_id"]),
    ],
)
def test_request_manifest_reference_identity_is_exact(
    path: str,
    changed: Any,
) -> None:
    bundle = MarketDataBundleV3.open(MANIFEST_PATH)
    feature = _load(FEATURE_PATH)
    bundle.validate_against_engine_request(_request(copy.deepcopy(feature)))

    _set_path(feature, path, changed)
    with pytest.raises(ValueError, match="identity"):
        bundle.validate_against_engine_request(_request(feature))


def test_mdbv3_schema_requires_closed_complete_feature_identity() -> None:
    schema = Draft202012Validator(
        _load(RUNTIME_ROOT / "market-data-bundle-v3.schema.json")
    )
    manifest = _load(MANIFEST_PATH)
    schema.validate(manifest)

    missing = copy.deepcopy(manifest)
    del missing["reference_streams"][0]["feature_identity"]
    assert list(schema.iter_errors(missing))

    unknown = copy.deepcopy(manifest)
    unknown["reference_streams"][0]["feature_identity"]["alignment"]["unknown"] = True
    assert list(schema.iter_errors(unknown))


def test_result_changing_reference_identity_is_bound_into_seal_hash() -> None:
    manifest = _load(MANIFEST_PATH)
    original = market_data_bundle_seal_hash(manifest)
    manifest["reference_streams"][0]["feature_identity"]["field"] = "open"

    assert market_data_bundle_seal_hash(manifest) != original


@pytest.mark.parametrize("feature_count", [0, 2])
def test_request_manifest_reference_identity_cardinality_is_exact(
    feature_count: int,
) -> None:
    bundle = MarketDataBundleV3.open(MANIFEST_PATH)
    feature = _load(FEATURE_PATH)
    request = _request(feature)
    request["data_requirements"]["external_features"] = [
        copy.deepcopy(feature) for _ in range(feature_count)
    ]

    with pytest.raises(ValueError, match="identity cardinality"):
        bundle.validate_against_engine_request(request)
