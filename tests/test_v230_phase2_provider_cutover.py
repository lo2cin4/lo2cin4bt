from __future__ import annotations

import copy
import json
from pathlib import Path

from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

from runtime_contracts.provider_authority import (
    evaluate_provider_atomic_cutover,
    load_provider_connector_authority,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
TARGET_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "provider-connector-authority-v1.example.json"
)
PREFLIGHT_SCHEMA_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "provider-cutover-preflight-v1.schema.json"
)


def _target() -> dict:
    return json.loads(TARGET_PATH.read_text(encoding="utf-8"))


def _assert_preflight_schema(result: dict) -> None:
    schema = json.loads(PREFLIGHT_SCHEMA_PATH.read_text(encoding="utf-8"))
    errors = sorted(Draft202012Validator(schema).iter_errors(result), key=str)
    assert errors == [], "provider cutover preflight schema errors: " + "; ".join(
        error.message for error in errors
    )


def _all_certifications(target: dict) -> dict:
    return {
        source_id: {
            "status": "passed",
            "connector_id": connector["connector_id"],
            "evidence": f"fixture:{source_id}:v1",
        }
        for source_id, connector in target["connectors"].items()
    }


def test_cutover_preflight_is_blocked_without_certifications_or_prerequisite_resolution() -> (
    None
):
    active_before = copy.deepcopy(load_provider_connector_authority())
    target = _target()
    target["activation_prerequisites"][0]["status"] = "blocked"
    result = evaluate_provider_atomic_cutover(target)

    _assert_preflight_schema(result)
    assert result["schema_version"] == "provider_cutover_preflight.v1"
    assert result["status"] == "blocked"
    assert result["activation"]["performed"] is False
    assert any(
        item["code"] == "target_connector_not_certified" for item in result["blockers"]
    )
    assert any(
        item["code"] == "activation_prerequisite_blocked" for item in result["blockers"]
    )
    assert load_provider_connector_authority() == active_before


def test_cutover_preflight_requires_matching_connector_identity() -> None:
    target = _target()
    certifications = _all_certifications(target)
    certifications["binance"]["connector_id"] = "binance_python_frames_v1"

    result = evaluate_provider_atomic_cutover(
        target,
        certifications=certifications,
        resolved_prerequisites={"legacy_xls_public_contract_resolution"},
    )

    _assert_preflight_schema(result)
    assert result["status"] == "blocked"
    assert any(
        item["code"] == "certification_connector_mismatch"
        for item in result["blockers"]
    )


def test_cutover_preflight_can_report_ready_without_mutating_active_registry() -> None:
    active_before = copy.deepcopy(load_provider_connector_authority())
    target = _target()
    result = evaluate_provider_atomic_cutover(
        target,
        certifications=_all_certifications(target),
    )

    _assert_preflight_schema(result)
    assert result["status"] == "ready"
    assert result["activation"]["performed"] is False
    assert result["blockers"] == []
    assert result["target_registry_role"] == "target_blueprint"
    assert load_provider_connector_authority() == active_before


def test_engine_request_bundle_contract_matches_active_authority() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    config = json.loads(
        (
            REPO_ROOT
            / "backtester"
            / "contracts"
            / "strategy"
            / "examples"
            / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
        ).read_text(encoding="utf-8")
    )
    request = build_engine_request(config)
    active = load_provider_connector_authority()
    assert (
        request["data_requirements"]["bundle_schema_version"]
        == active["bundle_contract"]
    )
