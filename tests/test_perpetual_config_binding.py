"""Generic authoring -> canonical request; no provider or financial arithmetic."""

import copy
import json
from pathlib import Path
import pytest
from backtester.EngineRequest_backtester import (
    build_engine_request,
    strategy_run_from_engine_request,
)
from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
from backtester.ExecutionCapabilityPreflight_backtester import (
    preflight_execution_capability,
)

ROOT = Path(__file__).resolve().parents[1]


def config(symbol="BTCUSDT"):
    return (
        json.loads(
            (
                ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json"
            ).read_text(encoding="utf-8")
        )
        | {}
    )


@pytest.mark.parametrize("symbol", ["BTCUSDT", "ETHUSDT", "SOLUSDT"])
def test_generic_config_derives_identity_and_preserves_one_model(symbol):
    raw = config()
    raw["universe"]["symbols"] = [symbol]
    before = copy.deepcopy(raw)
    request = build_engine_request(raw, request_id="caller-run")
    model = request["simulation"]["perpetual_execution_spec"]
    assert model["account"]["identity"]["instrument"] == symbol
    assert model["account"]["identity"]["execution_id"] == "caller-run"
    assert (
        model["account"]["identity"]["candidate_id"]
        == request["strategy"]["strategy_id"]
    )
    assert (
        model["account"]["initial_wallet"]
        == request["simulation"]["account"]["starting_balance_atoms"]
        == "100000000000"
    )
    assert request["simulation"]["fill_model"] == raw["fill_model"]
    assert raw == before
    reconstructed = strategy_run_from_engine_request(request)
    assert (
        reconstructed["simulation"]["perpetual_execution_config"]
        == raw["simulation"]["perpetual_execution_config"]
    )
    assert (
        build_engine_request(reconstructed, request_id="caller-run")["simulation"]
        == request["simulation"]
    )
    assert (
        preflight_execution_capability(request).output_capability_id
        == "perpetual_single_candidate_detail.v1"
    )


@pytest.mark.parametrize(
    "field",
    [
        "cost",
        "margin",
        "liquidity",
        "price",
        "position_policy",
        "atomic_batch",
        "baseline_weights",
    ],
)
def test_legacy_financial_fields_are_rejected_before_normalization(field):
    raw = config()
    raw["fill_model"][field] = {}
    with pytest.raises(ValueError, match="perpetual"):
        normalize_strategy_run_config(raw)


@pytest.mark.parametrize(
    "mutation",
    [
        "model_missing",
        "identity",
        "wallet",
        "cash",
        "market",
        "inputs",
        "integer",
        "unknown",
    ],
)
def test_ambiguous_models_fail_before_provider_work(mutation):
    raw = config()
    model = raw["simulation"]["perpetual_execution_config"]
    if mutation == "model_missing":
        raw["simulation"].pop("perpetual_execution_config")
    elif mutation == "identity":
        model["account"]["identity"] = {"instrument": "FORGED"}
    elif mutation == "wallet":
        model["account"]["initial_wallet"] = "123"
    elif mutation == "cash":
        raw["simulation"]["account"]["account_type"] = "cash"
    elif mutation == "market":
        raw["data"]["provider_options"]["market_type"] = "spot"
    elif mutation == "inputs":
        raw["data"]["provider_options"].pop("account_inputs")
    elif mutation == "integer":
        model["account"]["scales"]["money_increment"] = 1
    else:
        model["unknown"] = True
    with pytest.raises(ValueError, match="perpetual"):
        build_engine_request(raw)


def test_model_change_changes_request_hash_and_never_defaults_cost():
    raw = config()
    first = build_engine_request(raw)
    raw["simulation"]["perpetual_execution_config"]["cost"]["fee"]["notional_bps"] += 1
    assert build_engine_request(raw)["request_hash"] != first["request_hash"]
    raw["simulation"]["perpetual_execution_config"]["cost"].pop("fee")
    with pytest.raises(ValueError, match="perpetual"):
        build_engine_request(raw)


def test_embedded_authoring_schema_resolves_model_references():
    from jsonschema import Draft202012Validator

    schema = json.loads(
        (ROOT / "backtester/contracts/strategy/strategy-run.schema.json").read_text()
    )
    Draft202012Validator(schema["properties"]["simulation"]).validate(
        config()["simulation"]
    )
