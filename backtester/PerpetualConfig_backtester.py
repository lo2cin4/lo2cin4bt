"""Perpetual authoring/binding checks; Rust owns finance and route classification."""

import copy
import json
from pathlib import Path
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parent / "contracts/runtime"
CONFIG_V2_VALIDATOR = Draft202012Validator(
    json.loads((ROOT / "perpetual-execution-config-v2.schema.json").read_text())
)
REQUEST_V2_VALIDATOR = Draft202012Validator(
    json.loads((ROOT / "perpetual-execution-request-v2.schema.json").read_text())
)


def _require_v2(model, schema):
    if not isinstance(model, dict) or model.get("schema_version") != schema:
        raise ValueError(f"perpetual_config: retired or unsupported version; use {schema}")


def _shape(validator, model):
    errors = list(validator.iter_errors(model))
    if errors:
        raise ValueError("perpetual_config: " + errors[0].message)


def validate_authoring(raw):
    simulation = raw.get("simulation") or {}
    model = simulation.get("perpetual_execution_config")
    account = simulation.get("account") or {}
    data = raw.get("data") or {}
    options = data.get("provider_options") or {}
    selected = options.get("market_type") == "usdt_perpetual"
    if (
        model is None
        and not selected
        and account.get("account_type") != "usdt_perpetual"
    ):
        return False
    if model is None:
        raise ValueError(
            "perpetual_account_not_supported: explicit perpetual_execution_config required"
        )
    _require_v2(model, "perpetual_execution_config.v2")
    _shape(CONFIG_V2_VALIDATOR, model)
    # Protect required author-supplied fields before normalization can add defaults.
    for field in ("account_type", "base_currency", "balance_mode", "position_mode"):
        if field not in account:
            raise ValueError(f"perpetual_config: explicit account.{field} required")
    return True


def bind_model(config, request_id, candidate_id, currency, symbol, wallet):
    model = copy.deepcopy(config)
    _require_v2(config, "perpetual_execution_config.v2")
    model["schema_version"] = "perpetual_execution_request.v2"
    model["account"]["initial_wallet"] = wallet
    model["account"]["identity"] = dict(
        execution_id=request_id,
        candidate_id=candidate_id,
        account_id="local_simulated_perpetual",
        strategy_id=candidate_id,
        base_currency=currency,
        instrument=symbol,
    )
    _require_v2(model, "perpetual_execution_request.v2")
    _shape(REQUEST_V2_VALIDATOR, model)
    return model


def authoring_model(model):
    result = copy.deepcopy(model)
    _require_v2(model, "perpetual_execution_request.v2")
    result["schema_version"] = "perpetual_execution_config.v2"
    result["account"].pop("identity")
    result["account"].pop("initial_wallet")
    return result


def validate_request_binding(request):
    if "perpetual_execution_spec" in request["simulation"]:
        from backtester.ExecutionCapabilityPreflight_backtester import prepare_native

        prepare_native(request, compilation=True)
