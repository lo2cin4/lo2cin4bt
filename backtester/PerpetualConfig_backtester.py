"""Perpetual authoring/binding checks; Rust owns finance and route classification."""

import copy
import json
from pathlib import Path
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parent / "contracts/runtime"
CONFIG_VALIDATOR = Draft202012Validator(
    json.loads((ROOT / "perpetual-execution-config-v1.schema.json").read_text())
)
REQUEST_VALIDATOR = Draft202012Validator(
    json.loads((ROOT / "perpetual-execution-request-v1.schema.json").read_text())
)
FILL_KEYS = {"execution_model", "timing", "time_in_force", "actions"}
CONFIG_V2_VALIDATOR = Draft202012Validator(
    json.loads((ROOT / "perpetual-execution-config-v2.schema.json").read_text())
)
REQUEST_V2_VALIDATOR = Draft202012Validator(
    json.loads((ROOT / "perpetual-execution-request-v2.schema.json").read_text())
)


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
    _shape(
        CONFIG_V2_VALIDATOR
        if model.get("schema_version") == "perpetual_execution_config.v2"
        else CONFIG_VALIDATOR,
        model,
    )
    if account.get("account_type") != "usdt_perpetual" or not selected:
        raise ValueError(
            "perpetual_config: matching perpetual account and market required"
        )
    if (
        account.get("base_currency") != "USDT"
        or account.get("balance_mode") != "cash"
        or account.get("position_mode") != "netting"
    ):
        raise ValueError("perpetual_config: USDT cash-balance netting required")
    if "cash_quantity_capability" in simulation or "instrument_terms" in simulation:
        raise ValueError("perpetual_config: cash instrument model cannot be combined")
    inputs = options.get("account_inputs") or {}
    if (
        data.get("provider") != "binance"
        or inputs.get("schema_version") != "perpetual_account_inputs.v1"
        or inputs.get("mark_interval") not in ("1m", "1h")
    ):
        raise ValueError("perpetual_config: explicit supported account inputs required")
    validate_fill(raw.get("fill_model") or {})
    if (model["schema_version"] == "perpetual_execution_config.v2") != (
        (raw.get("fill_model") or {}).get("execution_model")
        == "perpetual_ioc_bar_timeline.v2"
    ):
        raise ValueError("perpetual_config: model/timing version differs")
    return True


def validate_fill(fill):
    if fill.get("execution_model") == "perpetual_ioc_bar_timeline.v2":
        if (
            set(fill) != FILL_KEYS | {"position_policy"}
            or fill.get("timing") != "timeline"
            or fill.get("time_in_force") != "ioc_market"
        ):
            raise ValueError("perpetual_config: invalid v2 timeline fields")
        policy = fill.get("position_policy") or {}
        if set(policy) != {"on_entry_signal_while_holding"} or policy[
            "on_entry_signal_while_holding"
        ] not in ("ignore_new_signal", "reset_timer"):
            raise ValueError("perpetual_config: unsupported v2 holding policy")
        actions = fill.get("actions") or []
        if (
            policy["on_entry_signal_while_holding"] == "ignore_new_signal"
            and len(actions) == 1
            and set(actions[0])
            == {"signal", "offset_bars", "price", "action", "weights"}
            and actions[0]["signal"] == "rebalance"
            and actions[0]["offset_bars"] == 0
            and actions[0]["price"] == "open"
            and actions[0]["action"] == "set_target_weights"
            and isinstance(actions[0]["weights"], dict)
            and len(actions[0]["weights"]) == 1
            and all(
                not isinstance(v, bool) and isinstance(v, (int, float)) and v == 1
                for v in actions[0]["weights"].values()
            )
        ):
            return
        if policy["on_entry_signal_while_holding"] == "ignore_new_signal":
            expected = [
                dict(signal="entry", action="enter", offset_bars=1, price="open"),
                dict(signal="exit", action="exit", offset_bars=1, price="open"),
            ]
            if actions != expected:
                raise ValueError("perpetual_config: unsupported v2 entry/exit actions")
        else:
            if (
                len(actions) != 3
                or actions[0].get("signal") != "rebalance"
                or actions[0].get("offset_bars") != 0
                or actions[0].get("price") != "open"
            ):
                raise ValueError("perpetual_config: invalid timer baseline")
            for action, phase in zip(actions[1:], ("open", "close")):
                if (
                    set(action)
                    != {"signal", "offset_bars", "price", "action", "weights"}
                    or action["signal"] != "entry"
                    or action["action"] != "set_target_weights"
                    or action["price"] != phase
                ):
                    raise ValueError("perpetual_config: unsupported timer action")
            if actions[1]["offset_bars"] != 1:
                raise ValueError("perpetual_config: timer requires next open")
        return
    if (
        set(fill) != FILL_KEYS
        or fill.get("execution_model") != "perpetual_ioc_bar_open.v1"
        or fill.get("timing") != "timeline"
        or fill.get("time_in_force") != "ioc_market"
    ):
        raise ValueError("perpetual_config: legacy or missing fill fields")
    if fill.get("actions") != [
        dict(
            signal="position_decision",
            action="apply_position_decision",
            offset_bars=1,
            price="open",
        )
    ]:
        raise ValueError("perpetual_config: unsupported position decision execution")


def bind_model(config, request_id, candidate_id, currency, symbol, wallet):
    model = copy.deepcopy(config)
    model["schema_version"] = (
        "perpetual_execution_request.v2"
        if model["schema_version"] == "perpetual_execution_config.v2"
        else "perpetual_execution_request.v1"
    )
    model["account"]["initial_wallet"] = wallet
    model["account"]["identity"] = dict(
        execution_id=request_id,
        candidate_id=candidate_id,
        account_id="local_simulated_perpetual",
        strategy_id=candidate_id,
        base_currency=currency,
        instrument=symbol,
    )
    _shape(
        REQUEST_V2_VALIDATOR
        if model.get("schema_version") == "perpetual_execution_request.v2"
        else REQUEST_VALIDATOR,
        model,
    )
    return model


def authoring_model(model):
    result = copy.deepcopy(model)
    result["schema_version"] = (
        "perpetual_execution_config.v2"
        if model["schema_version"] == "perpetual_execution_request.v2"
        else "perpetual_execution_config.v1"
    )
    result["account"].pop("identity")
    result["account"].pop("initial_wallet")
    return result


def validate_request_binding(request):
    simulation = request["simulation"]
    model = simulation.get("perpetual_execution_spec")
    if model is None:
        return
    _shape(
        REQUEST_V2_VALIDATOR
        if model.get("schema_version") == "perpetual_execution_request.v2"
        else REQUEST_VALIDATOR,
        model,
    )
    account = simulation["account"]
    identity = model["account"]["identity"]
    if (
        account.get("account_type") != "usdt_perpetual"
        or account.get("balance_mode") != "cash"
        or account.get("base_currency") != "USDT"
        or account.get("position_mode") != "netting"
    ):
        raise ValueError("perpetual_request: account differs")
    expected = dict(
        execution_id=request["request_id"],
        candidate_id=request["strategy"]["strategy_id"],
        strategy_id=request["strategy"]["strategy_id"],
        base_currency=account["base_currency"],
    )
    if any(identity.get(k) != v for k, v in expected.items()) or request[
        "data_requirements"
    ]["symbols"] != [identity["instrument"]]:
        raise ValueError("perpetual_request: owner identity differs")
    if account.get("starting_balance_atoms") != model["account"]["initial_wallet"]:
        raise ValueError("perpetual_request: exact wallet differs")
    if (
        "cash_quantity_capability" in simulation
        or "instrument_terms" in simulation
        or simulation["venue"].get("settlement_days") != 0
        or simulation["venue"].get("book_type") != "bar"
    ):
        raise ValueError("perpetual_request: incompatible financial model")
    validate_fill(simulation["fill_model"])
    if (model["schema_version"] == "perpetual_execution_request.v2") != (
        simulation["fill_model"].get("execution_model")
        == "perpetual_ioc_bar_timeline.v2"
    ):
        raise ValueError("perpetual_request: model/timing version differs")
    _unused_options = (
        request["data_requirements"]["provider_config"].get("provider_options") or {}
    )
    # Canonical provider_config flattens market selection in addition to options.
    if (
        request["data_requirements"]["provider_config"].get("market_type")
        != "usdt_perpetual"
    ):
        raise ValueError("perpetual_request: market differs")
