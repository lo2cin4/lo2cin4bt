"""Shape validation for the explicit model; Rust owns financial invariants."""
import json
from copy import deepcopy
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, ValidationError

ROOT = Path(__file__).resolve().parents[1]
VALIDATOR = Draft202012Validator(json.loads((ROOT / "backtester/contracts/runtime/perpetual-execution-spec-v2.schema.json").read_text(encoding="utf-8")))


def model():
    return {
        "schema_version": "perpetual_execution_spec.v2",
        "account": {
            "identity": dict(execution_id="run", candidate_id="candidate", account_id="account",
                strategy_id="strategy", base_currency="USDT", instrument="ANYUSDT"),
            "scales": dict(money_scale=8, price_scale=8, quantity_scale=3,
                money_increment=1, price_increment=1000, quantity_increment=1),
            "initial_wallet": 100000000000, "initial_margin_bps": 1000,
            "maintenance_margin_bps": 500, "terms_policy": "explicit-fixed-assumption.v1",
            "max_mark_age_ns": 3600000000000, "same_timestamp": "FundingBeforeFill",
            "max_events": 100000,
        },
        "cost": dict(fee=dict(fixed_fee=0, notional_bps=10), slippage=dict(bps=5), max_fills_per_order=1),
        "open_eligibility": "first_strictly_later_open",
    }


def test_explicit_cost_clock_and_arbitrary_instrument_pass_shape_validation():
    VALIDATOR.validate(model())
    exact = model()
    exact["open_eligibility"] = "exact_next_bar"
    exact["account"]["same_timestamp"] = "FillBeforeFunding"
    VALIDATOR.validate(exact)


@pytest.mark.parametrize("key", ["account", "cost", "open_eligibility"])
def test_required_model_parts_never_default_to_zero_cost_or_a_different_clock(key):
    for missing in (True, False):
        value = model()
        if missing:
            value.pop(key)
        else:
            value[key] = None
        with pytest.raises(ValidationError):
            VALIDATOR.validate(value)


@pytest.mark.parametrize("path, replacement", [
    (("schema_version",), "perpetual_execution_spec.v999"),
    (("undeclared",), True),
    (("account", "identity", "base_currency"), "USD"),
    (("account", "identity", "account_id"), "bad\nidentity"),
    (("account", "scales", "money_scale"), 10),
    (("account", "scales", "price_increment"), 0),
    (("account", "max_events"), 100001),
    (("cost", "fee", "notional_bps"), -1),
    (("cost", "slippage", "bps"), 10000),
    (("cost", "max_fills_per_order"), 0),
])
def test_unsupported_model_shapes_are_rejected(path, replacement):
    value = deepcopy(model())
    target = value
    for name in path[:-1]:
        target = target[name]
    target[path[-1]] = replacement
    with pytest.raises(ValidationError):
        VALIDATOR.validate(value)


PUBLIC_VALIDATOR = Draft202012Validator(json.loads((ROOT / 'backtester/contracts/runtime/perpetual-execution-request-v2.schema.json').read_text(encoding='utf-8')))


def public_model():
    value = model()
    value['schema_version'] = 'perpetual_execution_request.v2'
    value['capacity_policy'] = 'known_completed_volume.v1'
    value['liquidation_policy'] = 'reject_unsupported.v1'
    value['account']['initial_wallet'] = '9007199254740993'
    value['account']['max_mark_age_ns'] = str(value['account']['max_mark_age_ns'])
    for field in ('money_increment', 'price_increment', 'quantity_increment'):
        value['account']['scales'][field] = str(value['account']['scales'][field])
    value['cost']['fee']['fixed_fee'] = '0'
    return value


def test_public_model_keeps_large_integers_as_strings_and_explicit_assumptions():
    value = public_model()
    PUBLIC_VALIDATOR.validate(value)
    assert json.loads(json.dumps(value))['account']['initial_wallet'] == '9007199254740993'


@pytest.mark.parametrize('bad', [1, None, '01', '+1', '-0', '1.0', ' 1'])
@pytest.mark.parametrize('path', [
    ('account', 'initial_wallet'), ('account', 'max_mark_age_ns'),
    ('account', 'scales', 'money_increment'), ('account', 'scales', 'price_increment'),
    ('account', 'scales', 'quantity_increment'), ('cost', 'fee', 'fixed_fee'),
])
def test_public_model_rejects_lossy_or_noncanonical_financial_encoding(path, bad):
    value = public_model()
    target = value
    for field in path[:-1]:
        target = target[field]
    target[path[-1]] = bad
    with pytest.raises(ValidationError):
        PUBLIC_VALIDATOR.validate(value)


@pytest.mark.parametrize('field', ['capacity_policy', 'liquidation_policy'])
def test_public_model_does_not_default_missing_execution_assumptions(field):
    value = public_model()
    del value[field]
    with pytest.raises(ValidationError):
        PUBLIC_VALIDATOR.validate(value)
