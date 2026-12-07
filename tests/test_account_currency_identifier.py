"""Currency identifiers survive the original CONFIG compiler without relabeling."""
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from backtester.EngineRequest_backtester import build_engine_request

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "tests/fixtures/golden/strategy-run-btcusdt-binance-1m-sma-10-20-golden.json"


def _config(currency):
    config = json.loads(CONFIG.read_text(encoding="utf-8"))
    config["simulation"] = {"account": {"balance_mode": "normalized_equity", "base_currency": currency}}
    return config


@pytest.mark.parametrize("currency", ["USD", "HKD", "USDT", "USDC"])
def test_account_currency_survives_config_and_request(currency):
    raw = _config(currency)
    schema = json.loads((ROOT / "backtester/contracts/strategy/strategy-run.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(raw)
    request = build_engine_request(raw)
    assert request["simulation"]["account"]["base_currency"] == currency


@pytest.mark.parametrize("currency", ["US/DT", "US DT", "", "A" * 13])
def test_account_currency_rejects_invalid_identifiers(currency):
    raw = _config(currency)
    with pytest.raises(ValueError, match="base_currency"):
        build_engine_request(raw)
