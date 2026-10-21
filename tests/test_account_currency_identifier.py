"""Currency identifiers survive the original CONFIG compiler without relabeling."""
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from backtester.EngineRequest_backtester import build_engine_request

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("currency", ["USD", "HKD", "USDT", "USDC"])
def test_account_currency_survives_config_and_request(currency):
    raw = json.loads((ROOT / "workspace/runs/strategy-run-btcusdt-binance-spot-daily-sma-50-cross-only-20260925.json").read_text(encoding="utf-8"))
    raw["simulation"]["account"]["base_currency"] = currency
    schema = json.loads((ROOT / "backtester/contracts/strategy/strategy-run.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(raw)
    request = build_engine_request(raw)
    assert request["simulation"]["account"]["base_currency"] == currency


@pytest.mark.parametrize("currency", ["US/DT", "US DT", "", "A" * 13])
def test_account_currency_rejects_invalid_identifiers(currency):
    raw = json.loads((ROOT / "workspace/runs/strategy-run-btcusdt-binance-spot-daily-sma-50-cross-only-20260925.json").read_text(encoding="utf-8"))
    raw["simulation"]["account"]["base_currency"] = currency
    with pytest.raises(ValueError):
        build_engine_request(raw)
