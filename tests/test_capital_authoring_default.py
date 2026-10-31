import json
from pathlib import Path

from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config


def test_default_capital_and_explicit_low_capital_remain_distinct():
    path = Path("backtester/contracts/strategy/examples/strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json")
    config = json.loads(path.read_text(encoding="utf-8"))
    config["simulation"]["account"].pop("starting_balance")
    assert normalize_strategy_run_config(config)["simulation"]["account"]["starting_balance"] == 1_000_000
    config["simulation"]["account"]["starting_balance"] = 100
    assert normalize_strategy_run_config(config)["simulation"]["account"]["starting_balance"] == 100
