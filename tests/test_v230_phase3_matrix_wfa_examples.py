"""Phase 3 user-facing Matrix/WFA examples."""

from __future__ import annotations

import json
from pathlib import Path

from jsonschema import Draft202012Validator


ROOT = Path(__file__).resolve().parents[1]
STRATEGY_SCHEMA = json.loads(
    (
        ROOT / "backtester" / "contracts" / "strategy" / "strategy-run.schema.json"
    ).read_text(encoding="utf-8")
)


def _load(name: str) -> dict:
    return json.loads(
        (ROOT / "backtester" / "contracts" / "strategy" / "examples" / name).read_text(
            encoding="utf-8"
        )
    )


def test_btcusdt_1m_matrix_example_freezes_requested_domains() -> None:
    config = _load("strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json")
    Draft202012Validator(STRATEGY_SCHEMA).validate(config)
    assert config["platform"]["workflow_id"] == "parameter_matrix"
    assert config["platform"]["is_default"] is False
    assert config["data"]["provider"] == "binance"
    assert config["data"]["market_type"] == "usdt_perpetual"
    assert config["simulation"]["account"]["base_currency"] == "USDT"
    assert config["universe"]["symbols"] == ["BTCUSDT"]
    assert config["data"]["bar_time"]["streams"][0]["bar_spec"] == {
        "aggregation": "time",
        "step": 1,
        "unit": "minute",
        "price_type": "last",
        "alignment": "session_open",
    }
    assert config["parameter_domains"] == {
        "short_ma": {
            "type": "range",
            "start": 10,
            "end": 100,
            "step": 10,
            "inclusive_end": True,
        },
        "long_ma": {
            "type": "range",
            "start": 200,
            "end": 300,
            "step": 10,
            "inclusive_end": True,
        },
    }
    assert config["metadata"]["strategy_id"] == "btcusdt_binance_1m_sma_wide_matrix_example"


def test_btcusdt_1m_wfa_example_reuses_same_strategy_and_is_not_default() -> None:
    workflow = _load("wfa-run-btcusdt-binance-1m-sma-wide-matrix-example.json")
    assert workflow["platform"]["workflow_id"] == "walk_forward_analysis"
    assert workflow["platform"]["is_default"] is False
    assert workflow["strategy_run_path"].endswith(
        "strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json"
    )
    assert workflow["optimizer"]["candidate_limit"] == 110
    assert workflow["metadata"]["strategy_id"] == (
        "btcusdt_binance_1m_sma_wide_matrix_wfa_example"
    )


def test_btcusdt_matrix_and_wfa_share_exactly_110_candidates() -> None:
    strategy = _load("strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json")
    domains = strategy["parameter_domains"]

    def _inclusive_range_count(domain: dict) -> int:
        start = int(domain["start"])
        end = int(domain["end"])
        step = int(domain["step"])
        assert domain["inclusive_end"] is True
        return ((end - start) // step) + 1

    candidate_count = _inclusive_range_count(
        domains["short_ma"]
    ) * _inclusive_range_count(domains["long_ma"])
    assert candidate_count == 110
    workflow = _load("wfa-run-btcusdt-binance-1m-sma-wide-matrix-example.json")
    assert workflow["optimizer"]["candidate_limit"] == candidate_count
