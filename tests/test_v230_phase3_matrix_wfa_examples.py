"""Phase 3 user-facing Matrix/WFA examples."""

from __future__ import annotations

import json
from pathlib import Path

from jsonschema import Draft202012Validator

from backtester.StrategyRunConfig_backtester import expand_parameter_combinations
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader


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


def test_btcusdt_1m_wfa_example_resolves_its_authoritative_nine_candidate_source() -> None:
    path = ROOT / "backtester/contracts/strategy/examples/wfa-run-btcusdt-binance-1m-sma-wide-matrix-example.json"
    loaded = ConfigLoader(repo_root=ROOT).load_required(str(path))
    workflow = loaded.frozen.wrapper.normalized()
    assert workflow["platform"]["workflow_id"] == "walk_forward_analysis"
    assert workflow["platform"]["is_default"] is False
    assert loaded.frozen.strategy.path == path.parent / "wfa-support/btc-1m-sma-nine-candidates.json"
    assert workflow["optimizer"]["type"] == "grid"
    assert "candidate_limit" not in workflow["optimizer"]
    assert workflow["metadata"]["strategy_id"] == "btcusdt_binance_1m_sma_wide_matrix_wfa_example"


def test_btcusdt_matrix_and_wfa_keep_their_distinct_full_grids() -> None:
    matrix = _load("strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json")
    matrix_grid = expand_parameter_combinations(matrix["parameter_domains"])
    wrapper = _load("wfa-run-btcusdt-binance-1m-sma-wide-matrix-example.json")
    wfa = _load("wfa-support/btc-1m-sma-nine-candidates.json")
    wfa_grid = expand_parameter_combinations(wfa["parameter_domains"])
    assert len(matrix_grid) == 110
    assert len(wfa_grid) == 9
    assert {entry["short_ma"] for entry in wfa_grid} == {10, 20, 30}
    assert {entry["long_ma"] for entry in wfa_grid} == {200, 250, 300}
    assert all(entry in matrix_grid for entry in wfa_grid)
    assert wrapper["strategy_run_path"] == "backtester/contracts/strategy/examples/wfa-support/btc-1m-sma-nine-candidates.json"
