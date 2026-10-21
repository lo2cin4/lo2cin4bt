import copy, json
from pathlib import Path
import pytest
from backtester.StrategyRunConfig_backtester import (
    normalize_strategy_run_config,
    plan_strategy_execution,
)

PATH = (
    Path(__file__).parents[1]
    / "backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json"
)


def config(selection):
    result = json.loads(PATH.read_text(encoding="utf-8"))
    result["combo_limits"]["execution_selection"] = selection
    return result


@pytest.mark.parametrize(
    "selection",
    [
        [],
        [{"month_week": 1}],
        [{"month_week": 1, "weekday": "monday", "unknown": 1}],
        [{"month_week": True, "weekday": "monday"}],
        [{"month_week": 99, "weekday": "monday"}],
        [
            {"month_week": 1, "weekday": "monday"},
            {"month_week": 1.0, "weekday": "monday"},
        ],
    ],
)
def test_invalid_execution_selection_rejected(selection):
    with pytest.raises(ValueError):
        normalize_strategy_run_config(config(selection))


def test_selected_count_preserves_domain():
    normalized = normalize_strategy_run_config(
        config([{"month_week": 1.0, "weekday": "monday"}])
    )
    guard = plan_strategy_execution(normalized)["combo_guard"]
    assert guard["domain_count"] == 28 and guard["selected_count"] == 1
    assert guard["execution_selection"] == [{"month_week": 1, "weekday": "monday"}]
    assert normalized["platform"]["workflow_id"] == "parameter_matrix"


def test_single_workflow_rejects_selection():
    selected = config([{"month_week": 1, "weekday": "monday"}])
    selected["platform"]["workflow_id"] = "single_backtest"
    with pytest.raises(ValueError):
        normalize_strategy_run_config(selected)
