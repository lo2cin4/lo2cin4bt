"""Independent window and buy-and-hold oracle for the annual allocation fixture."""
from decimal import Decimal
import math
import statistics

import pytest

from tests.test_canonical_pipeline_golden import _GOLDEN, _run_public_strategy
from tests.test_strategy_run_examples_runtime import _frames_for_symbols, _load_example
from metricstracker.RustMetrics_metricstracker import compute_metrics_for_frame


def test_fixed_allocation_window_and_every_nav_match_independent_oracle(tmp_path):
    case = _GOLDEN["public_strategies"]["fixed_allocation"]
    config = _load_example(case["example"])
    weights = config["allocation"]["weights"]
    frames = _frames_for_symbols(config["universe"]["symbols"], official_sessions=True)
    close = frames["close"]
    close = close.loc[(close.index >= config["data"]["start_date"]) & (close.index < config["data"]["end_date"])]
    assert len(close) == 167
    assert str(close.index[0].date()) == "2021-01-04"
    assert str(close.index[-1].date()) == "2021-08-31"
    result = _run_public_strategy(case, tmp_path)["portfolio_results"][0]
    assert result.equity_curve["Time"].astype(str).tolist() == [str(value.date()) for value in close.index]
    assert len(result.rebalance_trades) == len(weights) == 5
    assert set(result.rebalance_trades["Time"].astype(str)) == {"2021-01-04"}
    cost = config["fill_model"]["cost"]
    initial = Decimal("100")
    fee_rate = Decimal(str(cost["transaction_cost"])) + Decimal(str(cost["slippage"]))
    invested_nav = initial * (Decimal(1) - fee_rate)
    units = {symbol: invested_nav * Decimal(str(weight)) / Decimal(str(close[symbol].iloc[0])) for symbol, weight in weights.items()}
    expected = [float(sum(units[symbol] * Decimal(str(row[symbol])) for symbol in weights)) for _, row in close.iterrows()]
    assert result.equity_curve["Equity_value"].tolist() == pytest.approx(expected, rel=1e-12, abs=1e-12)
    assert result.rebalance_trades["Allocated_cost"].sum() == pytest.approx(float(initial * fee_rate), abs=1e-12)
    returns = [expected[i] / expected[i - 1] - 1 for i in range(1, len(expected))]
    total_return = expected[-1] / expected[0] - 1
    cagr = (1 + total_return) ** (252 / len(returns)) - 1
    peak = expected[0]
    drawdowns = []
    for value in expected:
        peak = max(peak, value)
        drawdowns.append(value / peak - 1)
    drawdown = min(drawdowns)
    oracle = {"Total_return": total_return, "Annualized_return (CAGR)": cagr,
              "Max_drawdown": drawdown,
              "Sharpe": (statistics.mean(returns) - 0.02 / 252) / statistics.stdev(returns) * math.sqrt(252),
              "Calmar": cagr / abs(drawdown)}
    metrics = compute_metrics_for_frame(result.equity_curve, time_unit=252, risk_free_rate=0.02, backtest_id=result.strategy_id)
    for field, value in oracle.items():
        assert metrics[field] == pytest.approx(value, rel=1e-12, abs=1e-12)
