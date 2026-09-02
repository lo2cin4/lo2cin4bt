from __future__ import annotations

import pandas as pd
import pytest

from metricstracker.RustMetrics_metricstracker import compute_metrics_for_frame


def _equity_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Session_label": ["2026-01-02", "2026-01-05", "2026-01-06"],
            "Equity_value": [100.0, 102.0, 101.0],
        }
    )


def test_strategy_only_metrics_do_not_publish_invented_benchmark_fields() -> None:
    metrics = compute_metrics_for_frame(
        _equity_frame(),
        time_unit=252,
        risk_free_rate=0.0,
        backtest_id="metrics_adapter_probe:single_backtest:fixed",
    )

    assert metrics["Benchmark_available"] is False
    assert "BAH_Total_return" not in metrics
    assert "Excess_return" not in metrics
    assert "Alpha" not in metrics
    assert "Beta" not in metrics
    assert metrics["Total_return"] == pytest.approx(0.01)


def test_explicit_benchmark_enables_benchmark_relative_metrics() -> None:
    metrics = compute_metrics_for_frame(
        _equity_frame(),
        time_unit=252,
        risk_free_rate=0.0,
        backtest_id="metrics_adapter_probe:single_backtest:fixed",
        benchmark_equity=[100.0, 100.5, 103.0],
    )

    assert metrics["Benchmark_available"] is True
    assert metrics["BAH_Total_return"] == pytest.approx(0.03)
    assert metrics["Excess_return"] == pytest.approx(-0.02)


def test_explicit_benchmark_must_align_with_strategy_rows() -> None:
    with pytest.raises(ValueError, match="benchmark length"):
        compute_metrics_for_frame(
            _equity_frame(),
            time_unit=252,
            risk_free_rate=0.0,
            backtest_id="metrics_adapter_probe:single_backtest:fixed",
            benchmark_equity=[100.0, 101.0],
        )
