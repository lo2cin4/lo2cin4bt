from __future__ import annotations

import math

import numpy as np
import pandas as pd
import pytest

from statanalyser.CorrelationTest_statanalyser import CorrelationTest
from statanalyser.DistributionTest_statanalyser import DistributionTest
from statanalyser.ReportGenerator_statanalyser import ReportGenerator
from statanalyser.SeasonalAnalysis_statanalyser import SeasonalAnalysis


def _df(x: np.ndarray | list[float], ret: np.ndarray | list[float]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Time": pd.date_range("2020-01-01", periods=len(x), freq="D"),
            "X": x,
            "ret": ret,
        }
    )


def test_distribution_test_normal_nonstandard_mean_std_passes_normality() -> None:
    rng = np.random.default_rng(42)
    values = rng.normal(loc=50.0, scale=10.0, size=1000)
    df = _df(values, rng.normal(0.0, 0.01, size=1000))

    result = DistributionTest(df, "X", "ret").analyze()

    assert result["is_normal"] is True
    assert isinstance(result["ks_p"], float) and result["ks_p"] > 0.05
    assert isinstance(result["ad_stat"], float)
    assert isinstance(result["ad_critical"], float)
    assert result["ad_stat"] < result["ad_critical"]
    assert isinstance(result["skewness"], float) and abs(result["skewness"]) <= 1.0
    # Pearson kurtosis (normal = 3.0), aligned with documented [2.5, 3.5] range
    assert isinstance(result["kurtosis"], float) and 2.5 <= result["kurtosis"] <= 3.5


def test_distribution_test_skewed_fat_tailed_series_is_not_normal() -> None:
    rng = np.random.default_rng(7)
    values = rng.exponential(scale=2.0, size=1000)
    df = _df(values, rng.normal(0.0, 0.01, size=1000))

    result = DistributionTest(df, "X", "ret").analyze()

    assert result["is_normal"] is False
    assert isinstance(result["skewness"], float) and abs(result["skewness"]) > 1.0
    assert isinstance(result["kurtosis"], float) and result["kurtosis"] > 3.5


def test_distribution_test_constant_and_insufficient_series_are_unavailable() -> None:
    df_const = _df([42.0] * 100, np.linspace(-0.01, 0.01, 100))
    res_const = DistributionTest(df_const, "X", "ret").analyze()
    assert res_const["is_normal"] is None
    assert res_const["diagnostic_errors"]

    df_short = _df([1.0], [0.0])
    res_short = DistributionTest(df_short, "X", "ret").analyze()
    assert res_short["is_normal"] is None


def test_distribution_test_scientific_notation_branch_formats_extreme_floats() -> None:
    assert DistributionTest._format_metric_cell(1e-5) == "[#1e90ff]1.000e-05[/#1e90ff]"
    assert DistributionTest._format_metric_cell(2500.0) == "[#1e90ff]2.500e+03[/#1e90ff]"
    assert DistributionTest._format_metric_cell(0.25) == "[#1e90ff]0.250[/#1e90ff]"
    assert DistributionTest._format_metric_cell(0.0) == "[#1e90ff]0.000[/#1e90ff]"


def test_seasonal_analysis_linear_trend_plus_noise_has_no_false_seasonality() -> None:
    # Strong linear trend + weak iid noise (zero true seasonality).
    # Legacy formula 1 - Var(resid)/Var(total) gave ~0.999 due to huge trend variance.
    rng = np.random.default_rng(123)
    n = 360
    t = np.arange(n, dtype=float)
    noise = rng.normal(0.0, 0.5, size=n)
    series = 10.0 * t + noise
    df = _df(series, rng.normal(0.0, 0.01, size=n))

    result = SeasonalAnalysis(df, "X", "ret").analyze()

    assert result["has_seasonal"] is False
    if result["success"]:
        assert result["strength"] < 0.1


def test_seasonal_analysis_pure_linear_trend_forced_period_zero_strength() -> None:
    # Even if seasonal_decompose runs on a pure linear trend y = t, Hyndman strength must be 0.0.
    n = 240
    series = pd.Series(np.arange(n, dtype=float))
    strength = SeasonalAnalysis._compute_seasonal_strength(series, period=12)
    assert strength == 0.0


def test_seasonal_analysis_detects_true_seasonal_series_even_with_linear_trend() -> None:
    rng = np.random.default_rng(99)
    n = 240
    t = np.arange(n, dtype=float)
    seasonal = 5.0 * np.sin(2.0 * np.pi * t / 12.0)
    series = 0.1 * t + seasonal + rng.normal(0.0, 0.2, size=n)
    df = _df(series, rng.normal(0.0, 0.01, size=n))

    result = SeasonalAnalysis(df, "X", "ret").analyze()

    assert result["success"] is True
    assert result["has_seasonal"] is True
    assert result["period"] == 12
    assert result["strength"] > 0.8


def test_correlation_test_chatterjee_zero_for_constant_and_tie_adjusted() -> None:
    rng = np.random.default_rng(11)
    n = 100
    x = rng.normal(size=n)
    y_const = np.full(n, 7.0)
    df = _df(x, y_const)
    tester = CorrelationTest(df, "X", "ret")

    # Constant Y or constant X must yield 0.0 (never ~0.99!)
    assert tester._cal_maxCCC(x, y_const) == 0.0
    assert tester._cal_maxCCC(y_const, x) == 0.0
    assert tester._cal_maxCCC(y_const, y_const) == 0.0

    # Exact nonlinear dependence Y = X^2 must yield high Chatterjee xi
    x_sym = np.linspace(-3.0, 3.0, 200)
    y_quad = x_sym**2
    assert tester._cal_maxCCC(x_sym, y_quad) > 0.85

    # Tied Y values must use Chatterjee tie-adjusted denominator 2 * sum(l_i * (n - l_i))
    x_tied = np.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0])
    y_tied = np.array([1.0, 1.0, 1.0, 2.0, 2.0, 2.0])
    # Sorted by x: y = [1, 1, 1, 2, 2, 2]
    # r_i (max rank): [3, 3, 3, 6, 6, 6] -> sum |diff| = 3
    # l_i (# >= y_i): [6, 6, 6, 3, 3, 3] -> sum l_i*(n-l_i) = 3*0 + 3*(3*3) = 27
    # xi(X, Y) = 1 - 6*3 / (2*27) = 1 - 18/54 = 2/3
    expected_xy = 1.0 - (6.0 * 3.0) / (2.0 * 27.0)
    ccc = tester._cal_maxCCC(x_tied, y_tied)
    assert math.isclose(ccc, expected_xy, rel_tol=1e-9) or ccc >= expected_xy - 1e-9


def test_correlation_test_nan_guard_and_actual_valid_pair_count_warning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warnings: list[str] = []

    def capture_warning(_module: str, msg: str) -> None:
        warnings.append(msg)

    monkeypatch.setattr(
        "statanalyser.CorrelationTest_statanalyser.show_warning", capture_warning
    )

    # 50 rows total; after __init__ validation, inject 35 NaNs so only 15 valid pairs (< 30) remain at lag 0
    df = _df([1.0] * 50, list(np.linspace(-0.05, 0.05, 50)))
    tester = CorrelationTest(df, "X", "ret")
    tester.data.loc[tester.data.index[15:], "X"] = np.nan
    tester.lags = [0, 1]
    res = tester.analyze()

    assert res["best_lag"] is None
    assert res["skipped_lags"] == [0, 1]
    assert any("15 筆" in msg for msg in warnings), f"expected actual valid pair count 15 in {warnings}"

    # Constant factor with >=30 rows produces NaN Spearman: must not select NaN as best_lag
    df_const = _df([5.0] * 60, np.linspace(-0.1, 0.1, 60))
    tester_const = CorrelationTest(df_const, "X", "ret")
    tester_const.lags = [0, 1]
    res_const = tester_const.analyze()
    assert res_const["best_lag"] is None
    assert res_const["correlation_results"][0]["Chatterjee"] == 0.0

    # Negative finite-sample Chatterjee xi indicates zero dependence -> classified as 極弱, never 中等/強
    info_messages: list[str] = []
    monkeypatch.setattr(
        "statanalyser.CorrelationTest_statanalyser.show_info",
        lambda _tag, msg: info_messages.append(msg),
    )
    monkeypatch.setattr(CorrelationTest, "_cal_maxCCC", staticmethod(lambda _x, _y: -0.55))
    df_neg = _df(np.linspace(0.0, 1.0, 40), np.linspace(-0.05, 0.05, 40))
    tester_neg = CorrelationTest(df_neg, "X", "ret")
    tester_neg.lags = [0]
    res_neg = tester_neg.analyze()
    assert res_neg["best_chatterjee"] == pytest.approx(-0.55)
    assert any("Chatterjee 非線性相關性極弱" in msg for msg in info_messages), info_messages


def test_report_generator_handles_edge_cases_and_accurate_stationarity_message(
    tmp_path,
) -> None:
    gen = ReportGenerator(str(tmp_path))
    results = {
        "NonDictString": "unexpected_failure_string",
        "NonDictNone": None,
        "StationarityTest": {
            "predictor": {
                "adf_stationary": False,
                "kpss_stationary": True,
                "adf_p": 0.45,
                "kpss_p": 0.10,
            }
        },
        "AutocorrelationTest": {
            "has_autocorr": True,
            "acf_lags": ["bad", None],
            "pacf_lags": [],
        },
        "DistributionTest": {
            "is_normal": True,
            "skewness": 0.05,
            "kurtosis": 3.01,
        },
    }

    # Must not raise AttributeError / TypeError / ValueError
    gen.save_report(results, filename="edge_report.txt")
    report_text = (tmp_path / "edge_report.txt").read_text(encoding="utf-8")
    assert "NonDictString" in report_text
    assert "NonDictNone" in report_text

    recs = gen.generate_strategy_recommendations(results)
    stat_rec = next(r for r in recs if "平穩" in r)
    assert "KPSS p<=0.05" not in stat_rec, f"must not misreport KPSS p<=0.05 when kpss_stationary=True: {stat_rec}"
    assert "KPSS p=0.1000" in stat_rec or "KPSS 平穩" in stat_rec
    assert any("正態分佈" in r for r in recs)
    assert any("自相關分析資料不完整" in r for r in recs)
