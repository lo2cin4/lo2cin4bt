from pathlib import Path
import json
import sys

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from metricstracker.MetricsArtifactWriter_metricstracker import (
    MetricsPreflightError,
    build_metrics_parquet_request,
    export_metrics_artifacts,
)
from autorunner.MetricsRunner_autorunner import MetricsRunnerAutorunner


def _assert_metric_close(actual, expected) -> None:
    if actual is None and pd.isna(expected):
        return
    assert actual == pytest.approx(expected, rel=1e-9, abs=1e-9, nan_ok=True)


def _sample_metric_frame() -> pd.DataFrame:
    rows = []
    for backtest_id, closes in [
        ("b2:parameter_matrix:fixed", [100, 110, 105, 120]),
        ("a1:parameter_matrix:fixed", [100, 95, 98, 102]),
    ]:
        equity = [100.0]
        actions = [0.0, 1.0, 0.0, 4.0]
        trade_returns = [None, None, None, (closes[-1] / closes[1]) - 1.0]
        positions = [0.0, 1.0, 1.0, 0.0]
        for idx, close in enumerate(closes):
            if idx > 0:
                exposure = 1.0 if positions[idx - 1] != 0.0 else 0.0
                equity.append(
                    equity[-1] * (1.0 + ((close / closes[idx - 1]) - 1.0) * exposure)
                )
            rows.append(
                {
                    "Time": pd.Timestamp("2024-01-01") + pd.Timedelta(days=idx),
                    "Session_label": (
                        pd.Timestamp("2024-01-01") + pd.Timedelta(days=idx)
                    ).strftime("%Y-%m-%d"),
                    "Backtest_id": backtest_id,
                    "Equity_value": equity[idx],
                    "Close": float(close),
                    "Trade_action": actions[idx],
                    "Trade_return": trade_returns[idx],
                    "Position_size": positions[idx],
                }
            )
    return pd.DataFrame(rows)


def _daily_bar_time_contract() -> dict[str, object]:
    return {
        "schema_version": "bar_time_contract.v1",
        "contract_id": "lo2cin4bt.bar_time_contract.v1",
        "session_model": {
            "calendar_id": "XNYS",
            "timezone": "UTC",
            "session_scope": "exchange_sessions",
            "session_label_policy": "exchange_local_date",
            "non_session_bar_policy": "reject",
        },
        "timestamp_model": {"time_standard": "UTC"},
        "streams": [
            {
                "stream_id": "execution_1d",
                "role": "execution",
                "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
                "timestamp_semantics": {"availability_policy": "bar_close"},
            }
        ],
    }


def test_rust_metrics_parquet_service_matches_existing_rust_batch_path(
    tmp_path: Path,
) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = _sample_metric_frame()
    parquet_path = tmp_path / "metrics_source.parquet"
    source.to_parquet(parquet_path, index=False)

    parquet_summary = bridge.run_metrics_parquet_via_cli(
        {
            "parquet_path": str(parquet_path),
            "time_unit": 252,
            "risk_free_rate": 0.02,
            "time_contract": {
                "schema_version": "metrics_time_contract.v1",
                "event_time": "Time",
                "session_label": "Session_label",
                "available_at": "bar_close",
                "timezone": "UTC",
                "calendar": "XNYS",
                "grain": "session",
                "join_key": "session_label",
                "projection": "last_accepted_equity_per_session",
                "periods_per_year": 252,
            },
        },
        timeout=120,
    )

    assert parquet_summary["row_count"] == 2
    assert len(parquet_summary["metrics"]) == 2
    assert {row["Backtest_id"] for row in parquet_summary["metrics"]} == {
        "a1:parameter_matrix:fixed",
        "b2:parameter_matrix:fixed",
    }
    assert len(parquet_summary["enriched_rows"]) == len(source)


def test_metrics_exporter_can_export_directly_from_parquet(tmp_path: Path) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = _sample_metric_frame()
    source_dir = tmp_path / "backtester"
    source_dir.mkdir()
    parquet_path = source_dir / "sample.parquet"
    source.to_parquet(parquet_path, index=False)

    export_metrics_artifacts(
        str(parquet_path),
        time_unit=252,
        risk_free_rate=0.02,
        time_contract_source=_daily_bar_time_contract(),
    )

    out_dir = tmp_path / "metricstracker"
    metadata_path = out_dir / "sample_metadata.json"
    metrics_path = out_dir / "sample_metrics.parquet"
    assert metadata_path.exists()
    assert metrics_path.exists()

    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert {row["Backtest_id"] for row in metadata} == {
        "a1:parameter_matrix:fixed",
        "b2:parameter_matrix:fixed",
    }
    assert {row["Metrics_kernel"] for row in metadata} == {"rust_metrics_parquet_v1"}

    metrics_frame = pd.read_parquet(metrics_path)
    assert {
        "Time",
        "Session_label",
        "Equity_value",
        "BAH_Equity",
        "BAH_Return",
        "Drawdown",
        "Backtest_id",
    }.issubset(metrics_frame.columns)
    assert {row["Annualization"]["basis"] for row in metadata} == {
        "session_close_projection"
    }
    assert len(metrics_frame) == len(source)


def test_metrics_exporter_bounds_long_output_filenames(tmp_path: Path) -> None:
    # Keep the deliberately long source fixture reachable on Windows even
    # when pytest itself supplies a longer temporary parent directory.
    if sys.platform == "win32":
        tmp_path = Path("\\\\?\\" + str(tmp_path.resolve()))
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = _sample_metric_frame()
    source_dir = tmp_path / "backtester"
    source_dir.mkdir()
    long_stem = (
        "backtest_20260630_QQQ_PRICE_ma-cross_matrix_portfolio-equity_"
        "qqq_daily_sma_cross_yfinance_example_equity_curve_with_many_parameters_"
        "short_ma_20_30_40_50_long_ma_100_150_200_250_300_variant"
    )
    parquet_path = source_dir / f"{long_stem}.parquet"
    source.to_parquet(parquet_path, index=False)

    export_metrics_artifacts(
        str(parquet_path),
        time_unit=252,
        risk_free_rate=0.02,
        time_contract_source=_daily_bar_time_contract(),
    )

    out_dir = tmp_path / "metricstracker"
    metadata_files = list(out_dir.glob("*_metadata.json"))
    metrics_files = list(out_dir.glob("*_metrics.parquet"))
    assert len(metadata_files) == 1
    assert len(metrics_files) == 1
    assert len(metadata_files[0].name) <= 120
    assert len(metrics_files[0].name) <= 120
    assert long_stem not in metadata_files[0].name
    derived_path = MetricsRunnerAutorunner()._derive_output_path(str(parquet_path))
    assert Path(derived_path).name == metrics_files[0].name


def test_metrics_request_rejects_missing_time_contract() -> None:
    with pytest.raises(MetricsPreflightError, match="metrics_preflight.time_contract_missing"):
        build_metrics_parquet_request(
            "equity.parquet",
            time_unit=252,
            risk_free_rate=0.02,
            time_contract_source=None,
        )


def test_rust_metrics_execution_rejects_missing_time_contract(tmp_path: Path) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = _sample_metric_frame()
    source["Time"] = pd.to_datetime(source["Time"], utc=True).astype(str)
    parquet_path = tmp_path / "missing-contract.parquet"
    source.to_parquet(parquet_path, index=False)

    with pytest.raises(Exception, match="metrics_time_contract.v1 is required"):
        bridge.run_metrics_parquet_via_cli(
            {
                "parquet_path": str(parquet_path),
                "time_unit": 252,
                "risk_free_rate": 0.02,
            },
            timeout=120,
        )


def test_rust_metrics_parquet_rejects_incomplete_close_instead_of_using_equity(
    tmp_path: Path,
) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = _sample_metric_frame()
    source.loc[2, "Close"] = float("nan")
    parquet_path = tmp_path / "invalid-close.parquet"
    source.to_parquet(parquet_path, index=False)

    with pytest.raises(Exception, match="Close"):
        bridge.run_metrics_parquet_via_cli(
            {
                "parquet_path": str(parquet_path),
                "time_unit": 252,
                "risk_free_rate": 0.02,
                "time_contract": {
                    "schema_version": "metrics_time_contract.v1",
                    "event_time": "Time",
                    "session_label": "Session_label",
                    "available_at": "bar_close",
                    "timezone": "UTC",
                    "calendar": "XNYS",
                    "grain": "session",
                    "join_key": "session_label",
                    "projection": "last_accepted_equity_per_session",
                    "periods_per_year": 252,
                },
            },
            timeout=120,
        )


def _matrix_metric_frame(candidate_count: int = 28) -> pd.DataFrame:
    rows = []
    sessions = pd.date_range("2024-01-02", periods=3, freq="D")
    for candidate in range(candidate_count):
        equity = [100.0, 101.0 + candidate, 102.0 + candidate]
        for index, session in enumerate(sessions):
            rows.append(
                {
                    "Time": session,
                    "Session_label": session.strftime("%Y-%m-%d"),
                    "Backtest_id": f"coinbase_matrix:parameter_matrix:candidate_{candidate:02d}",
                    "Equity_value": equity[index],
                    "Close": 100.0 + index,
                    "Trade_action": 0.0,
                    "Trade_return": None,
                    "Position_size": 0.0,
                }
            )
    return pd.DataFrame(rows)


def _shifted_session_benchmark(sessions: pd.DatetimeIndex) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "event_timestamp": sessions.tz_localize("UTC")
            + pd.Timedelta(days=1, hours=21),
            "source_session_label": sessions.strftime("%Y-%m-%d"),
            "symbol": "BTC-USD",
            "value": [100.0, 101.0, 102.0],
        }
    )


def _time_contract(
    *,
    grain: str = "session",
    join_key: str = "session_label",
    projection: str = "last_accepted_equity_per_session",
    periods_per_year: int = 252,
) -> dict[str, object]:
    return {
        "schema_version": "metrics_time_contract.v1",
        "event_time": "Time",
        "session_label": "Session_label",
        "available_at": "bar_close",
        "timezone": "UTC",
        "calendar": "TEST_24_7",
        "grain": grain,
        "join_key": join_key,
        "projection": projection,
        "periods_per_year": periods_per_year,
    }


def test_rust_metrics_matrix_28_candidates_aligns_canonical_benchmark_session(
    tmp_path: Path,
) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = _matrix_metric_frame()
    benchmark = _shifted_session_benchmark(pd.date_range("2024-01-02", periods=3, freq="D"))
    source_path = tmp_path / "matrix_source.parquet"
    benchmark_path = tmp_path / "benchmark_reference.parquet"
    source.to_parquet(source_path, index=False)
    benchmark.to_parquet(benchmark_path, index=False)

    summary = bridge.run_metrics_parquet_via_cli(
        {
            "parquet_path": str(source_path),
            "benchmark_parquet_path": str(benchmark_path),
            "benchmark_symbol": "BTC-USD",
            "time_unit": 252,
            "risk_free_rate": 0.02,
            "time_contract": _time_contract(),
        },
        timeout=120,
    )

    assert summary["row_count"] == 28
    assert len(summary["metrics"]) == 28
    assert len(summary["enriched_rows"]) == len(source)


def test_rust_metrics_matrix_rejects_missing_canonical_benchmark_session(
    tmp_path: Path,
) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = _matrix_metric_frame()
    benchmark = _shifted_session_benchmark(pd.date_range("2024-01-02", periods=3, freq="D"))
    benchmark.loc[1, "source_session_label"] = None
    source_path = tmp_path / "matrix_source_missing_session.parquet"
    benchmark_path = tmp_path / "benchmark_missing_session.parquet"
    source.to_parquet(source_path, index=False)
    benchmark.to_parquet(benchmark_path, index=False)

    with pytest.raises(Exception, match="session|benchmark prices"):
        bridge.run_metrics_parquet_via_cli(
            {
                "parquet_path": str(source_path),
                "benchmark_parquet_path": str(benchmark_path),
                "benchmark_symbol": "BTC-USD",
                "time_unit": 252,
                "risk_free_rate": 0.02,
                "time_contract": _time_contract(),
            },
            timeout=120,
        )


def test_session_metrics_use_canonical_session_label_when_event_date_rolls_over(
    tmp_path: Path,
) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = pd.DataFrame(
        {
            "Time": pd.to_datetime(
                ["2026-07-01T00:00:00Z", "2026-07-01T00:01:00Z"], utc=True
            ),
            "Session_label": ["2026-06-30", "2026-06-30"],
            "Backtest_id": ["btc:single_backtest:fixed"] * 2,
            "Equity_value": [100.0, 101.0],
        }
    )
    benchmark = pd.DataFrame(
        {
            "event_timestamp": pd.to_datetime(["2026-07-01T00:01:00Z"], utc=True),
            "source_session_label": ["2026-06-30"],
            "symbol": ["BTCUSDT"],
            "value": [51.0],
        }
    )
    source_path = tmp_path / "btc_cross_date_source.parquet"
    benchmark_path = tmp_path / "btc_cross_date_benchmark.parquet"
    source.to_parquet(source_path, index=False)
    benchmark.to_parquet(benchmark_path, index=False)

    summary = bridge.run_metrics_parquet_via_cli(
        {
            "parquet_path": str(source_path),
            "benchmark_parquet_path": str(benchmark_path),
            "benchmark_symbol": "BTCUSDT",
            "time_unit": 365,
            "risk_free_rate": 0.0,
            "time_contract": _time_contract(periods_per_year=365),
        },
        timeout=120,
    )

    assert summary["annualization"]["periods_per_year"] == 365
    assert summary["metrics"][0]["BAH_Total_return"] == pytest.approx(0.0)


def test_event_grain_benchmark_cannot_be_silently_collapsed_to_daily_key(
    tmp_path: Path,
) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = pd.DataFrame(
        {
            "Time": pd.to_datetime(
                ["2026-06-30T10:00:00Z", "2026-06-30T11:00:00Z"], utc=True
            ),
            "Session_label": ["2026-06-30", "2026-06-30"],
            "Backtest_id": ["btc:single_backtest:fixed"] * 2,
            "Equity_value": [100.0, 101.0],
        }
    )
    benchmark = pd.DataFrame(
        {
            "event_timestamp": pd.to_datetime(["2026-06-30T10:00:00Z"], utc=True),
            "source_session_label": ["2026-06-30"],
            "symbol": ["BTCUSDT"],
            "value": [50.0],
        }
    )
    source_path = tmp_path / "event_source.parquet"
    benchmark_path = tmp_path / "event_benchmark.parquet"
    source.to_parquet(source_path, index=False)
    benchmark.to_parquet(benchmark_path, index=False)

    with pytest.raises(Exception, match="event|cover|benchmark"):
        bridge.run_metrics_parquet_via_cli(
            {
                "parquet_path": str(source_path),
                "benchmark_parquet_path": str(benchmark_path),
                "benchmark_symbol": "BTCUSDT",
                "time_unit": 365,
                "risk_free_rate": 0.0,
                "time_contract": _time_contract(
                    grain="event",
                    join_key="event_time",
                    projection="exact_event",
                    periods_per_year=365,
                ),
            },
            timeout=120,
        )


def test_metrics_reject_periods_per_year_that_disagrees_with_time_contract(
    tmp_path: Path,
) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = _matrix_metric_frame(candidate_count=1)
    source_path = tmp_path / "periods_source.parquet"
    source.to_parquet(source_path, index=False)

    with pytest.raises(Exception, match="periods_per_year|time contract"):
        bridge.run_metrics_parquet_via_cli(
            {
                "parquet_path": str(source_path),
                "time_unit": 252,
                "risk_free_rate": 0.0,
                "time_contract": _time_contract(periods_per_year=365),
            },
            timeout=120,
        )


def test_metrics_reject_duplicate_benchmark_session_keys(tmp_path: Path) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source = _matrix_metric_frame(candidate_count=1)
    benchmark = _shifted_session_benchmark(
        pd.date_range("2024-01-02", periods=3, freq="D")
    )
    benchmark = pd.concat([benchmark, benchmark.iloc[[0]]], ignore_index=True)
    source_path = tmp_path / "duplicate_source.parquet"
    benchmark_path = tmp_path / "duplicate_benchmark.parquet"
    source.to_parquet(source_path, index=False)
    benchmark.to_parquet(benchmark_path, index=False)

    with pytest.raises(Exception, match="duplicate|session"):
        bridge.run_metrics_parquet_via_cli(
            {
                "parquet_path": str(source_path),
                "benchmark_parquet_path": str(benchmark_path),
                "benchmark_symbol": "BTC-USD",
                "time_unit": 252,
                "risk_free_rate": 0.0,
                "time_contract": _time_contract(),
            },
            timeout=120,
        )
