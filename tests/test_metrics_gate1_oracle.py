from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from metricstracker.MetricsArtifactWriter_metricstracker import (
    build_metrics_parquet_request,
)


def _bar_time_contract(
    *,
    unit: str,
    calendar: str,
    timezone: str,
    session_scope: str,
    session_label_policy: str,
    availability_policy: str,
) -> dict[str, object]:
    return {
        "schema_version": "bar_time_contract.v1",
        "contract_id": "lo2cin4bt.bar_time_contract.v1",
        "session_model": {
            "calendar_id": calendar,
            "timezone": timezone,
            "session_scope": session_scope,
            "session_label_policy": session_label_policy,
            "non_session_bar_policy": "reject",
        },
        "timestamp_model": {"time_standard": timezone},
        "streams": [
            {
                "stream_id": f"execution_1{unit[0]}",
                "role": "execution",
                "bar_spec": {"aggregation": "time", "step": 1, "unit": unit},
                "timestamp_semantics": {"availability_policy": availability_policy},
            }
        ],
    }


def _btc_43200_fixture() -> tuple[pd.DataFrame, pd.DataFrame, dict[str, object]]:
    times = pd.date_range(
        "2026-06-01T23:59:00Z", periods=43_200, freq="min", tz="UTC"
    )
    session_labels = (times - pd.Timedelta(minutes=1)).strftime("%Y-%m-%d")
    index = range(len(times))
    source = pd.DataFrame(
        {
            "Time": times,
            "Session_label": session_labels,
            "Available_at": times + pd.Timedelta(minutes=1),
            "Backtest_id": ["btc:single_backtest:fixed"] * len(times),
            "Equity_value": [100.0 + 0.0005 * position for position in index],
            "Close": [200.0 + 0.002 * position for position in index],
        }
    )
    benchmark = pd.DataFrame(
        {
            "event_timestamp": times,
            "source_session_label": session_labels,
            "symbol": ["BTCUSDT"] * len(times),
            "value": [300.0 + 0.003 * position for position in index],
        }
    )
    contract = _bar_time_contract(
        unit="minute",
        calendar="CRYPTO_24_7",
        timezone="UTC",
        session_scope="24x7",
        session_label_policy="utc_date",
        availability_policy="bar_close",
    )
    return source, benchmark, contract


def test_btc_43200_minute_oracle_preserves_event_benchmark_and_session_projection(
    tmp_path: Path,
) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source, benchmark, contract = _btc_43200_fixture()
    source_path = tmp_path / "btc_43200_source.parquet"
    benchmark_path = tmp_path / "btc_43200_benchmark.parquet"
    source.to_parquet(source_path, index=False)
    benchmark.to_parquet(benchmark_path, index=False)
    request = build_metrics_parquet_request(
        str(source_path),
        time_unit=365,
        risk_free_rate=0.0,
        time_contract_source=contract,
        benchmark_parquet_path=str(benchmark_path),
        benchmark_symbol="BTCUSDT",
        workflow_profile="single_backtest",
    )

    preflight = bridge.run_metrics_parquet_preflight_via_cli(request, timeout=180)
    assert preflight["status"] == "compatible"
    assert preflight["source_rows"] == 43_200
    assert preflight["benchmark_rows"] == 43_200
    assert preflight["grain"] == "event"
    assert preflight["join_key"] == "event_time"
    assert preflight["time_contract"]["periods_per_year"] == 365

    summary = bridge.run_metrics_parquet_via_cli(request, timeout=240)
    assert summary["row_count"] == 1
    assert len(summary["enriched_rows"]) == 43_200
    assert summary["annualization"] == {
        "schema_version": "metrics_annualization.v1",
        "basis": "session_close_projection",
        "projection_policy": "last_accepted_equity_per_session",
        "periods_per_year": 365,
        "risk_free_rate_annual": 0.0,
    }

    metric = summary["metrics"][0]
    assert metric["Projected_session_count"] == source["Session_label"].nunique()
    assert metric["Projected_return_interval_count"] == (
        source["Session_label"].nunique() - 1
    )
    session_close_indices = source.groupby("Session_label", sort=False).tail(1).index
    first_session_close = session_close_indices[0]
    last_session_close = session_close_indices[-1]
    expected_bah_return = (
        benchmark["value"].iloc[last_session_close]
        / benchmark["value"].iloc[first_session_close]
        - 1.0
    )
    assert metric["BAH_Total_return"] == pytest.approx(expected_bah_return)

    enriched = pd.DataFrame(summary["enriched_rows"])
    same_session = enriched.loc[source["Session_label"] == "2026-06-15", "BAH_Equity"]
    assert same_session.nunique() == 1_440

    # The old date-only join would silently keep one point per UTC date.  It
    # therefore cannot reproduce the exact 1m benchmark series or final value.
    old_date_first = benchmark.assign(
        utc_date=benchmark["event_timestamp"].dt.strftime("%Y-%m-%d")
    ).groupby("utc_date", sort=True)["value"].first()
    old_date_bah_return = old_date_first.iloc[-1] / old_date_first.iloc[0] - 1.0
    assert old_date_first.loc["2026-06-15"] != benchmark.loc[
        benchmark["event_timestamp"].dt.strftime("%Y-%m-%d") == "2026-06-15", "value"
    ].iloc[-1]
    assert abs(old_date_bah_return - expected_bah_return) > 1e-6


def test_dst_session_contract_preserves_timezone_and_availability_metadata(
    tmp_path: Path,
) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source_times = pd.to_datetime(
        [
            "2026-03-06T21:00:00Z",
            "2026-03-09T20:00:00Z",
            "2026-03-10T20:00:00Z",
        ],
        utc=True,
    )
    session_labels = ["2026-03-06", "2026-03-09", "2026-03-10"]
    source = pd.DataFrame(
        {
            "Time": source_times,
            "Session_label": session_labels,
            "Backtest_id": ["dst:single_backtest:fixed"] * 3,
            "Equity_value": [100.0, 110.0, 120.0],
            "Close": [100.0, 110.0, 120.0],
        }
    )
    benchmark = pd.DataFrame(
        {
            "event_timestamp": source_times,
            "source_session_label": session_labels,
            "symbol": ["SPY"] * 3,
            "value": [100.0, 110.0, 120.0],
        }
    )
    contract = _bar_time_contract(
        unit="day",
        calendar="XNYS",
        timezone="America/New_York",
        session_scope="exchange_sessions",
        session_label_policy="exchange_local_date",
        availability_policy="bar_close_plus_1m",
    )
    source_path = tmp_path / "dst_source.parquet"
    benchmark_path = tmp_path / "dst_benchmark.parquet"
    source.to_parquet(source_path, index=False)
    benchmark.to_parquet(benchmark_path, index=False)
    request = build_metrics_parquet_request(
        str(source_path),
        time_unit=252,
        risk_free_rate=0.0,
        time_contract_source=contract,
        benchmark_parquet_path=str(benchmark_path),
        benchmark_symbol="SPY",
    )

    assert request["time_contract"]["timezone"] == "America/New_York"
    assert request["time_contract"]["available_at"] == "bar_close_plus_1m"
    assert request["time_contract"]["grain"] == "session"
    preflight = bridge.run_metrics_parquet_preflight_via_cli(request, timeout=120)
    assert preflight["status"] == "compatible"
    summary = bridge.run_metrics_parquet_via_cli(request, timeout=120)
    assert summary["annualization"]["periods_per_year"] == 252
    assert summary["metrics"][0]["Projected_session_count"] == 3
    assert summary["metrics"][0]["BAH_Total_return"] == pytest.approx(0.2)
