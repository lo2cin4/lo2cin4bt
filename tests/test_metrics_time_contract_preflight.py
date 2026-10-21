from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from metricstracker.MetricsArtifactWriter_metricstracker import (
    MetricsPreflightError,
    build_metrics_parquet_request,
    export_metrics_artifacts,
)


def _bar_time(unit: str = "minute") -> dict[str, Any]:
    return {
        "schema_version": "bar_time_contract.v1",
        "contract_id": "lo2cin4bt.bar_time_contract.v1",
        "session_model": {
            "calendar_id": "CRYPTO_24_7",
            "timezone": "UTC",
            "session_scope": "24x7",
            "session_label_policy": "utc_date",
            "non_session_bar_policy": "reject",
        },
        "timestamp_model": {"time_standard": "UTC"},
        "streams": [
            {
                "stream_id": "execution_1m",
                "role": "execution",
                "bar_spec": {"aggregation": "time", "step": 1, "unit": unit},
                "timestamp_semantics": {"availability_policy": "bar_close"},
            }
        ],
    }


@pytest.mark.parametrize(
    "profile",
    [
        "selection_timing_portfolio",
        "allocation_portfolio",
        "calendar_event_portfolio",
        "single_backtest",
    ],
)
def test_all_strategy_profiles_use_one_canonical_metrics_request_builder(profile: str) -> None:
    request = build_metrics_parquet_request(
        "/tmp/equity.parquet",
        time_unit=365,
        risk_free_rate=0.04,
        time_contract_source=_bar_time(),
        workflow_profile=profile,
    )

    assert request["time_contract"]["schema_version"] == "metrics_time_contract.v1"
    assert request["time_contract"]["grain"] == "event"
    assert request["time_contract"]["join_key"] == "event_time"
    assert request["workflow_profile"] == profile


def test_session_contract_is_passed_through_without_date_collapsing() -> None:
    request = build_metrics_parquet_request(
        "/tmp/equity.parquet",
        time_unit=252,
        risk_free_rate=0.04,
        time_contract_source=_bar_time("day"),
    )

    assert request["time_contract"] == {
        "schema_version": "metrics_time_contract.v1",
        "event_time": "Time",
        "session_label": "Session_label",
        "available_at": "bar_close",
        "timezone": "UTC",
        "calendar": "CRYPTO_24_7",
        "grain": "session",
        "join_key": "session_label",
        "projection": "last_accepted_equity_per_session",
        "periods_per_year": 252,
    }


def test_preflight_runs_before_heavy_rust_metrics_and_preserves_cause(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = pd.DataFrame(
        {
            "Time": pd.to_datetime(["2026-06-30T10:00:00Z"]),
            "Session_label": ["2026-06-30"],
            "Backtest_id": ["btc:single_backtest:fixed"],
            "Equity_value": [100.0],
            "Close": [100.0],
        }
    )
    source_path = tmp_path / "equity.parquet"
    source.to_parquet(source_path, index=False)
    calls: list[str] = []

    def fake_preflight(payload, *, timeout):
        calls.append("preflight")
        return {
            "status": "rejected",
            "error_code": "metrics_preflight.benchmark_coverage_mismatch",
            "cause": "benchmark prices do not cover every strategy timestamp",
        }

    def fake_metrics(payload, *, timeout):
        calls.append("metrics")
        raise AssertionError("heavy Rust metrics must not run after preflight rejection")

    monkeypatch.setattr(
        "metricstracker.MetricsArtifactWriter_metricstracker.run_metrics_parquet_preflight_via_cli",
        fake_preflight,
    )
    monkeypatch.setattr(
        "metricstracker.MetricsArtifactWriter_metricstracker.run_metrics_parquet_files_via_cli",
        fake_metrics,
    )

    with pytest.raises(MetricsPreflightError, match="metrics_preflight.benchmark_coverage_mismatch") as exc:
        export_metrics_artifacts(
            str(source_path),
            time_unit=365,
            risk_free_rate=0.04,
            time_contract_source=_bar_time(),
        )

    assert "benchmark prices do not cover every strategy timestamp" in str(exc.value)
    assert calls == ["preflight"]


@pytest.mark.parametrize(
    ("mutator", "error_code"),
    [
        (lambda contract: contract.update(schema_version="unknown.v1"), "schema_unknown"),
        (lambda contract: contract.update(grain="session"), "grain_mismatch"),
        (lambda contract: contract.update(periods_per_year=252), "periods_authority_conflict"),
    ],
)
def test_invalid_contract_is_rejected_before_metrics(
    tmp_path, monkeypatch: pytest.MonkeyPatch, mutator, error_code: str
) -> None:
    source = pd.DataFrame(
        {
            "Time": pd.to_datetime(["2026-06-30T10:00:00Z"]),
            "Session_label": ["2026-06-30"],
            "Backtest_id": ["btc:single_backtest:fixed"],
            "Equity_value": [100.0],
            "Close": [100.0],
        }
    )
    source_path = tmp_path / "equity.parquet"
    source.to_parquet(source_path, index=False)
    calls: list[str] = []

    def fake_preflight(payload, *, timeout):
        calls.append("preflight")
        contract = dict(payload["time_contract"])
        mutator(contract)
        return {"status": "rejected", "error_code": f"metrics_preflight.{error_code}", "cause": "invalid contract"}

    monkeypatch.setattr(
        "metricstracker.MetricsArtifactWriter_metricstracker.run_metrics_parquet_preflight_via_cli",
        fake_preflight,
    )
    monkeypatch.setattr(
        "metricstracker.MetricsArtifactWriter_metricstracker.run_metrics_parquet_files_via_cli",
        lambda *args, **kwargs: calls.append("metrics"),
    )

    with pytest.raises(MetricsPreflightError, match=f"metrics_preflight.{error_code}"):
        export_metrics_artifacts(
            str(source_path),
            time_unit=365,
            risk_free_rate=0.04,
            time_contract_source=_bar_time(),
        )
    assert calls == ["preflight"]
