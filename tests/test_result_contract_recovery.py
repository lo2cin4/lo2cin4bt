from pathlib import Path

import pandas as pd
import pytest

from app.api.metrics_contract_payload import MetricsContractPayloadService
from app.api.payloads import AppPayloadService
from app.runtime.detail_projection import _DetailProjectionMixin
from app.runtime.registry import AppRegistry
from tests.support.app_api_contract_fixtures import build_portfolio_contract_run


def test_metrics_parquet_uses_explicit_external_benchmark(tmp_path: Path) -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    source_path = tmp_path / "portfolio_equity.parquet"
    benchmark_path = tmp_path / "benchmark_close.parquet"
    pd.DataFrame(
        {
            "Time": ["2024-01-01", "2024-01-02", "2024-01-03"],
            "Session_label": ["2024-01-01", "2024-01-02", "2024-01-03"],
            "Backtest_id": ["benchmark_probe:single_backtest:fixed"] * 3,
            "Equity_value": [100.0, 120.0, 110.0],
        }
    ).to_parquet(source_path, index=False)
    pd.DataFrame(
        {
            "Time": pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"]),
            "Session_label": ["2024-01-01", "2024-01-02", "2024-01-03"],
            "QQQ": [50.0, 51.0, 52.0],
        }
    ).to_parquet(benchmark_path, index=False)

    summary = bridge.run_metrics_parquet_via_cli(
        {
            "parquet_path": str(source_path),
            "benchmark_parquet_path": str(benchmark_path),
            "benchmark_symbol": "QQQ",
            "time_unit": 252,
            "risk_free_rate": 0.0,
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

    metric = summary["metrics"][0]
    enriched = summary["enriched_rows"]
    assert metric["BAH_Total_return"] == pytest.approx(0.04)
    assert metric["BAH_Total_return"] != metric["Total_return"]
    assert [row["BAH_Equity"] for row in enriched] == pytest.approx(
        [100.0, 102.0, 104.0]
    )


def _portfolio_contract_run(
    tmp_path: Path,
) -> tuple[MetricsContractPayloadService, AppPayloadService, AppRegistry, str]:
    return build_portfolio_contract_run(tmp_path)


def test_portfolio_metrics_contract_restores_rich_top_three_payload(
    tmp_path: Path,
) -> None:
    metrics_service, _payloads, _registry, run_id = _portfolio_contract_run(tmp_path)

    payload = metrics_service.load(run_id)

    assert payload["result_type"] == "portfolio"
    assert payload["default_category"] == "top_3_sharpe"
    assert len(payload["categories"]["top_3_sharpe"]) == 3
    assert len(payload["portfolio"]["runs"]) == 6
    assert payload["portfolio"]["runs"][0]["allocation_change_rows"]
    assert payload["benchmark_series"] == {
        "series_id": "benchmark",
        "reference_id": "benchmark:yfinance:QQQ",
        "label": "QQQ buy and hold",
        "backtest_id": "benchmark",
    }


def test_parameter_matrix_uses_complete_canonical_summary(
    tmp_path: Path,
) -> None:
    metrics_service, payloads, _registry, run_id = _portfolio_contract_run(tmp_path)
    metrics_service.ensure(run_id)

    payload = payloads.build_parameter_matrix_payload(run_id, force=True)

    assert payload["result_type"] == "portfolio"
    assert len(payload["rows"]) == 6
    assert payload["matrix_summary"]["coverage"] == "all_candidates"
    assert payload["axis_values"]["window"] == [1, 2, 3, 4, 5, 6]


def test_rust_detail_contract_projects_rich_portfolio_fields() -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = bridge.run_backtest_detail_bundle_via_cli(
        {
            "run_id": "run-portfolio",
            "backtest_id": "result_contract:parameter_matrix:detail",
            "label": "Candidate A",
            "asset": "PORTFOLIO_NAV",
            "result_type": "portfolio",
            "time": ["2024-01-02", "2024-01-31", "2024-02-01", "2024-02-29"],
            "session_labels": [
                "2024-01-02",
                "2024-01-31",
                "2024-02-01",
                "2024-02-29",
            ],
            "open": [100.0, 110.0, 105.0, 120.0],
            "high": [100.0, 110.0, 105.0, 120.0],
            "low": [100.0, 110.0, 105.0, 120.0],
            "close": [100.0, 110.0, 105.0, 120.0],
            "equity": [100.0, 110.0, 105.0, 120.0],
            "benchmark_equity": [100.0, 102.0, 101.0, 106.0],
            "trade_action": [],
            "portfolio_returns": [0.0, 0.1, -0.045454545, 0.142857143],
            "turnover": [1.0, 0.0, 2.0, 0.0],
            "trade_cost": [0.1, 0.0, 0.2, 0.0],
            "gross_exposure": [1.0, 1.0, 1.0, 1.0],
            "contribution_series": {
                "SPY": [0.0, 0.1, 0.0, 0.0],
                "GLD": [0.0, 0.0, -0.045454545, 0.142857143],
            },
            "weight_series": {
                "SPY": [1.0, 1.0, 0.0, 0.0],
                "GLD": [0.0, 0.0, 1.0, 1.0],
            },
            "holding_rows": [
                {"Time": "2024-01-02", "Asset": "SPY", "Target_weight": 1.0},
                {"Time": "2024-02-01", "Asset": "GLD", "Target_weight": 1.0},
            ],
            "rebalance_rows": [
                {"Time": "2024-01-02", "Equity_value": 100.0, "Turnover": 1.0},
                {"Time": "2024-02-01", "Equity_value": 105.0, "Turnover": 2.0},
                {"Time": "2024-02-29", "Equity_value": 120.0, "Turnover": 2.0},
            ],
            "allocation_change_rows": [
                {"Time": "2024-01-02", "Asset": "SPY", "Action": "buy", "Trade_turnover": 1.0, "Allocated_cost": 0.1},
                {"Time": "2024-02-01", "Asset": "SPY", "Action": "exit", "Trade_turnover": 1.0, "Allocated_cost": 0.1},
                {"Time": "2024-02-01", "Asset": "GLD", "Action": "buy", "Trade_turnover": 1.0, "Allocated_cost": 0.1},
            ],
            "strategy_summary": {"strategy_profile_id": "multi_leg_event_portfolio"},
            "data_quality": {"status": "valid"},
            "risk_gate_rows": [],
            "risk_gate_summary": {"event_count": 0, "enabled": False},
            "ohlc_by_asset": {},
            "benchmark_label": "SPY Buy & Hold",
            "metrics_matrix": {
                "total_return": 0.2,
                "cagr": 0.2,
                "sharpe": 1.0,
                "max_drawdown": -0.045454545,
                "trade_count": 2,
                "avg_holdings": 1.0,
                "avg_gross_exposure": 1.0,
                "avg_turnover": 0.75,
                "annualized_std": 0.25,
                "sortino": 1.5,
            },
            "source_hashes": ["a" * 64],
            "artifact_source_refs": ["canonical.json"],
            "generated_at": "2026-07-12T00:00:00Z",
        },
        timeout=120,
    )

    assert payload["result_type"] == "portfolio"
    assert payload["holding_rows"][0]["asset"] == "SPY"
    assert payload["allocation_change_rows"]
    assert payload["rebalance_rows"]
    assert payload["monthly_return_rows"]
    assert payload["yearly_return_rows"]
    assert payload["drawdown_series"]
    assert payload["turnover_distribution"]
    assert payload["asset_contribution_rows"]
    assert payload["asset_contribution_summary"]
    assert payload["risk_diagnostics"]
    assert payload["closed_trade_rows"]
    assert "drawdown" in payload["drawdown_series"][0]
    assert payload["metrics_matrix"]["annualized_std"] > 0
    assert (
        payload["metrics_matrix"]["var_95"] <= payload["metrics_matrix"]["best_month"]
    )


def test_selected_candidate_projection_reuses_rust_detail_contract() -> None:
    bridge = pytest.importorskip("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    candidate_payload = {
        "result": {"result_validation": {"status": "valid"}},
        "timeline": {
            "result_tables": {
                "equity_curve": [
                    {
                        "Time": "2024-01-02",
                        "Session_label": "2024-01-02",
                        "Equity_value": 100.0,
                        "Portfolio_return": 0.0,
                        "Turnover": 1.0,
                        "Trade_cost": 0.1,
                        "Gross_exposure": 1.0,
                        "Selected_count": 1,
                        "Contribution_SPY": 0.0,
                        "Weight_SPY": 1.0,
                    },
                    {
                        "Time": "2024-01-31",
                        "Session_label": "2024-01-31",
                        "Equity_value": 110.0,
                        "Portfolio_return": 0.1,
                        "Turnover": 0.0,
                        "Trade_cost": 0.0,
                        "Gross_exposure": 1.0,
                        "Selected_count": 1,
                        "Contribution_SPY": 0.1,
                        "Weight_SPY": 1.0,
                    },
                    {
                        "Time": "2024-02-29",
                        "Session_label": "2024-02-29",
                        "Equity_value": 120.0,
                        "Portfolio_return": 0.090909091,
                        "Turnover": 0.0,
                        "Trade_cost": 0.0,
                        "Gross_exposure": 1.0,
                        "Selected_count": 1,
                        "Contribution_SPY": 0.090909091,
                        "Weight_SPY": 1.0,
                    },
                ],
                "holdings": [],
                "rebalance_audit": [],
                "rebalance_trades": [],
                "risk_gate_events": [],
            }
        },
    }

    payload = _DetailProjectionMixin.project_candidate_detail_bundle(
        run_id="run-selected",
        candidate_id="selected:parameter_matrix:spy",
        candidate_api_payload=candidate_payload,
        matrix_row={
            "total_return": 0.2,
            "cagr": 0.2,
            "sharpe": 1.0,
            "max_drawdown": 0.0,
            "trade_count": 1,
            "avg_turnover": 1 / 3,
            "avg_gross_exposure": 1.0,
        },
        strategy_summary={"strategy_profile_id": "selection_timing_portfolio"},
        source_hashes=["a" * 64],
        artifact_source_refs=["canonical.json"],
        generated_at="2026-08-30T00:00:00Z",
    )

    assert payload["schema_version"] == "backtest_detail_bundle.v3"
    assert payload["monthly_return_rows"]
    assert payload["asset_contribution_rows"][0]["asset"] == "SPY"
    assert payload["asset_contribution_summary"][
        "portfolio_total_return"
    ] == pytest.approx(0.2)
