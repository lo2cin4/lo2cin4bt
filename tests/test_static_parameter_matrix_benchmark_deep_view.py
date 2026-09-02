from __future__ import annotations

from pathlib import Path
import json

import pytest
from jsonschema import Draft202012Validator

from app.api.static_result_projections import (
    build_benchmark_projection,
    project_candidate_artifact_detail,
)
from autorunner.MetricsRunner_autorunner import MetricsRunnerAutorunner
from backtester.EngineRequest_backtester import _external_benchmark_reference_feature


ATOMIC_INGRESS_SOURCE = (
    Path(__file__).resolve().parents[1]
    / "rust"
    / "lo2cin4bt_core"
    / "src"
    / "market_data_kernel"
    / "atomic_ingress.rs"
)
PLOT_CONTRACT_PATH = (
    Path(__file__).resolve().parents[1]
    / "app"
    / "contracts"
    / "chart-payload-v1.schema.json"
)
PLOT_RUST_SOURCE = (
    Path(__file__).resolve().parents[1] / "rust" / "lo2cin4bt_core" / "src" / "plot.rs"
)


def test_same_calendar_reference_reuses_execution_session_kind() -> None:
    source = ATOMIC_INGRESS_SOURCE.read_text(encoding="utf-8")
    seal = source.split(
        "pub(crate) fn seal_market_data_bundle_v3_atomic_ingress_with_cancellation",
        1,
    )[1]

    assert "stream.calendar_id == manifest.execution_stream.calendar_id" in seal
    assert "execution_kind" in seal
    assert (
        'let proposed = ("regular".to_string(), artifact.session_windows.clone());'
        not in seal
    )


def test_plot_contract_accepts_config_benchmark_reference_identity() -> None:
    payload = {
        "schema_version": "plot_bundle.v1",
        "contract_id": "lo2cin4bt.plot_bundle.v1",
        "run_id": "run-plot-reference",
        "chart_type": "asset_curve_compare",
        "title": "Equity",
        "series": [
            {
                "series_id": "strategy",
                "label": "Strategy",
                "x": ["2024-01-01"],
                "y": [100.0],
            },
            {
                "series_id": "benchmark",
                "reference_id": "benchmark:binance:BTCUSDT",
                "label": "BTCUSDT buy and hold",
                "x": ["2024-01-01"],
                "y": [100.0],
            },
        ],
        "axes": {"x": "time", "y": "equity"},
        "legend": ["Strategy", "BTCUSDT buy and hold"],
        "source_hashes": ["a" * 64],
        "artifact_source_refs": ["canonical.json", "metrics.parquet"],
        "generated_at": "2026-08-19T00:00:00Z",
    }

    schema = json.loads(PLOT_CONTRACT_PATH.read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(payload)

    rust_source = PLOT_RUST_SOURCE.read_text(encoding="utf-8")
    assert rust_source.count("pub reference_id: Option<String>") == 2
    assert "reference_id: series.reference_id" in rust_source


@pytest.mark.parametrize(
    (
        "execution_provider",
        "execution_symbol",
        "benchmark_provider",
        "benchmark_symbol",
    ),
    [
        ("binance", "BTCUSDT", "binance", "BTCUSDT"),
        ("yfinance", "VOO", "yfinance", "SPY"),
    ],
)
def test_config_benchmark_identity_flows_through_independent_reference_to_output(
    tmp_path: Path,
    execution_provider: str,
    execution_symbol: str,
    benchmark_provider: str,
    benchmark_symbol: str,
) -> None:
    data = {
        "provider": execution_provider,
        "start_date": "2024-01-01",
        "end_date": "2024-02-01",
        "stream_binding": {"execution_stream_id": "execution"},
        "benchmark": {
            "provider": benchmark_provider,
            "symbol": benchmark_symbol,
            "label": f"{benchmark_symbol} buy and hold",
        },
    }
    reference = _external_benchmark_reference_feature(
        data,
        bar_time={
            "streams": [
                {
                    "stream_id": "execution",
                    "bar_spec": {"step": 1, "unit": "day"},
                }
            ],
            "session_model": {
                "calendar_id": "CRYPTO_24_7"
                if execution_provider == "binance"
                else "XNYS",
                "timezone": "UTC"
                if execution_provider == "binance"
                else "America/New_York",
            },
        },
        external_features=[],
    )

    assert reference is not None
    assert reference["feature_id"].startswith("benchmark_")
    assert reference["source"]["provider_id"] == benchmark_provider
    assert reference["source"]["symbol"] == benchmark_symbol

    reference_path = tmp_path / f"reference_rows_{reference['feature_id']}.parquet"
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(
        __import__("json").dumps(
            {
                "execution_stream": {
                    "symbols": [execution_symbol],
                    "provider_id": execution_provider,
                },
                "reference_streams": [reference],
                "tables": {
                    "reference_rows": {
                        reference["feature_id"]: {"path": reference_path.name}
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    resolved_path, resolved_symbol = MetricsRunnerAutorunner._benchmark_context(
        {
            "market_data_bundle_manifest": str(manifest_path),
            "benchmark_provider": benchmark_provider,
            "benchmark_symbol": benchmark_symbol,
        }
    )
    assert resolved_path == str(reference_path)
    assert resolved_symbol == benchmark_symbol

    projection = build_benchmark_projection(
        {"data": data},
        [{"series_id": "benchmark", "x": ["2024-01-02"], "y": [100.0]}],
    )
    expected_identity = f"benchmark:{benchmark_provider}:{benchmark_symbol}"
    assert projection["benchmark_series"]["reference_id"] == expected_identity
    assert projection["benchmark_status"]["reference_id"] == expected_identity


def test_configured_benchmark_is_available_only_from_independent_reference_series() -> (
    None
):
    config = {
        "data": {
            "provider": "binance",
            "benchmark": {
                "provider": "binance",
                "symbol": "BTCUSDT",
                "label": "BTCUSDT buy and hold",
            },
        }
    }
    projection = build_benchmark_projection(
        config,
        [
            {"series_id": "strategy-a", "x": ["1"], "y": [100.0]},
            {
                "series_id": "benchmark",
                "label": "Buy and Hold",
                "x": ["1"],
                "y": [101.0],
            },
        ],
    )

    assert projection["benchmark_status"]["status"] == "available"
    assert projection["benchmark_series"]["label"] == "BTCUSDT buy and hold"
    assert projection["benchmark_series"]["y"] == [101.0]


def test_configured_benchmark_missing_series_is_typed_not_silent_null() -> None:
    projection = build_benchmark_projection(
        {
            "data": {
                "provider": "binance",
                "benchmark": {"provider": "binance", "symbol": "BTCUSDT"},
            }
        },
        [{"series_id": "strategy-a", "x": ["1"], "y": [100.0]}],
    )

    assert projection["benchmark_series"] is None
    assert projection["benchmark_status"] == {
        "status": "unavailable",
        "reason_code": "benchmark_series_not_materialized",
        "message": "Configured benchmark has no independent reference series.",
        "provider": "binance",
        "symbol": "BTCUSDT",
        "label": "BTCUSDT",
    }


def test_candidate_artifact_projects_existing_rows_without_recompute() -> None:
    candidate = {
        "candidate_id": "candidate-a",
        "artifact": {"relative_path": "candidate_artifacts/a.json"},
        "result": {
            "candidate_id": "candidate-a",
            "resolved_params": {"n": "10", "m": "20"},
            "sharpe": 1.25,
            "total_return": 0.42,
            "result_validation": {"status": "valid"},
        },
        "timeline": {
            "result_tables": {
                "equity_curve": [
                    {"Time": "2024-01-01", "Equity_value": 100.0},
                    {"Time": "2024-01-02", "Equity_value": 101.0},
                ],
                "holdings": [{"Asset": "BTCUSDT", "Target_weight": 1.0}],
                "rebalance_audit": [{"Time": "2024-01-02", "Action": "buy"}],
                "rebalance_trades": [{"Time": "2024-01-02", "Trade_delta": 1.0}],
                "risk_gate_events": [],
            },
            "active_rebalances": 1,
            "average_turnover": 0.1,
        },
    }
    row = {
        "backtest_id": "candidate-a",
        "label": "candidate-a",
        "semantic_combo": {"n": "10", "m": "20"},
        "sharpe": 1.25,
        "total_return": 0.42,
    }

    projected = project_candidate_artifact_detail(
        run_id="run-a",
        candidate_id="candidate-a",
        candidate_api_payload=candidate,
        matrix_row=row,
        strategy_summary={"benchmark_label": "BTCUSDT buy and hold"},
        benchmark_series={
            "series_id": "benchmark",
            "reference_id": "benchmark:binance:BTCUSDT",
            "label": "BTCUSDT buy and hold",
            "x": ["2024-01-01", "2024-01-02"],
            "y": [100.0, 102.0],
        },
        benchmark_status={
            "status": "available",
            "reason_code": "benchmark_series_materialized",
        },
    )

    assert projected["contract_id"] == "lo2cin4bt-app-portfolio-detail-payload-v1"
    assert projected["equity_series"] == [
        {"time": "2024-01-01", "value": 100.0},
        {"time": "2024-01-02", "value": 101.0},
    ]
    assert (
        projected["holding_rows"] == candidate["timeline"]["result_tables"]["holdings"]
    )
    assert (
        projected["rebalance_rows"]
        == candidate["timeline"]["result_tables"]["rebalance_audit"]
    )
    assert (
        projected["unavailable_fields"]["monthly_return_rows"]["reason_code"]
        == "not_in_candidate_artifact"
    )
    assert projected["benchmark_series"] == [
        {"time": "2024-01-01", "value": 100.0},
        {"time": "2024-01-02", "value": 102.0},
    ]
    assert "benchmark_series" not in projected["unavailable_fields"]


def test_candidate_artifact_prefers_complete_rich_detail_without_expanding_heavy_rows() -> (
    None
):
    candidate = {
        "candidate_id": "candidate-a",
        "artifact": {"relative_path": "candidate_artifacts/a.json"},
        "result": {"result_validation": {"status": "valid"}},
        "timeline": {
            "result_tables": {
                "execution_equity_curve": [
                    {"Time": "2024-01-01", "Equity_value": 100.0},
                    {"Time": "2024-01-02", "Equity_value": 101.0},
                ]
            }
        },
    }
    rich_detail = {
        "schema_version": "backtest_detail_bundle.v3",
        "contract_id": "lo2cin4bt.backtest_detail_bundle.v3",
        "metrics_matrix": {
            "total_return": 0.2,
            "annualized_std": 0.25,
            "sortino": 1.5,
            "var_95": -0.02,
        },
        "equity_series": [
            {"time": f"2024-01-{day:02d}", "value": 100.0 + day} for day in range(1, 61)
        ],
        "monthly_return_rows": [
            {"period": "2024-01", "return": 0.1},
            {"period": "2024-02", "return": 0.09},
        ],
        "yearly_return_rows": [{"period": "2024", "return": 0.2}],
        "asset_contribution_summary": {
            "portfolio_total_return": 0.2,
            "total_asset_contribution": 0.19,
            "residual_and_compounding": 0.01,
        },
        "asset_contribution_rows": [
            {
                "asset": "BTCUSDT",
                "return_contribution": 0.19,
                "contribution_share": 1.0,
                "avg_weight": 0.8,
                "active_days": 59,
            }
        ],
        "drawdown_series": [],
        "risk_diagnostics": {},
        "turnover_distribution": [],
        "holding_rows": [{"Asset": "BTCUSDT"} for _ in range(75)],
        "rebalance_rows": [],
        "allocation_change_rows": [],
        "risk_gate_rows": [],
        "trade_rows": [],
        "closed_trade_rows": [],
        "ohlc": [{"time": "2024-01-01", "close": 100.0}],
        "source_hashes": ["a" * 64],
        "artifact_source_refs": ["canonical.json"],
    }

    projected = project_candidate_artifact_detail(
        run_id="run-a",
        candidate_id="candidate-a",
        candidate_api_payload=candidate,
        matrix_row={"backtest_id": "candidate-a", "label": "candidate-a"},
        strategy_summary={"benchmark_label": "BTCUSDT buy and hold"},
        benchmark_series=None,
        benchmark_status={"status": "not_configured"},
        rich_detail_payload=rich_detail,
    )

    assert projected["metrics_matrix"]["var_95"] == -0.02
    assert projected["asset_contribution_rows"][0]["asset"] == "BTCUSDT"
    assert projected["asset_contribution_summary"]["portfolio_total_return"] == 0.2
    assert len(projected["holding_rows"]) == 50
    assert projected["data_delivery"]["sections"]["holding_rows"]["total_rows"] == 75
    assert (
        projected["data_delivery"]["sections"]["asset_contribution_rows"][
            "initial_complete"
        ]
        is True
    )
