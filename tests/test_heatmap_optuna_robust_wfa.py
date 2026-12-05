from __future__ import annotations

import json
import math
from pathlib import Path

import pytest

from validation_workflow.ConfigValidator_validation_workflow import ConfigValidator
from validation_workflow.HeatmapMatrixBuilder_validation_workflow import (
    HeatmapMatrixBuilder,
)
from validation_workflow.OptunaSearchEngine_validation_workflow import (
    OptunaSearchEngine,
)
from validation_workflow.RobustSelector_validation_workflow import RobustSelector
from validation_workflow.WFAAcceptanceEvaluator_validation_workflow import (
    WFAAcceptanceEvaluator,
)


def test_wfa_validator_accepts_grid_and_rejects_unsupported_optimizer_and_gate(tmp_path) -> None:
    examples = Path(__file__).resolve().parents[1] / "backtester/contracts/strategy/examples"
    workflow = json.loads((examples / "wfa-run-qqq-yfinance-daily-sma-cross-example.json").read_bytes())
    strategy = Path(__file__).resolve().parents[1] / workflow["strategy_run_path"]
    # Keep the fixture local while retaining the authoritative strategy bytes.
    (tmp_path / "strategy.json").write_bytes(strategy.read_bytes())
    workflow["strategy_run_path"] = "strategy.json"
    config = tmp_path / "wfa.json"
    validator = ConfigValidator(repo_root=tmp_path)

    config.write_text(json.dumps(workflow), encoding="utf-8")
    assert validator.validate_config(str(config))

    workflow["optimizer"]["type"] = "optuna"
    config.write_text(json.dumps(workflow), encoding="utf-8")
    assert validator.get_validation_errors(str(config)) == [
        "unsupported unified WFA optimizer type: optuna"
    ]

    workflow["optimizer"]["type"] = "grid"
    workflow["acceptance"]["min_trade_count"] = 3
    config.write_text(json.dumps(workflow), encoding="utf-8")
    assert validator.get_validation_errors(str(config)) == [
        "unified WFA does not support acceptance gates: min_trade_count"
    ]


def test_heatmap_matrix_builder_builds_payload() -> None:
    builder = HeatmapMatrixBuilder()
    payload = builder.build_payload(
        run_id="run_1",
        param_axes=["fast_ma", "slow_ma"],
        rows=[
            {
                "backtest_id": "a",
                "label": "A",
                "semantic_combo": {"fast_ma": 10, "slow_ma": 20},
                "sharpe": 1.2,
                "total_return": 0.3,
                "max_drawdown": -0.2,
                "trade_count": 12,
                "exposure_time": 80.0,
            },
            {
                "backtest_id": "b",
                "label": "B",
                "semantic_combo": {"fast_ma": 15, "slow_ma": 20},
                "sharpe": 1.5,
                "total_return": 0.35,
                "max_drawdown": -0.18,
                "trade_count": 14,
                "exposure_time": 85.0,
            },
        ],
    )
    assert payload["contract_id"].endswith("parameter-heatmap-payload-v2")
    assert payload["default_x_axis"] == "fast_ma"
    assert payload["default_y_axis"] == "slow_ma"
    assert payload["rows"]
    assert payload["wfa_pack_previews"]["balanced"]["candidate_count"] >= 1
    assert payload["shortlist_rows"][0]["candidate_key"]

    matrix = builder.build_matrix(
        rows=payload["rows"],
        x_axis="fast_ma",
        y_axis="slow_ma",
        objective="sharpe",
    )
    assert matrix["x_values"] == [10, 15]
    assert matrix["y_values"] == [20]
    assert matrix["z"][0][0] == 1.2


def test_heatmap_preserves_unscorable_sparse_candidates() -> None:
    payload = HeatmapMatrixBuilder().build_payload(
        run_id="no-trade", param_axes=["drop", "hold"],
        rows=[{"backtest_id": f"zero-{hold}", "semantic_combo": {"drop": 2, "hold": hold},
               "sharpe": None, "total_return": 0.0, "max_drawdown": 0.0,
               "trade_count": 0} for hold in (1, 20)],
    )
    assert [row["params"] for row in payload["rows"]] == [{"drop": 2, "hold": 1}, {"drop": 2, "hold": 20}]
    for row in payload["rows"]:
        assert row["total_return"] == 0.0
        assert all(row[key] is None for key in ("sharpe", "local_plateau_score", "robust_score", "rank"))
        assert row["scoring_status"] == "unavailable"
        assert row["acceptance"] is None
    assert payload["study_summary"]["completed_trials"] == 2
    assert payload["study_summary"]["best_robust_score"] is None
    assert payload["shortlist_rows"] == payload["cluster_summary"] == []
    assert all(pack["candidate_count"] == 0 for pack in payload["wfa_pack_previews"].values())


def test_heatmap_matrix_builder_rejects_missing_parameter_coordinates() -> None:
    builder = HeatmapMatrixBuilder()

    with pytest.raises(ValueError, match="parameter coordinate"):
        builder.build_payload(
            run_id="missing_coordinate",
            param_axes=["fast_ma", "slow_ma"],
            rows=[
                {
                    "backtest_id": "missing_slow",
                    "label": "Missing slow MA",
                    "semantic_combo": {"fast_ma": 10},
                    "sharpe": 1.2,
                    "total_return": 0.3,
                    "max_drawdown": -0.2,
                    "trade_count": 12,
                    "exposure_time": 80.0,
                }
            ],
        )


def test_heatmap_shortlist_preserves_portfolio_snapshot_metrics() -> None:
    builder = HeatmapMatrixBuilder()
    payload = builder.build_payload(
        run_id="portfolio_run",
        param_axes=["lookback", "sma_period"],
        rows=[
            {
                "backtest_id": "portfolio_a",
                "label": "Portfolio A",
                "semantic_combo": {"lookback": 20, "sma_period": 60},
                "sharpe": 0.9,
                "total_return": 1.4,
                "cagr": 0.12,
                "calmar": 0.6,
                "max_drawdown": -0.2,
                "trade_count": 18,
                "rebalance_count": 18,
                "exposure_time": 0.85,
                "final_equity": 240.0,
            },
            {
                "backtest_id": "portfolio_b",
                "label": "Portfolio B",
                "semantic_combo": {"lookback": 30, "sma_period": 60},
                "sharpe": 0.8,
                "total_return": 1.1,
                "cagr": 0.1,
                "calmar": 0.5,
                "max_drawdown": -0.22,
                "trade_count": 14,
                "rebalance_count": 14,
                "exposure_time": 0.75,
                "final_equity": 210.0,
            },
        ],
    )

    first = next(
        row for row in payload["shortlist_rows"] if row["backtest_id"] == "portfolio_a"
    )
    assert first["rebalance_count"] == 18
    assert first["cagr"] == 0.12
    assert first["calmar"] == 0.6
    assert first["exposure_time"] == 0.85
    assert first["final_equity"] == 240.0


def test_heatmap_accepts_portfolio_candidates_without_trade_diagnostics() -> None:
    builder = HeatmapMatrixBuilder()
    payload = builder.build_payload(
        run_id="portfolio_without_trade_diagnostics",
        param_axes=["month_week", "weekday"],
        rows=[
            {
                "backtest_id": "calendar_a",
                "semantic_combo": {"month_week": 1, "weekday": "monday"},
                "sharpe": 0.4,
                "total_return": 0.3,
                "max_drawdown": -0.2,
                "trade_count": None,
                "exposure_time": None,
            },
            {
                "backtest_id": "calendar_b",
                "semantic_combo": {"month_week": 2, "weekday": "monday"},
                "sharpe": 0.5,
                "total_return": 0.4,
                "max_drawdown": -0.18,
                "trade_count": None,
                "exposure_time": None,
            },
        ],
    )

    assert len(payload["rows"]) == 2
    assert all(math.isfinite(row["stability_score"]) for row in payload["rows"])
    assert all(row["trade_count"] is None for row in payload["rows"])
    assert all(row["exposure_time"] is None for row in payload["rows"])


def test_acceptance_evaluator_computes_robust_score() -> None:
    evaluator = WFAAcceptanceEvaluator({"min_oos_is_ratio": 0.7})
    result = evaluator.evaluate(
        {
            "mean_is_sharpe": 1.0,
            "mean_oos_sharpe": 0.8,
            "mean_oos_calmar": 0.6,
            "oos_std": 0.1,
            "max_drawdown": -0.2,
        }
    )
    assert result.accepted is True
    assert result.robust_score is not None
    assert result.metrics["oos_is_ratio"] == 0.8


def test_acceptance_evaluator_rejects_negative_oos_even_when_ratio_is_positive() -> (
    None
):
    evaluator = WFAAcceptanceEvaluator({"min_oos_is_ratio": 0.7})
    result = evaluator.evaluate(
        {
            "mean_is_sharpe": -1.0,
            "mean_oos_sharpe": -0.8,
            "oos_std": 0.1,
            "max_drawdown": -0.2,
        }
    )
    assert result.accepted is False
    assert "oos_sharpe_not_positive" in result.reasons


def test_robust_selector_clusters_candidates() -> None:
    selector = RobustSelector(random_seed=7)
    summary = selector.cluster_candidates(
        [
            {
                "label": "A",
                "params": {"fast_ma": 10, "slow_ma": 20},
                "mean_oos_sharpe": 0.8,
                "robust_score": 1.0,
            },
            {
                "label": "B",
                "params": {"fast_ma": 11, "slow_ma": 20},
                "mean_oos_sharpe": 0.82,
                "robust_score": 1.1,
            },
            {
                "label": "C",
                "params": {"fast_ma": 40, "slow_ma": 80},
                "mean_oos_sharpe": 0.5,
                "robust_score": 0.6,
            },
        ]
    )
    assert summary["clusters"]
    assert summary["representatives"]


def test_optuna_search_engine_runs_tpe_study(tmp_path) -> None:
    engine = OptunaSearchEngine(
        {
            "mode": "single_objective",
            "sampler": "tpe",
            "multivariate": True,
            "n_trials": 8,
            "n_startup_trials": 3,
            "random_seed": 42,
            "pruner": "none",
        },
        storage_dir=tmp_path,
    )
    payload = engine.optimize(
        study_name="fixture",
        search_space=[
            {"name": "fast_ma", "type": "int", "low": 5, "high": 20},
            {"name": "risk_pct", "type": "float", "low": 0.5, "high": 2.0},
        ],
        objective_fn=lambda params, trial: (
            -abs(params["fast_ma"] - 11) - abs(params["risk_pct"] - 1.2)
        ),
    )
    assert payload["completed_trials"] >= 1
    assert "best_params" in payload


def test_cluster_categorical_encoding_repeatable_across_hash_seeds():
    import json
    import os
    import subprocess
    import sys
    code = """
import json
from validation_workflow.RobustSelector_validation_workflow import RobustSelector
rows=[{'backtest_id':str(i),'params':{'n':n,'day':d},'robust_score':float(i)} for i,(n,d) in enumerate([(1,'mon'),(2,'fri'),(None,'mon'),(4,'sun'),(float('nan'),'fri'),(6,None)])]
r=RobustSelector().cluster_candidates(rows,n_clusters=2)
print(json.dumps({'groups': sorted([sorted(x['backtest_id'] for x in c['rows']) for c in r['clusters']]), 'representatives':r['representatives']},sort_keys=True))
"""
    results = []
    for seed in ("1", "777"):
        env = dict(os.environ, PYTHONHASHSEED=seed)
        result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, check=True, timeout=90)
        results.append(json.loads(result.stdout))
    assert results[0] == results[1]
