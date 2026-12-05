"""PHASE 4 executable contracts for the 620-candidate minute workflows."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from backtester.EngineRequest_backtester import canonical_candidate_id
from backtester.StrategyRunConfig_backtester import (
    expand_parameter_combinations,
    normalize_strategy_run_config,
)
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester


ROOT = Path(__file__).resolve().parents[1]
STRATEGY_PATH = (
    ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json"
)
CONTRACT_PATH = (
    ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "candidate-evaluation-v1.example.json"
)


def _strategy() -> dict:
    strategy = json.loads(STRATEGY_PATH.read_text(encoding="utf-8"))
    # Explicit historical domain keeps generic 620 coverage independent of default.
    strategy["parameter_domains"] = {
        "entry_drop_pct": {
            "type": "range",
            "start": 2.0,
            "end": 5.0,
            "step": 0.1,
            "inclusive_end": True,
        },
        "hold_bars": {
            "type": "range",
            "start": 1,
            "end": 20,
            "step": 1,
            "inclusive_end": True,
        },
    }
    return strategy


def _contract() -> dict:
    return json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))


@pytest.mark.golden
def test_phase4_strategy_executes_the_exact_contract_domain() -> None:
    strategy = normalize_strategy_run_config(_strategy())
    contract = _contract()

    assert (
        strategy["metadata"]["strategy_id"] == contract["identity"]["base_strategy_id"]
    )
    assert strategy["parameter_domains"] == {
        "entry_drop_pct": {
            "type": "range",
            "start": 2.0,
            "end": 5.0,
            "step": 0.1,
            "inclusive_end": True,
        },
        "hold_bars": {
            "type": "range",
            "start": 1,
            "end": 20,
            "step": 1,
            "inclusive_end": True,
        },
    }
    combinations = expand_parameter_combinations(strategy["parameter_domains"])
    assert len(combinations) == contract["expected_candidate_count"] == 620
    assert combinations[0] == {"entry_drop_pct": 2.0, "hold_bars": 1}
    assert combinations[-1] == {"entry_drop_pct": 5.0, "hold_bars": 20}
    assert strategy["computed_fields"][-1] == {
        "name": "one_bar_drop_pct",
        "op": "math.multiply",
        "source": "one_bar_return",
        "value": -100.0,
    }
    assert strategy["signals"]["entry"] == {
        "field": "one_bar_drop_pct",
        "op": "gt",
        "value": {"param_ref": "entry_drop_pct"},
    }


@pytest.mark.golden
def test_phase4_unmanaged_matrix_preserves_every_full_candidate(
    monkeypatch,
) -> None:
    strategy = normalize_strategy_run_config(_strategy())
    runner = UnifiedBacktestRunnerBacktester()
    portfolio = runner._portfolio_config_from_normalized(strategy)  # noqa: SLF001
    variants = runner._portfolio_variants_for_workflow(  # noqa: SLF001
        portfolio_config=portfolio,
        raw_config=strategy,
    )
    base_id = strategy["metadata"]["strategy_id"]
    for variant in variants:
        candidate_id = canonical_candidate_id(
            base_id,
            "parameter_matrix",
            variant["suffix"],
        )
        variant["candidate_id"] = candidate_id
        variant["config"]["strategy_id"] = candidate_id

    calls: list[tuple[str, list[str]]] = []

    def fake_rust_batch(*, result_materialization: str, **kwargs):
        chunk = list(kwargs["variants"])
        ids = [item["config"]["strategy_id"] for item in chunk]
        calls.append((result_materialization, ids))
        rows = [
            {
                "strategy_id": candidate_id,
                "backtest_id": candidate_id,
                "semantic_combo": copy.deepcopy(item["config"]["resolved_params"]),
                "sharpe": float(index),
                "final_equity": 100.0 + index,
                "total_return": index / 1000.0,
                "cagr": index / 1000.0,
                "result_materialization": result_materialization,
            }
            for index, (candidate_id, item) in enumerate(zip(ids, chunk))
        ]
        if result_materialization == "summary_only":
            return [], rows, []
        return (
            [
                SimpleNamespace(
                    strategy_id=candidate_id,
                    config=item["config"],
                )
                for candidate_id, item in zip(ids, chunk)
            ],
            rows,
            [],
        )

    monkeypatch.setattr(runner, "_try_run_portfolio_rust_batch", fake_rust_batch)
    monkeypatch.setattr(runner, "_export_portfolio_result_bundle", lambda **_: [])

    retained, exported, summary = runner._run_portfolio_variant_batch(  # noqa: SLF001
        variants=variants,
        market_data={},
        export_config={},
        run_id_base=base_id,
        cache_dir=None,
        portfolio_config=portfolio,
    )

    assert len(variants) == 620
    assert len(calls) == 1
    assert calls[0][0] == "full"
    assert len(calls[0][1]) == 620
    assert len(retained) == 620
    assert exported == []
    assert summary["variant_count"] == 620
    assert summary["row_count"] == 620
    assert summary["retained_result_count"] == 620
    assert summary["compact_result_count"] == 0
    assert all(
        row["result_materialization"] == "full" for row in summary["rows"]
    )
    assert {result.strategy_id for result in retained} == set(calls[0][1])
