"""PHASE 6 contracts for public templates, Goldens and frontend surfaces."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pandas as pd
import pytest
from jsonschema import Draft202012Validator

from backtester.EngineRequest_backtester import build_engine_request
from app.runtime.runtime import INCLUDED_STRATEGY_EXAMPLE_FILENAMES
from backtester.StrategyRunConfig_backtester import expand_parameter_combinations
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from backtester.ops.registry import build_registry
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle


ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "backtester" / "contracts" / "strategy" / "examples"
DROP_HOLD_NAME = (
    "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json"
)
DROP_HOLD_WFA_NAME = "wfa-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-example.json"


def _json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def test_phase6_drop_hold_matrix_and_wfa_are_public_rebuildable_templates() -> None:
    schema = _json(
        ROOT / "backtester" / "contracts" / "strategy" / "strategy-run.schema.json"
    )
    example_path = EXAMPLES / DROP_HOLD_NAME
    wfa_path = EXAMPLES / DROP_HOLD_WFA_NAME
    config = _json(example_path)
    from backtester.PerpetualBenchmark_backtester import validate_declaration, primary_config
    validate_declaration(config)
    Draft202012Validator(schema).validate(primary_config(config))
    assert config["platform"]["workflow_id"] == "parameter_matrix"
    assert config["platform"]["is_default"] is False
    assert config["metadata"]["public_example"] is True
    assert config["metadata"]["example"] is True
    assert config["data"]["provider"] == "binance"
    assert config["universe"]["symbols"] == ["BTCUSDT"]
    assert expand_parameter_combinations(config["parameter_domains"]) == [
        {"entry_drop_pct": 1.0, "hold_bars": 1},
        {"entry_drop_pct": 1.0, "hold_bars": 20},
    ]
    assert "matrix_result_retention" not in config["fill_model"]

    workflow = _json(wfa_path)
    assert workflow["schema_version"] == "wfa_run"
    from validation_workflow.strategy_source import resolve_wfa_strategy_source

    source = resolve_wfa_strategy_source(wfa_path, workflow["strategy_run_path"], repo_root=ROOT)
    assert source.is_relative_to(EXAMPLES)
    selected = _json(source)
    assert selected["universe"]["symbols"] == config["universe"]["symbols"]
    assert selected["data"]["provider"] == config["data"]["provider"]
    assert "candidate_limit" not in workflow["optimizer"]
    assert workflow["platform"]["is_default"] is False
    assert DROP_HOLD_NAME in INCLUDED_STRATEGY_EXAMPLE_FILENAMES


def test_phase6_cross_market_template_is_registry_backed_and_golden_sealed() -> None:
    config = _json(
        EXAMPLES / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
    )
    registry = build_registry()
    report = registry.support_report(
        "template.cross_market_reference_signed_target",
        usage_site="ai.strategy_authoring",
    )
    assert report["supported"] is True
    assert config["data"]["external_features"][0]["alignment"]["carry_policy"] == (
        "forbidden"
    )
    assert all(
        field["evaluation_domain"]
        == {"kind": "reference_stream", "feature_id": "kospi_close"}
        for field in config["computed_fields"]
    )
    assert config["fill_model"]["actions"] == [
        {
            "signal": "position_decision",
            "offset_bars": 0,
            "price": "open",
            "action": "apply_position_decision",
        },
        {
            "signal": "position_decision",
            "offset_bars": 0,
            "price": "close",
            "action": "flatten",
        },
    ]
    golden = _json(
        ROOT
        / "tests"
        / "fixtures"
        / "golden"
        / "strategy-run-kospi-sndk-signed-target-weight-golden-v1.json"
    )
    assert golden["sealed_bundle"]["content_hash"]
    assert golden["expected_execution"]["no_action_sessions"]


@pytest.mark.golden
def test_phase6_drop_hold_unmanaged_run_preserves_all_full_candidates(
    tmp_path: Path,
) -> None:
    config = copy.deepcopy(_json(EXAMPLES / DROP_HOLD_NAME))
    config["data"]["start_date"] = "2026-06-01T00:00:00Z"
    config["data"]["end_date"] = "2026-06-02T00:00:00Z"
    config["data"].pop("benchmark", None)
    # The original retention oracle exercises the weight-based reset timer
    # and uses an execution-only bundle. The public example is now native V2.
    config["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    for key in ("tradable_benchmark", "market_type", "provider_options", "evaluation_policy"):
        config["data"].pop(key, None)
    for key in ("execution_model", "adjacent_bar_boundary", "time_in_force"):
        config["fill_model"].pop(key, None)
    config["fill_model"]["cost"] = {"transaction_cost": 0.001, "slippage": 0.0005}
    config["parameter_domains"] = {
        "entry_drop_pct": {"type": "set", "values": [2.1]},
        "hold_bars": {
            "type": "range",
            "start": 11,
            "end": 20,
            "step": 1,
            "inclusive_end": True,
        },
    }
    config["fill_model"]["matrix_result_retention"] = 1
    config["fill_model"]["rust_batch_chunk_size"] = 10
    request = build_engine_request(config)

    row_keys = pd.date_range(
        "2026-06-01T00:01:00Z",
        periods=1_440,
        freq="min",
        name="Time",
    )
    close_values = [100.0] * 1_440
    close = pd.DataFrame({"BTCUSDT": close_values}, index=row_keys)
    open_frame = close.shift(1).fillna(100.0)
    envelope = pd.concat([open_frame["BTCUSDT"], close["BTCUSDT"]], axis=1)
    frames = {
        "open": open_frame,
        "high": (envelope.max(axis=1) + 0.5).to_frame("BTCUSDT"),
        "low": (envelope.min(axis=1) - 0.5).to_frame("BTCUSDT"),
        "close": close,
        "volume": pd.DataFrame({"BTCUSDT": [1.0] * 1_440}, index=row_keys),
    }
    bundle = seal_execution_only_v3_bundle(
        market_data=frames,
        engine_request=request,
        output_root=tmp_path / "market_data_bundle",
    )

    result = UnifiedBacktestRunnerBacktester().run(
        market_data_bundle=bundle,
        engine_request=request,
    )

    summary = result["portfolio_matrix_summary"]
    assert summary["variant_count"] == 10
    assert summary["row_count"] == 10
    assert summary["retained_result_count"] == 10
    assert summary["compact_result_count"] == 0
    assert len(result["portfolio_results"]) == 10
    assert (
        result["portfolio_results"][0].validation_report["accounting_fast_path"]
        == "reset_timer_rust_engine_request_batch"
    )


def test_phase6_frontend_contract_names_intraday_and_workflow_surfaces() -> None:
    vocabulary = (ROOT / "plotter" / "web" / "src" / "uiVocabulary.ts").read_text(
        encoding="utf-8"
    )
    backtests = (
        ROOT / "plotter" / "web" / "src" / "pages" / "BacktestsPage.tsx"
    ).read_text(encoding="utf-8")
    router = (ROOT / "plotter" / "web" / "src" / "router.tsx").read_text(
        encoding="utf-8"
    )
    assert "intraday_max_drawdown" in vocabulary
    assert "entryExitMarkers" in backtests
    assert "distinct intraday events are not merged" in backtests
    assert "ParameterMatrixPage" in router
    assert "WFAPage" in router
