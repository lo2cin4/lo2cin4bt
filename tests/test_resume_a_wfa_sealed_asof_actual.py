"""Actual sealed-as-of WFA matrix integration for the A consumer boundary."""

import json
from pathlib import Path
import tempfile

import pytest

from tests.test_engine_request_rust_runtime import (
    KOSPI_SNDK_CONFIG,
    _bind_fixture_provider,
    _seal_kospi_sndk_reference_bundle,
)
from tests.test_unified_portfolio_wfa_runner import _canonical_strategy_config


@pytest.mark.parametrize("start_mode", ["cold_start", "prehistory"])
def test_resume_a_wfa_sealed_asof_two_candidates_and_oos(
    tmp_path: Path, start_mode: str
) -> None:
    runner_mod = __import__(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow",
        fromlist=["dummy"],
    )
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bundle_mod = __import__("dataloader.market_data_bundle", fromlist=["dummy"])

    config = json.loads(KOSPI_SNDK_CONFIG.read_text(encoding="utf-8"))
    # The retained raw fixture predates stock-basis/settlement evidence. Replay
    # the historical normalized-equity contract against that exact source.
    config["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    config["data"].pop("tradable_benchmark", None)
    _bind_fixture_provider(config, start_date="2024-03-01", end_date="2024-07-08")
    config["data"]["provider"] = "yfinance"
    config["platform"]["workflow_id"] = "walk_forward_analysis"
    config["data"]["external_features"][0]["source"]["window"] = {
        "start": "2024-03-01T00:00:00Z",
        "end_exclusive": "2024-07-08T00:00:00Z",
    }
    config["data"]["bar_time"]["streams"][0]["stream_id"] = "execution_1d"
    config["data"]["bar_time"]["streams"][0]["source"] = {
        "kind": "external",
        "provider_id": "yfinance",
    }
    config["data"]["stream_binding"] = {
        "execution_stream_id": "execution_1d",
        "decision_stream_id": "execution_1d",
    }
    alignment = config["data"]["external_features"][0]["alignment"]
    alignment["destination_execution_stream_id"] = "execution_1d"
    alignment["policy_version"] = "asof_available.v1"
    alignment["carry_policy"] = "bounded_by_max_age"
    alignment["session_relation"] = "latest_available_at_destination_cutoff"
    config["data"]["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1",
        "start_mode": start_mode,
    }
    config["signals"] = {
        "entry": {"field": "close", "op": "gt", "value": 100.0},
        "exit": {"field": "close", "op": "le", "value": 100.0},
    }
    config["fill_model"]["actions"] = [
        {"signal": "entry", "offset_bars": 1, "price": "open", "action": "enter"},
        {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"},
    ]
    config["parameter_domains"] = {"threshold": [100, 101]}
    config["metadata"]["strategy_id"] = "resume_a_wfa_sealed_asof_two_candidate_actual"
    strategy_config = _canonical_strategy_config(config)
    request = request_mod.build_engine_request(
        strategy_config, request_id="test:resume_a:sealed-asof", run_scope="single"
    )
    assert request["simulation"]["account"]["balance_mode"] == "normalized_equity"
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    bundle = bundle_mod.MarketDataBundleV3.open(bundle_root / "manifest.json")
    assert manifest["seal"]["content_hash"] == bundle.content_hash

    runner = runner_mod.UnifiedPortfolioWFARunner(
        market_data_bundle=bundle,
        strategy_config=strategy_config,
        wfa_config={
            "windowing": {
                "train_size": 2,
                "test_size": 1,
                "step_size": 2,
                "target_window_count": 1,
            },
            "optimizer": {"objectives": ["total_return"]},
        },
        artifact_output_dir=Path(
            tempfile.mkdtemp(prefix="resume-a-sealed-asof-", dir=str(tmp_path))
        ),
    )
    result = runner.run()

    assert result.metadata["candidate_count"] == 2
    assert result.metadata["window_count"] == 1
    assert result.metadata["train_backend_counts"] == {
        "signal_rust_engine_request_batch": 1
    }
    assert result.selected_optimum["selection_rank"].tolist() == [1]
    assert len(result.candidate_diagnostics) == 2
    assert result.window_backtests[0]["oos_result"] is not None
    assert result.window_backtests[0]["oos_result"].validation_report[
        "execution_identity"
    ]["engine_request_hash"]
