from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest

from backtester.EngineRequest_backtester import canonical_candidate_id
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
    UnifiedPortfolioWFARunner,
)


def test_wfa_rejects_legacy_market_data_bundle_before_config_processing() -> None:
    legacy_bundle = SimpleNamespace(schema_version="market_data_bundle.v2")

    with pytest.raises(TypeError, match="sealed MarketDataBundleV3"):
        UnifiedPortfolioWFARunner(
            market_data_bundle=legacy_bundle,  # type: ignore[arg-type]
            strategy_config={},
        )


def test_wfa_rust_window_reuses_the_original_sealed_v3_bundle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sealed_root = tmp_path / "sealed-v3"
    sealed_root.mkdir()
    sealed_v3 = SimpleNamespace(manifest_path=sealed_root / "manifest.json")
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.market_data_bundle = sealed_v3
    runner.artifact_output_dir = tmp_path / "outputs"
    candidate_id = canonical_candidate_id(
        "wfa_v3_contract_probe",
        "walk_forward_analysis",
    )
    window = {
        "history_start": "2023-12-01",
        "start": "2024-01-02",
        "end": "2024-01-31",
    }
    request = {
        "workflow": {
            "workflow_id": "walk_forward_analysis",
            "run_scope": "validation_train_window",
            "window": window,
        }
    }
    runner._candidate_engine_config = lambda *_args, **_kwargs: {"execution": {}}
    runner._candidate_engine_request = lambda *_args, **_kwargs: request
    runner._semantic_combo_suffix = lambda _params: "fixed"

    captured: dict[str, Any] = {}

    def capture_rust_batch(_self: Any, **kwargs: Any) -> Any:
        captured.update(kwargs)
        return ([SimpleNamespace(strategy_id=candidate_id)], [], [])

    monkeypatch.setattr(
        UnifiedBacktestRunnerBacktester,
        "try_run_rust_matrix_batch",
        capture_rust_batch,
    )
    market_data = {
        "close": pd.DataFrame(
            {"AAA": [100.0]},
            index=pd.DatetimeIndex(["2024-01-02"]),
        )
    }

    results = runner._run_candidates_with_rust(
        candidates=[{"candidate_id": candidate_id, "params": {}, "config": {}}],
        market_data=market_data,
        run_id_base="wfa_v3_contract_probe",
        run_scope="validation_train_window",
        evaluation_start=pd.Timestamp("2024-01-02"),
        evaluation_end=pd.Timestamp("2024-01-31"),
    )

    assert results is not None and len(results) == 1
    assert captured["market_data_bundle"] is sealed_v3
    assert captured["engine_request"]["workflow"]["window"] == window
