from __future__ import annotations

import copy
import inspect
import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest

from app.runtime.runtime import AppRuntimeService
from backtester.EngineRequest_backtester import canonical_candidate_id
from dataloader.market_data_bundle import MarketDataBundleV3
from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
    UnifiedPortfolioWFARunner,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
V3_EXAMPLE = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "market-data-bundle-v3.example.json"
)
V3_TABLE_FIXTURES = (
    REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1" / "tables"
)


def _copy_v3_example_bundle(tmp_path: Path) -> MarketDataBundleV3:
    bundle_root = tmp_path / "market_data_bundle_v3"
    bundle_root.mkdir()
    shutil.copy2(V3_EXAMPLE, bundle_root / "manifest.json")
    shutil.copytree(V3_TABLE_FIXTURES, bundle_root / "tables")
    bundle = MarketDataBundleV3.open(bundle_root / "manifest.json")
    assert isinstance(bundle, MarketDataBundleV3)
    return bundle


def test_wfa_window_keeps_original_sealed_v3_bundle_and_window_for_rust(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import validation_workflow.UnifiedPortfolioWFARunner_validation_workflow as runner_module

    sealed_root = tmp_path / "sealed-v3"
    sealed_root.mkdir()
    sealed_manifest = sealed_root / "manifest.json"
    sealed_manifest.write_text("{}", encoding="utf-8")
    sealed_v3 = SimpleNamespace(
        manifest_path=sealed_manifest,
        read_manifest=lambda: {
            "schema_version": "market_data_bundle.v3",
            "lineage": {"adjustment_policy": "raw"},
        },
    )
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.market_data_bundle = sealed_v3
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
        "data_requirements": {},
        "strategy": {"stream_binding": {}},
        "workflow": {
            "workflow_id": "walk_forward_analysis",
            "run_scope": "validation_train_window",
            "window": window,
        },
    }
    runner._candidate_engine_config = lambda *_args, **_kwargs: {"execution": {}}
    runner._candidate_engine_request = lambda *_args, **_kwargs: request
    runner._semantic_combo_suffix = lambda _params: "fixed"

    captured: dict[str, Any] = {}

    def capture_rust_batch(_self: Any, **kwargs: Any) -> Any:
        captured.update(kwargs)
        return ([SimpleNamespace(strategy_id=candidate_id)], [], [])

    monkeypatch.setattr(
        runner_module.UnifiedBacktestRunnerBacktester,
        "try_run_rust_matrix_batch",
        capture_rust_batch,
    )

    results = runner._run_candidates_with_rust(
        candidates=[{"candidate_id": candidate_id, "params": {}, "config": {}}],
        market_data={
            "close": pd.DataFrame(
                {"AAA": [100.0]},
                index=pd.DatetimeIndex(["2024-01-02"]),
            )
        },
        run_id_base="wfa_v3_contract_probe",
        run_scope="validation_train_window",
        evaluation_start=pd.Timestamp("2024-01-02"),
        evaluation_end=pd.Timestamp("2024-01-31"),
    )

    assert results is not None and len(results) == 1
    assert captured["market_data_bundle"] is sealed_v3
    assert captured["market_data_bundle"].manifest_path.parent == sealed_root
    assert captured["engine_request"]["workflow"]["window"] == window


def test_app_bundle_protocol_reads_v3_seal_hash_and_all_nested_table_paths(
    tmp_path: Path,
) -> None:
    bundle = _copy_v3_example_bundle(tmp_path)
    manifest = bundle.read_manifest()

    relative_paths = {
        path.relative_to(bundle.manifest_path.parent).as_posix()
        for path in bundle.artifact_paths()
    }

    assert bundle.content_hash == manifest["seal"]["content_hash"]
    assert relative_paths == {
        "tables/eligibility_mapping.parquet",
        "tables/execution_rows.parquet",
        "tables/reference_market_direction.parquet",
        "tables/session_windows_xkrx.parquet",
        "tables/session_windows_xnys.parquet",
    }
    autorunner_source = inspect.getsource(AppRuntimeService.run_autorunner_config)
    wfa_source = inspect.getsource(AppRuntimeService.run_wfa_config)
    for source in (autorunner_source, wfa_source):
        assert "market_data_bundle.content_hash" in source
        assert "market_data_bundle.artifact_paths()" in source


def _matching_v3_engine_request() -> dict[str, Any]:
    manifest = json.loads(V3_EXAMPLE.read_text(encoding="utf-8"))
    execution = manifest["execution_stream"]
    return {
        "data_requirements": {
            "bundle_schema_version": "market_data_bundle.v3",
            "symbols": list(execution["symbols"]),
            "bar_time": {
                "session_model": {
                    "calendar_id": execution["calendar_id"],
                    "timezone": execution["timezone"],
                    "session_scope": execution["session_scope"],
                },
                "price_model": {"price_basis": execution["price_basis"]},
                "streams": [
                    {
                        "stream_id": execution["stream_id"],
                        "source": {"provider_id": execution["provider_id"]},
                        "bar_spec": copy.deepcopy(execution["bar_spec"]),
                        "timestamp_semantics": copy.deepcopy(
                            execution["timestamp_semantics"]
                        ),
                    }
                ],
            },
        },
        "strategy": {"stream_binding": {"execution_stream_id": execution["stream_id"]}},
    }


@pytest.mark.parametrize(
    ("requirement_key", "requirement"),
    [
        ("benchmark", {"symbol": "^GSPC"}),
        (
            "external_features",
            [{"feature_id": "missing_reference_feature"}],
        ),
    ],
)
def test_v3_binding_rejects_missing_benchmark_or_external_feature_reference(
    requirement_key: str,
    requirement: Any,
) -> None:
    bundle = MarketDataBundleV3.open(V3_EXAMPLE)
    request = _matching_v3_engine_request()
    request["data_requirements"][requirement_key] = requirement

    with pytest.raises(ValueError):
        bundle.validate_against_engine_request(request)


def test_v3_binding_accepts_the_exact_sealed_external_feature_reference() -> None:
    bundle = MarketDataBundleV3.open(V3_EXAMPLE)
    manifest = bundle.read_manifest()
    reference = manifest["reference_streams"][0]
    request = _matching_v3_engine_request()
    feature = copy.deepcopy(reference["feature_identity"])
    feature["availability"]["display_value"] = reference["feature_id"]
    request["data_requirements"]["external_features"] = [feature]

    bundle.validate_against_engine_request(request)


def test_v3_binding_accepts_the_exact_sealed_benchmark_source() -> None:
    bundle = MarketDataBundleV3.open(V3_EXAMPLE)
    reference = bundle.read_manifest()["reference_streams"][0]
    request = _matching_v3_engine_request()
    feature = copy.deepcopy(reference["feature_identity"])
    feature["availability"]["display_value"] = reference["feature_id"]
    request["data_requirements"]["external_features"] = [feature]
    request["data_requirements"]["benchmark"] = {
        "provider": reference["source"]["provider_id"],
        "symbol": reference["source"]["symbol"],
    }

    bundle.validate_against_engine_request(request)
