"""Real shared Rust matrix output must remain usable after app publication."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from app.runtime.composition_sources import CompositionSources
from app.runtime.runtime import AppRuntimeService
from tests.support.weight_baseline_fixtures import load_weight_config, run_weight_config
from runtime_contracts.windows_path_io import is_file as io_is_file


def save_matrix(tmp_path, short_values=(5, 10)):
    runtime = AppRuntimeService(tmp_path)
    run_id = "r"
    snapshot = runtime.registry.build_run_paths(run_id)["snapshot_dir"]
    managed = snapshot / "managed_artifacts"
    config = load_weight_config("qqq_sma_cross")
    config["combo_limits"] = {"warn_combos": len(short_values), "hard_cap_combos": len(short_values)}
    config["parameter_domains"] = {
        "short_ma": {"type": "set", "values": list(short_values)},
        "long_ma": {"type": "set", "values": [max(20, max(short_values) + 1)]},
    }
    result = run_weight_config(
        config, managed, export_config={"output_dir": str(managed)},
    )
    reports = [row["result_validation"] for row in result["portfolio_matrix_summary"]["rows"]]
    before = set(managed.rglob("*.parquet"))
    bundle_path = runtime._ensure_canonical_result_bundle(
        run_id=run_id, backtest_results=result, reports=reports
    )
    artifacts = [Path(path) for path in result["exported_files"]]
    artifacts.extend((managed / "market_data_bundle").rglob("*"))
    runtime._publish_result_package(
        run_id=run_id, workflow="parameter_matrix",
        artifacts=[path for path in artifacts if io_is_file(path)],
        backtest_results=result, artifact_manifest={"artifacts": []},
    )
    return runtime, run_id, result, bundle_path, before


@pytest.fixture
def saved_matrix(tmp_path):
    return save_matrix(tmp_path)


def test_published_matrix_candidates_keep_exact_config_and_validation(saved_matrix):
    runtime, run_id, result, bundle_path, _ = saved_matrix
    body = json.loads(bundle_path.read_text(encoding="utf-8"))
    candidates = body["candidates"]
    assert len(candidates) == 2
    assert {c["config"]["resolved_params"]["short_ma"] for c in candidates} == {5, 10}
    sources = CompositionSources(runtime.registry.result_packages)
    for candidate in candidates:
        assert candidate["run_validation"]["status"] == "valid"
        descriptor = sources.describe(run_id, candidate["strategy_id"], 5000)
        assert descriptor["identity"]["candidate_id"] == candidate["strategy_id"]
        assert descriptor["identity"]["result_hash"] == candidate["run_validation"]["result_validation"]["result_hash"]
    # Configuration evidence is separate from the summary sent to result pages.
    assert all("config" not in row for row in result["portfolio_matrix_summary"]["rows"])


def test_matrix_publication_reuses_the_single_canonical_equity_file(saved_matrix):
    _, _, _, bundle_path, before = saved_matrix
    body = json.loads(bundle_path.read_text(encoding="utf-8"))
    assert Path(body["bundle_paths"]["execution_equity_curve"]) in before


def test_shared_storage_paths_do_not_repeat_the_long_run_identity(saved_matrix):
    _, _, _, _, before = saved_matrix
    files = [p for p in before if p.parent.name.endswith("_shared_parts")]
    assert files
    assert max(len(p.parent.name) + 1 + len(p.name) for p in files) <= 110


@pytest.mark.parametrize("mode", ["initial_only", "periodic"])
def test_real_matrix_publication_executes_both_composition_modes(saved_matrix, mode):
    from app.runtime.composition_service import CompositionService, JOB_SCHEMA
    from tests.test_composition_saved_pipeline import read_role

    runtime, run_id, _, bundle_path, _ = saved_matrix
    body = json.loads(bundle_path.read_text(encoding="utf-8"))
    reader = CompositionSources(runtime.registry.result_packages)
    sources = [
        {"identity": reader.describe(run_id, candidate["strategy_id"], 5000)["identity"],
         "weight_bps": 5000}
        for candidate in body["candidates"]
    ]
    job = {
        "schema_version": JOB_SCHEMA, "name": "Rust matrix composition acceptance",
        "sources": sources,
        "config": {
            "schema_version": "strategy_composition.v1", "mode": mode,
            "rebalance_schedule": "monthly" if mode == "periodic" else None,
            "rebalance_fee_bps": 10 if mode == "periodic" else 0,
            "risk_free_rate_annual": 0.04, "rolling_window": 20,
            "rolling_pairs": [[0, 1]], "valuation_mode": "unconverted_return_index",
        },
    }
    result = CompositionService(runtime.registry).run(job, lambda *_: None)
    assert result["status"] == "completed"
    curve = read_role(runtime.registry, result["run_id"], "composition_equity")
    assert len(curve) > 400
    assert curve["equity"][0].as_py() == pytest.approx(100.0)
    package = runtime.registry.result_packages.load_committed(result["run_id"])
    assert len(package["artifacts"]) == 10
    # The composer reads retained sources, without re-running either strategy.
    assert set(runtime.registry.result_packages.load_committed(run_id)["candidates"][i]["candidate_id"]
               for i in range(2)) == {s["identity"]["candidate_id"] for s in sources}
