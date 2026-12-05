"""Matrix transport coverage; actual finance is exercised by native acceptance."""

import copy
import json
from pathlib import Path
from types import SimpleNamespace
import pytest


def matrix_config():
    config = json.loads(
        (
            Path(__file__).parent
            / "fixtures/perpetual/strategy-run-config-binding.json"
        ).read_text()
    )
    config["platform"]["workflow_id"] = "parameter_matrix"
    config["parameter_domains"] = {
        "period": {"type": "range", "start": 20, "end": 50, "step": 30}
    }
    next(
        field for field in config["computed_fields"] if field["op"] == "indicator.sma"
    )["period"] = {"param_ref": "period"}
    return config


def test_matrix_runner_uses_one_normal_native_batch_with_config_variants(
    tmp_path, monkeypatch
):
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    config = matrix_config()
    evaluation = config["data"].pop("evaluation_window")
    request = build_engine_request(
        config,
        window={
            "history_start": evaluation["history_start"],
            "start": evaluation["score_start"],
            "end": evaluation["score_end"],
        },
    )
    observed = []

    class Reached(Exception):
        pass

    def batch(requests, manifest, **kwargs):
        observed.append((requests, kwargs))
        raise Reached

    def single(*args, **kwargs):
        raise AssertionError("matrix must use the normal native batch")

    monkeypatch.setattr(_ENGINE_SERVICE_CLIENT, "execute_engine_request_batch", batch)
    monkeypatch.setattr(_ENGINE_SERVICE_CLIENT, "execute_engine_request", single)
    bundle = SimpleNamespace(
        read_manifest=lambda: {"tables": {"execution_rows": {"row_count": 1}}},
        manifest_path=tmp_path / "manifest.json",
        validate_against_engine_request=lambda request: None,
    )

    def callback(event):
        return None

    with pytest.raises(Reached):
        UnifiedBacktestRunnerBacktester()._run_perpetual_v3(
            market_data_bundle=bundle,
            engine_request=request,
            strategy_config=config,
            export_config={
                "output_dir": str(tmp_path / "managed"),
                "rust_direct_artifacts": True,
            },
            progress_callback=callback,
        )
    requests, kwargs = observed[0]
    assert [r["workflow"]["resolved_parameters"]["period"] for r in requests] == [
        20,
        50,
    ]
    assert len({r["strategy"]["strategy_id"] for r in requests}) == 2
    assert kwargs["result_materialization"] == "summary_only"
    assert kwargs["progress_callback"] is callback


def test_publication_contexts_keep_every_batch_candidate_on_its_owned_root(tmp_path):
    from backtester.PerpetualResult_backtester import publication_contexts

    run = "parent"
    results = [
        {
            "candidate_id": f"config:parameter_matrix:n_{n}",
            "run_id": f"{run}_candidate_{i:06}",
        }
        for i, n in enumerate((20, 50))
    ]
    reports = [{"result_hash": "a" * 64}, {"result_hash": "b" * 64}]
    payload = {
        "perpetual_backtest_results": results,
        "perpetual_result_validations": reports,
        "perpetual_batch_run_id": run,
    }
    actual = publication_contexts(payload, tmp_path)
    assert len(actual) == 2
    assert [entry[2] for entry in actual] == [tmp_path / "perpetual_batch_parent"] * 2
    assert [entry[0]["candidate_id"] for entry in actual] == [
        r["candidate_id"] for r in results
    ]
    for mutation in ("missing_report", "duplicate", "child_run", "mixed"):
        bad = copy.deepcopy(payload)
        if mutation == "missing_report":
            bad["perpetual_result_validations"].pop()
        elif mutation == "duplicate":
            bad["perpetual_backtest_results"][1] = copy.deepcopy(results[0])
        elif mutation == "child_run":
            bad["perpetual_backtest_results"][1]["run_id"] = "alien"
        else:
            bad["perpetual_backtest_result"] = results[0]
        with pytest.raises(ValueError, match="perpetual_result"):
            publication_contexts(bad, tmp_path)


def test_matrix_metrics_exports_every_owned_native_table_without_recomputation(
    tmp_path, monkeypatch
):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from autorunner.MetricsRunner_autorunner import MetricsRunnerAutorunner

    run = "matrix_metrics"
    batch_root = tmp_path / ("perpetual_batch_" + run)
    reports = [{"result_hash": "a" * 64}, {"result_hash": "b" * 64}]
    results = []
    candidates = []
    for index, n in enumerate((20, 50)):
        child = run + f"_candidate_{index:06}"
        source = batch_root / ("perpetual_" + child) / "execution_equity_curve.parquet"
        source.parent.mkdir(parents=True)
        owner = f"config:parameter_matrix:period_{n}"
        pq.write_table(
            pa.Table.from_pylist(
                [{"Backtest_id": owner, "Time": "2025-01-01", "Equity_value": 1.0}]
            ),
            source,
        )
        result = {
            "run_id": child,
            "candidate_id": owner,
            "artifacts": {"execution_equity_curve": {"path": str(source)}},
            "summary": {
                "actual_fills": index,
                "performance": {"periods_per_year": 365, "risk_free_rate_annual": 0.04},
            },
        }
        results.append(result)
        candidates.append(
            {
                "strategy_id": owner,
                "table_paths": {"execution_equity_curve": str(source)},
                "run_validation": {"result_validation": reports[index]},
            }
        )
    bundle = {
        "result_hashes": [report["result_hash"] for report in reports],
        "candidates": candidates,
        "bundle_paths": {},
    }
    payload = {
        "result_type": "usdt_perpetual",
        "perpetual_backtest_results": results,
        "perpetual_result_validations": reports,
        "perpetual_batch_run_id": run,
        "validated_canonical_bundle_path": str(
            batch_root / "canonical_result_bundle.json"
        ),
    }
    monkeypatch.setattr(
        "backtester.PerpetualResult_backtester.publication_artifacts",
        lambda r, v, root: (r["candidate_id"], {}),
    )
    runner = MetricsRunnerAutorunner()
    monkeypatch.setattr(runner, "_load_validated_canonical_bundle", lambda _: bundle)
    monkeypatch.setattr(runner, "_benchmark_context", lambda _: (None, None))
    monkeypatch.setattr(
        runner, "_process_single_file", lambda **_: pytest.fail("legacy recomputation")
    )
    response = runner.run(
        payload,
        {"enable_metrics_analysis": True, "time_unit": 365, "risk_free_rate": 0.04},
    )
    assert response["success"] == 1 and len(response["tasks"]) == 1
    task = response["tasks"][0]
    combined = pq.read_table(task["output_path"])
    metadata = json.loads(Path(task["metadata_path"]).read_text())
    assert len(metadata) == 2
    import pyarrow.compute as pc

    for index, result in enumerate(results):
        native = pq.read_table(result["artifacts"]["execution_equity_curve"]["path"])
        selected = combined.filter(
            pc.equal(combined["Backtest_id"], result["candidate_id"])
        )
        assert selected.equals(native)
        assert metadata[index]["Backtest_id"] == result["candidate_id"]
        assert metadata[index]["Native_result_hash"] == reports[index]["result_hash"]


def test_matrix_canonical_stage_requires_complete_native_report_coverage(
    tmp_path, monkeypatch
):
    from app.runtime.runtime import AppRuntimeService

    runtime = AppRuntimeService(tmp_path)
    reports = [{"result_hash": "a" * 64}, {"result_hash": "b" * 64}]
    payload = {
        "result_type": "usdt_perpetual",
        "perpetual_batch_run_id": "matrix",
        "perpetual_backtest_results": [
            {
                "candidate_id": f"config:parameter_matrix:n_{i}",
                "run_id": f"matrix_candidate_{i:06}",
            }
            for i in range(2)
        ],
        "perpetual_result_validations": reports,
    }
    called = []
    monkeypatch.setattr(
        "backtester.PerpetualResult_backtester.publication_artifacts",
        lambda r, v, root: called.append((r, v, root)),
    )
    assert (
        runtime._ensure_canonical_result_bundle(
            run_id="app", backtest_results=payload, reports=reports
        )
        is None
    )
    assert len(called) == 2
    with pytest.raises(ValueError, match="coverage"):
        runtime._ensure_canonical_result_bundle(
            run_id="app", backtest_results=payload, reports=reports[:1]
        )


def test_canonical_resolver_accepts_complete_native_candidate_tables(tmp_path):
    from app.runtime.runtime import AppRuntimeService

    runtime = AppRuntimeService(tmp_path)
    snapshot = runtime.registry.build_run_paths("matrix_resolver")["snapshot_dir"]
    reports = [{"result_hash": "a" * 64}, {"result_hash": "b" * 64}]
    rows = []
    for index in range(2):
        path = snapshot / f"equity-{index}.parquet"
        path.write_bytes(b"ownership transport fixture")
        rows.append(
            {
                "strategy_id": f"candidate-{index}",
                "table_paths": {"execution_equity_curve": str(path)},
            }
        )
    canonical = snapshot / "canonical_result_bundle.json"
    payload = {
        "schema_version": "canonical_result_bundle.v1",
        "validation": {"status": "valid"},
        "result_hashes": [r["result_hash"] for r in reports],
        "bundle_paths": {},
        "candidates": rows,
    }
    canonical.write_text(json.dumps(payload))
    assert (
        runtime._resolve_authoritative_canonical_bundle(
            run_id="matrix_resolver",
            backtest_results={"exported_files": [str(canonical)]},
            reports=reports,
        )
        == canonical
    )
    rows[1]["table_paths"]["execution_equity_curve"] = str(snapshot / "missing.parquet")
    canonical.write_text(json.dumps(payload))
    with pytest.raises(ValueError):
        runtime._resolve_authoritative_canonical_bundle(
            run_id="matrix_resolver",
            backtest_results={"exported_files": [str(canonical)]},
            reports=reports,
        )


def test_public_perpetual_matrix_uses_config_window_and_native_output_capability():
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.ExecutionCapabilityPreflight_backtester import (
        preflight_execution_capability,
    )

    config = matrix_config()
    request = build_engine_request(config)
    assert request["workflow"]["run_scope"] == "matrix_batch"
    assert request["workflow"]["window"] == {
        "history_start": "2025-01-01",
        "start": "2025-01-01",
        "end": "2025-12-31",
    }
    admitted = preflight_execution_capability(
        request, candidate_count=2, requested_materialization="full"
    )
    assert admitted.output_capability_id == "perpetual_matrix_candidate_detail.v1"
    assert admitted.detail_index_contract["index_schema"] == "candidate_detail_index.v1"
    other = copy.deepcopy(config)
    other["universe"]["symbols"] = ["ETHUSDT"]
    assert (
        preflight_execution_capability(
            build_engine_request(other),
            candidate_count=2,
            requested_materialization="full",
        ).output_capability_id
        == admitted.output_capability_id
    )
    with pytest.raises(ValueError, match="conflicts"):
        build_engine_request(
            config,
            window={
                "history_start": "2025-01-01",
                "start": "2025-02-01",
                "end": "2025-12-31",
            },
        )
