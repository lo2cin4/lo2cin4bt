"""Actual bounded WFA publisher serializes chart generation through commit."""
import hashlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event, current_thread

import pandas as pd

from app.runtime.module_identity import VALIDATION_WORKFLOW_CANONICAL
from app.runtime.runtime import AppRuntimeService
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader


def test_actual_wfa_publisher_binds_each_generation(tmp_path, monkeypatch):
    runtime = AppRuntimeService(tmp_path)
    run_id = "wfa-scope"
    paths = runtime.registry.build_run_paths(run_id)
    examples = Path(__file__).resolve().parents[1] / "backtester/contracts/strategy/examples"
    wrapper = examples / "wfa-run-qqq-yfinance-daily-sma-cross-example.json"
    config_data = ConfigLoader().load_required(str(wrapper))
    runtime._write_run_snapshot(
        run_id, module=VALIDATION_WORKFLOW_CANONICAL, config_data=config_data, execution_plan_path=None,
    )
    lineage = {
        "config": runtime._lineage_config_refs(
            run_id=run_id, raw_config=config_data.frozen.wrapper.normalized(),
            dataloader_config=config_data.dataloader_config,
        ),
        "linked_artifacts": runtime._lineage_linked_artifacts(run_id=run_id, primary_artifact=None),
    }
    lineage = runtime._finalize_data_lineage_manifest_links(run_id, lineage)
    source = paths["snapshot_dir"] / VALIDATION_WORKFLOW_CANONICAL
    source.mkdir(parents=True)
    inputs = [source / "first.parquet", source / "second.parquet"]
    for value, path in enumerate(inputs, 1):
        pd.DataFrame({"window_id": [1], "oos_sharpe": [float(value)]}).to_parquet(
            path, index=False
        )
    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.run_plot_bundle_via_cli",
        lambda payload, *, timeout: {"schema_version": "plot_bundle.v1", **payload},
    )
    a_written, release_a, b_attempted, b_entered = (Event() for _ in range(4))
    original_build = runtime._build_artifact_manifest
    original_write = runtime._write_wfa_chart_payloads
    original_publish = runtime.registry.result_packages.commit_prepared
    expected, committed = {}, {}

    def build(run, artifacts):
        if artifacts[0] == inputs[1]:
            b_entered.set()
        return original_build(run, artifacts)

    def write(run, artifacts):
        rows = original_write(run, artifacts)
        data = Path(rows[0]["path"]).read_bytes()
        expected[current_thread().name] = "sha256:" + hashlib.sha256(data).hexdigest()
        if artifacts[0].name == inputs[0].name:
            a_written.set()
            assert release_a.wait(10), "parent failed to release A"
        return rows

    def publish(**kwargs):
        result = original_publish(**kwargs)
        chart = next(row for row in result["artifacts"]
                     if row["schema_version"] == "plot_bundle.v1")
        committed[current_thread().name] = chart["content_hash"]
        assert chart["content_hash"] == expected[current_thread().name]
        return result

    monkeypatch.setattr(runtime, "_build_artifact_manifest", build)
    monkeypatch.setattr(runtime, "_write_wfa_chart_payloads", write)
    monkeypatch.setattr(runtime.registry.result_packages, "commit_prepared", publish)

    def execute(index):
        if index:
            b_attempted.set()
        return runtime._publish_wfa_projection(
            run_id, [inputs[index]],
            {"results": [{"Backtest_id": "candidate_a:walk_forward_analysis:fixed"}]},
            lineage,
            config_data=config_data,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(execute, 0)
        assert a_written.wait(10)
        second = pool.submit(execute, 1)
        try:
            assert b_attempted.wait(10)
            # Parent controls release; no barrier requires both lock owners.
            assert not b_entered.wait(0.3), "B entered assembly while A awaits publish"
        finally:
            release_a.set()
        first.result(timeout=10)
        second.result(timeout=10)
    assert len(committed) == 2
    assert committed == expected
    assert len(set(committed.values())) == 2
