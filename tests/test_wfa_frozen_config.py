"""Regression coverage for one-read WFA admission and publication."""
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory, gettempdir
from types import SimpleNamespace

import pandas as pd
import pytest

from app.runtime import run_orchestration
from app.api.service import AppAPIService
from app.runtime.runtime import AppRuntimeService
from runtime_contracts.windows_path_io import io_path
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader, config_bytes
from validation_workflow.ConfigValidator_validation_workflow import ConfigValidator


EXAMPLES = Path(__file__).resolve().parents[1] / "backtester/contracts/strategy/examples"


def seed_custom_wfa(root):
    runtime = AppRuntimeService(root)
    root = runtime.repo_root
    wrapper = root / "workspace/wfa/custom.json"
    strategy_path = root / "workspace/runs/frozen-base.json"
    original = json.loads((EXAMPLES / "wfa-run-qqq-yfinance-daily-sma-cross-example.json").read_bytes())
    original["strategy_run_path"] = strategy_path.relative_to(root).as_posix()
    wrapper.write_bytes(b"\xef\xbb\xbf" + json.dumps(original, indent=1).encode())
    strategy = EXAMPLES / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    strategy_path.write_bytes(strategy.read_bytes())
    return runtime, wrapper, strategy_path


@pytest.fixture
def custom_wfa(tmp_path):
    return seed_custom_wfa(tmp_path / "project")


@pytest.fixture
def native_custom_wfa():
    temp = Path(gettempdir()).resolve()
    with TemporaryDirectory(prefix="wfa-", dir=io_path(temp)) as scratch:
        yield seed_custom_wfa(temp / Path(scratch).name)


def test_custom_wfa_uses_explicit_root_from_any_cwd(custom_wfa, tmp_path, monkeypatch):
    runtime, wrapper, strategy = custom_wfa
    first = tmp_path / "first"
    first.mkdir()
    second = tmp_path / "second"
    relative = wrapper.relative_to(runtime.repo_root)
    decoys = [second / p.relative_to(runtime.repo_root) for p in (wrapper, strategy)]
    for decoy in decoys:
        decoy.parent.mkdir(parents=True)
        decoy.write_text("this is not a WFA input", encoding="utf-8")
    scheduler = AppAPIService(runtime.repo_root).scheduler
    path_open = Path.open

    def reject_decoy_reads(path, *args, **kwargs):
        assert path not in decoys, f"Opened unrelated cwd input {path}"
        return path_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", reject_decoy_reads)
    fingerprints = []
    for cwd in [first, second]:
        monkeypatch.chdir(cwd)
        for module in ("wfa", "mixed"):
            assert scheduler._resolve_job_config(module, str(relative)) == ("wfa", wrapper)
        assert ConfigValidator(repo_root=runtime.repo_root).validate_config(str(relative))
        loaded = ConfigLoader(repo_root=runtime.repo_root).load_required(str(relative))
        assert loaded.frozen.wrapper.path == wrapper
        assert loaded.frozen.strategy.path == strategy
        fingerprints.append(loaded.config_fingerprints())
    assert fingerprints[0] == fingerprints[1]


def edit_json(path, change):
    document = json.loads(path.read_bytes())
    change(document)
    path.write_bytes(config_bytes(document))


@pytest.mark.parametrize("case", [
    "cwd_first", "cwd_second", "strategy_after_load", "wrapper_after_load",
])
def test_wfa_publication_is_bound_to_the_one_read(custom_wfa, tmp_path, monkeypatch, case):
    runtime, wrapper, strategy = custom_wfa
    if case.startswith("cwd"):
        cwd = tmp_path / case
        cwd.mkdir()
        if case == "cwd_second":
            for input_path in (wrapper, strategy):
                decoy = cwd / input_path.relative_to(runtime.repo_root)
                decoy.parent.mkdir(parents=True)
                decoy.write_text("this is not a WFA input", encoding="utf-8")
        monkeypatch.chdir(cwd)
    original = {path: path.read_bytes() for path in (wrapper, strategy)}
    source_reads = {path: 0 for path in original}
    path_open = Path.open
    captured = {}

    def open_once(path, mode="r", *args, **kwargs):
        if path in source_reads and mode.startswith("r"):
            source_reads[path] += 1
        return path_open(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", open_once)

    class Loader(ConfigLoader):
        def load_required(self, config_file):
            loaded = super().load_required(config_file)
            captured["loaded"] = loaded
            if case == "strategy_after_load":
                payload = json.loads(original[strategy])
                payload["risk"]["allow_short"] = not payload["risk"]["allow_short"]
                strategy.write_bytes(config_bytes(payload))
            if case == "wrapper_after_load":
                payload = json.loads(original[wrapper])
                payload["windowing"]["train_ratio"] = 0.1
                wrapper.write_bytes(config_bytes(payload))
            return loaded

    class Engine:
        @staticmethod
        def admission_request(strategy_config, workflow_config, **kwargs):
            captured["admitted"] = config_bytes({"strategy": strategy_config, "wfa": workflow_config})
            return {}

        def __init__(self, config_data, **kwargs):
            self.config_data = config_data

        def run(self):
            assert captured["admitted"] == config_bytes({
                "strategy": self.config_data.backtester_config["strategy_run_config"],
                "wfa": self.config_data.wfa_config,
            })
            return {"selected_optimum": [{"window_id": 1}], "market_data_bundle": {"manifest_path": "fixture"}}

    bundle_manifest = runtime.registry.app_paths["root"] / "receipt.json"
    bundle_manifest.write_text("{}", encoding="utf-8")
    bundle = SimpleNamespace(
        manifest_path=bundle_manifest,
        content_hash="sealed-fixture",
        read_manifest=lambda: {"schema_version": "v3", "bundle_id": "fixture"},
        artifact_paths=lambda: [],
        primary_frame=lambda **kwargs: pd.DataFrame({"Time": pd.to_datetime(["2025-01-02"])}),
    )
    monkeypatch.setattr(runtime, "_wfa_dependencies", lambda: (Loader, object, Engine))
    monkeypatch.setattr(run_orchestration.MarketDataBundleV3, "open", lambda path: bundle)
    monkeypatch.setattr(runtime, "_export_unified_wfa_payload", lambda *a, **k: None)
    monkeypatch.setattr(runtime, "_write_wfa_chart_payloads", lambda *a, **k: [])
    result = runtime.run_wfa_config(str(wrapper.relative_to(runtime.repo_root)), lambda *_: None)
    assert source_reads == {wrapper: 1, strategy: 1}
    paths = runtime.registry.resolve_run_paths(result["run_id"])
    assert result["status"] == "completed", result
    assert paths["result_package"].is_file()
    loaded = captured["loaded"]
    assert loaded.frozen.wrapper.path == wrapper
    assert loaded.frozen.strategy.path == strategy
    fingerprints = loaded.config_fingerprints()
    for role, path in [("wrapper", wrapper), ("strategy", strategy)]:
        assert fingerprints[role]["source_sha256"] == hashlib.sha256(original[path]).hexdigest()
    folder = paths["snapshot_dir"]
    assert json.loads((folder / "run_config.json").read_bytes()) == json.loads(original[wrapper])
    manifest = json.loads(paths["data_lineage_manifest"].read_bytes())
    assert manifest["config"] == {
        name: runtime._lineage_file_ref(folder / file)
        for name, file in [("run_config", "run_config.json"), ("wfa_config", "wfa_run.json"),
                           ("strategy_run_config", "strategy_run.json")]
    }
    assert json.loads((folder / "run_snapshot.json").read_bytes())["resolved_configs"]["run_config"]["frozen_wfa"] == fingerprints



@pytest.mark.parametrize("case", [
    "clean",
    "strategy_snapshot",
    "wrapper_snapshot",
    "raw_snapshot",
    "run_snapshot",
    "execution",
    "lineage_changed",
    "lineage_missing",
    "lineage_invalid_json",
    "lineage_invalid_root",
    "lineage_after_charts",
    "lineage_on_projection_entry",
    "lineage_after_child_stage",
    "io_after_final_gate",
])
def test_wfa_freeze_guard_precedes_real_child_commits(
    native_custom_wfa, tmp_path, monkeypatch, record_property, case,
):
    from autorunner.DataLoader_autorunner import DataLoaderAutorunner
    from tests.support import public_example_fixtures
    from validation_workflow.WalkForwardEngine_validation_workflow import WalkForwardEngine

    runtime, wrapper, strategy = native_custom_wfa

    def bounded_strategy(config):
        config["data"].update(start_date="2024-01-02", end_date="2024-06-01")
        config["data"].pop("tradable_benchmark", None)
        config["parameter_domains"] = {
            "short_ma": {"type": "set", "values": [2]},
            "long_ma": {"type": "set", "values": [5]},
        }
        config["combo_limits"].pop("execution_selection", None)

    def bounded_wrapper(config):
        config["optimizer"].pop("selection_constraints", None)
        config["optimizer"]["objectives"] = ["sharpe"]
        config["acceptance"] = {}
        config["windowing"]["target_window_count"] = 2

    edit_json(strategy, bounded_strategy)
    edit_json(wrapper, bounded_wrapper)

    class FixtureLoader:
        def __init__(self, *, logger):
            pass

        def load_market_data_bundle(self, request, *, output_root, **kwargs):
            quotes = public_example_fixtures.next_open_quotes(request)
            return public_example_fixtures.seal_v3_bundle_for_request(request, quotes, output_root)

    class FixtureValidationIngress(DataLoaderAutorunner):
        def load_market_data_bundle(self, request, **kwargs):
            self.project_root = runtime.repo_root / "source"
            with monkeypatch.context() as source:
                source.setenv("LO2CIN4BT_SOURCE_CACHE_ROOT", str(runtime.repo_root / "cache"))
                return super().load_market_data_bundle(request, input_purpose="validation", **kwargs)

    monkeypatch.setattr(public_example_fixtures, "DataLoaderAutorunner", FixtureValidationIngress)
    monkeypatch.setattr(
        "validation_workflow.WalkForwardEngine_validation_workflow.DataLoaderAutorunner", FixtureLoader,
    )
    monkeypatch.setattr(WalkForwardEngine, "_output_dir", lambda *args: tmp_path / "engine_exports")
    run_engine = WalkForwardEngine.run
    child_ids = set()

    def run_with_fixture(engine):
        results = run_engine(engine)
        assert results, engine.failure_message
        child_ids.update(batch["owner"]["run_id"] for batch in results["metadata"]["cash_train_batches"])
        child_ids.update(
            item["oos_result"].app_artifact_owner["run_id"]
            for item in results["window_backtests"]
        )
        assert child_ids, "The genuine Rust run must create publishable child owners"
        folder = engine.market_data_bundle_root.parent
        if case == "strategy_snapshot":
            edit_json(folder / "strategy_run.json", lambda p: p["risk"].update(allow_short=True))
        if case == "wrapper_snapshot":
            edit_json(folder / "wfa_run.json", lambda p: p["windowing"].update(train_ratio=.1))
        if case == "raw_snapshot":
            edit_json(folder / "run_config.json", lambda p: p["windowing"].update(train_ratio=.1))
        if case == "run_snapshot":
            edit_json(folder / "run_snapshot.json", lambda p:
                      p["resolved_configs"]["run_config"]["frozen_wfa"]["wrapper"].update(
                          source_sha256="0" * 64
                      ))
        if case == "execution":
            engine.config_data.wfa_config["windowing"]["train_ratio"] = .1
        return results

    monkeypatch.setattr(WalkForwardEngine, "run", run_with_fixture)

    def tamper(path):
        edit_json(path, lambda p: p["config"]["wfa_config"].update(content_hash="sha256:" + "0" * 64))

    finalize = runtime._finalize_data_lineage_manifest_links

    def corrupt_finalized_lineage(run_id, manifest):
        recorded = finalize(run_id, manifest)
        path = runtime.registry.resolve_run_paths(run_id)["data_lineage_manifest"]
        if case == "lineage_changed":
            tamper(path)
        if case == "lineage_missing":
            path.replace(path.with_suffix(".withheld"))
        if case == "lineage_invalid_json":
            path.write_text("{", encoding="utf-8")
        if case == "lineage_invalid_root":
            path.write_text("[]", encoding="utf-8")
        return recorded

    monkeypatch.setattr(runtime, "_finalize_data_lineage_manifest_links", corrupt_finalized_lineage)
    write_charts = runtime._write_wfa_chart_payloads

    def corrupt_after_chart_projection(run_id, artifacts):
        charts = write_charts(run_id, artifacts)
        if case == "lineage_after_charts":
            tamper(runtime.registry.resolve_run_paths(run_id)["data_lineage_manifest"])
        return charts

    monkeypatch.setattr(runtime, "_write_wfa_chart_payloads", corrupt_after_chart_projection)
    publish_projection = runtime._publish_wfa_projection

    def corrupt_on_projection_entry(run_id, *args, **kwargs):
        if case == "lineage_on_projection_entry":
            tamper(runtime.registry.resolve_run_paths(run_id)["data_lineage_manifest"])
        return publish_projection(run_id, *args, **kwargs)

    monkeypatch.setattr(runtime, "_publish_wfa_projection", corrupt_on_projection_entry)
    stage_children = runtime._stage_wfa_native_children
    late_stage = {}

    def corrupt_after_native_children_are_prepared(run_id, results):
        staged, benchmarks = stage_children(run_id, results)
        if case == "lineage_after_child_stage":
            ids = {child.package.run_id for child in staged}
            assert ids and ids == child_ids
            assert not runtime.registry.result_packages.commit_path(run_id).exists()
            for child in staged:
                child_id = child.package.run_id
                assert child.package.manifest["artifacts"]
                assert not runtime.registry.result_packages.commit_path(child_id).exists()
                assert runtime.registry.load_registry_entry(child_id).get("status") != "completed"
            path = runtime.registry.resolve_run_paths(run_id)["data_lineage_manifest"]
            path.replace(path.with_suffix(".withheld"))
            late_stage.update(
                prepared_child_ids=sorted(ids),
                parent_commit_before_injection=False,
                child_commits_before_injection=0,
                child_completed_before_injection=0,
                lineage_withheld=True,
            )
        return staged, benchmarks

    monkeypatch.setattr(runtime, "_stage_wfa_native_children", corrupt_after_native_children_are_prepared)
    if case == "io_after_final_gate":
        def refuse_commit(*, run_id, prepared):
            assert run_id in child_ids and prepared.run_id == run_id
            raise OSError("injected package write failure")
        monkeypatch.setattr(runtime.registry.result_packages, "commit_prepared", refuse_commit)

    result = runtime.run_wfa_config(str(wrapper), lambda *_: None)
    if case == "lineage_after_child_stage":
        assert late_stage["lineage_withheld"]
    parent = result["run_id"]
    assert child_ids, result
    assert all(child != parent for child in child_ids)
    actual = {
        "case": case,
        "late_stage": late_stage,
        "parent": parent,
        "parent_status": result["status"],
        "parent_commit_exists": runtime.registry.result_packages.commit_path(parent).exists(),
        "error_code": result.get("failure", {}).get("error_code"),
        "children": [
            {
                "run_id": child_id,
                "commit_exists": runtime.registry.result_packages.commit_path(child_id).exists(),
                "registry_status": runtime.registry.load_registry_entry(child_id).get("status"),
            }
            for child_id in sorted(child_ids)
        ],
    }
    record_property("wfa_publication", json.dumps(actual, sort_keys=True))
    if case == "clean":
        assert result["status"] == "completed", result
        assert runtime.registry.result_packages.load_committed(parent)["run_id"] == parent
        for child_id in child_ids:
            assert runtime.registry.result_packages.load_committed(child_id)["run_id"] == child_id
            row = runtime.registry.load_registry_entry(child_id)
            assert row["parent_run_id"] == parent
            assert row["status"] == "completed"
        return

    assert result["status"] == "failed", result
    if case == "io_after_final_gate":
        assert result["failure"]["error_code"] == "app_export_failure"
        assert "injected package write failure" in result["failure"]["message"]
    else:
        assert result["failure"]["error_code"] == "wfa_frozen_config_mismatch"
        assert "wfa_frozen_config_mismatch" in result["failure"]["message"]
    assert result["failure"]["stage"] == "app_export"
    assert runtime.registry.load_registry_entry(parent)["failure"] == result["failure"]
    assert runtime.registry.load_stage_status(parent)["failure"] == result["failure"]
    assert not runtime.registry.result_packages.commit_path(parent).exists()
    for child_id in child_ids:
        assert not runtime.registry.result_packages.commit_path(child_id).exists()
        assert runtime.registry.load_registry_entry(child_id).get("status") != "completed"

