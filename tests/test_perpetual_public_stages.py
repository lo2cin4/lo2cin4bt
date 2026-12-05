"""Original public-stage transport, ownership and long-path regressions."""

import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.runtime.runtime import AppRuntimeService


def test_perpetual_native_handoff_accepts_managed_root_outside_private_workspace(
    tmp_path, monkeypatch
):
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    class NativeHandoffReached(Exception):
        pass

    fixture = (
        Path(__file__).parent / "fixtures/perpetual/strategy-run-config-binding.json"
    )
    config = json.loads(fixture.read_text())
    output = tmp_path / "managed_artifacts"
    observed = []

    def native(request, manifest, **kwargs):
        observed.append(kwargs["artifact_output_dir"])
        raise NativeHandoffReached

    monkeypatch.setattr(_ENGINE_SERVICE_CLIENT, "execute_engine_request", native)
    bundle = SimpleNamespace(
        read_manifest=lambda: {"tables": {"execution_rows": {"row_count": 1}}},
        manifest_path=tmp_path / "manifest.json"
    )
    with pytest.raises(NativeHandoffReached):
        UnifiedBacktestRunnerBacktester()._run_perpetual_v3(
            market_data_bundle=bundle,
            engine_request=build_engine_request(config),
            strategy_config=config,
            export_config={"output_dir": str(output), "rust_direct_artifacts": True},
        )
    assert observed == [str(output.resolve())]


@pytest.mark.parametrize("perpetual", [False, True])
def test_managed_output_uses_the_native_package_owner_root(tmp_path, perpetual):
    runtime = AppRuntimeService(tmp_path)
    config = SimpleNamespace(
        raw_config={"simulation": {"perpetual_execution_config": {}}}
        if perpetual
        else {},
        backtester_config={},
        statanalyser_config={},
    )
    runtime._prepare_managed_autorunner_outputs("managed-owner", config)
    root = (
        runtime.registry.resolve_run_paths("managed-owner")["snapshot_dir"]
        / "managed_artifacts"
    )
    expected = root if perpetual else root / "portfolio"
    assert config.backtester_config["export_config"]["output_dir"] == str(expected)


def test_full_perpetual_result_keeps_its_sole_native_canonical_bundle(
    tmp_path, monkeypatch
):
    runtime = AppRuntimeService(tmp_path)
    proof = []
    monkeypatch.setattr(
        "backtester.PerpetualResult_backtester.publication_artifacts",
        lambda result, report, root: proof.append((result, report, root)),
    )
    report = {"result_hash": "a" * 64}
    response = {
        "result_type": "usdt_perpetual",
        "perpetual_backtest_result": {"candidate_id": "candidate"},
        "perpetual_result_validation": report,
        "portfolio_matrix_summary": {"rows": [{"backtest_id": "candidate"}]},
    }
    assert (
        runtime._ensure_canonical_result_bundle(
            run_id="native-owner", backtest_results=response, reports=[report]
        )
        is None
    )
    assert len(proof) == 1
    assert (
        proof[0][2]
        == runtime.registry.resolve_run_paths("native-owner")["snapshot_dir"]
        / "managed_artifacts"
    )


@pytest.mark.skipif(os.name != "nt", reason="Windows managed output regression")
def test_authoritative_resolver_reads_native_long_paths(tmp_path):
    from runtime_contracts.windows_path_io import io_path

    runtime = AppRuntimeService(tmp_path)
    snapshot = runtime.registry.build_run_paths("long-native")["snapshot_dir"]
    root = snapshot / "managed_artifacts"
    while len(str(root)) < 290:
        root /= "native_artifact_component"
    Path(io_path(root)).mkdir(parents=True)
    equity = root / "execution_equity_curve.parquet"
    with open(io_path(equity), "xb") as stream:
        stream.write(b"transport path fixture")
    canonical = root / "canonical_result_bundle.json"
    with open(io_path(canonical), "x", encoding="utf-8") as stream:
        json.dump(
            {
                "schema_version": "canonical_result_bundle.v1",
                "validation": {"status": "valid"},
                "result_hashes": ["a" * 64],
                "bundle_paths": {"execution_equity_curve": str(equity)},
            },
            stream,
        )
    actual = runtime._resolve_authoritative_canonical_bundle(
        run_id="long-native",
        backtest_results={"exported_files": [str(canonical)]},
        reports=[{"result_hash": "a" * 64}],
    )
    assert actual == canonical.resolve()


@pytest.mark.skipif(os.name != "nt", reason="Windows export path regression")
def test_original_name_normalization_keeps_long_canonical_artifact(tmp_path):
    from runtime_contracts.windows_path_io import io_path, read_text, is_file

    runtime = AppRuntimeService(tmp_path)
    root = (
        runtime.registry.build_run_paths("long-export")["snapshot_dir"]
        / "managed_artifacts"
    )
    while len(str(root)) < 290:
        root /= "native_artifact_component"
    Path(io_path(root)).mkdir(parents=True)
    canonical = root / "canonical_result_bundle.json"
    payload = {
        "schema_version": "canonical_result_bundle.v1",
        "validation": {"status": "valid"},
    }
    with open(io_path(canonical), "x", encoding="utf-8") as stream:
        json.dump(payload, stream)
    fixture = (
        Path(__file__).parent / "fixtures/perpetual/strategy-run-config-binding.json"
    )
    config = SimpleNamespace(
        raw_config=json.loads(fixture.read_text()),
        dataloader_config={},
        backtester_config={},
        wfa_config={},
    )
    exported = runtime._normalize_managed_artifact_names(
        run_id="long-export",
        module="autorunner",
        config_file=fixture,
        config_data=config,
        artifacts=[canonical],
    )
    assert len(exported) == 1 and is_file(exported[0])
    assert json.loads(read_text(exported[0], encoding="utf-8")) == payload


@pytest.mark.skipif(os.name != "nt", reason="Windows target collision regression")
def test_long_normalization_target_collision_does_not_overwrite(tmp_path):
    from runtime_contracts.windows_path_io import io_path, read_bytes

    root = tmp_path
    while len(str(root)) < 290:
        root /= "managed_output_component"
    Path(io_path(root)).mkdir(parents=True)
    target = root / "existing.json"
    with open(io_path(target), "xb") as stream:
        stream.write(b"preserve existing output")
    runtime = AppRuntimeService(tmp_path / "app")
    chosen = runtime._dedupe_target_path(target)
    assert chosen != target and read_bytes(target) == b"preserve existing output"


def test_original_collector_keeps_explicit_metrics_metadata(tmp_path):
    runtime = AppRuntimeService(tmp_path / "app")
    primary = tmp_path / "native_metrics.parquet"
    metadata = tmp_path / "native_metadata.json"
    primary.write_bytes(b"export transport fixture")
    metadata.write_text("[]")
    collected = runtime._collect_autorunner_artifacts(
        backtest_results={},
        metrics_summary={
            "tasks": [{"output_path": str(primary), "metadata_path": str(metadata)}]
        },
        stat_summary=None,
    )
    assert primary in collected and metadata in collected


def test_perpetual_locator_preservation_is_portable_and_keeps_original(tmp_path):
    from backtester.PerpetualResult_backtester import preserve_locator

    root = tmp_path / "managed"
    root.mkdir()
    source = root / "candidate_detail_locator.json"
    data = b'{"schema_version":"transport-fixture"}'
    source.write_bytes(data)
    recovery = preserve_locator(source, managed_root=root)
    destination = Path(recovery["recovery"])
    destination.relative_to(root)
    assert destination != source
    assert source.read_bytes() == destination.read_bytes() == data
    assert recovery["original"] == str(source.resolve())
    with pytest.raises(FileExistsError):
        preserve_locator(source, managed_root=root)
    assert destination.read_bytes() == data


def test_perpetual_locator_preservation_rejects_unowned_source(tmp_path):
    from backtester.PerpetualResult_backtester import preserve_locator

    root = tmp_path / "managed"
    root.mkdir()
    source = tmp_path / "candidate_detail_locator.json"
    source.write_bytes(b"outside-owned-root")
    with pytest.raises(ValueError):
        preserve_locator(source, managed_root=root)
    assert not list(root.iterdir())
    assert source.read_bytes() == b"outside-owned-root"
