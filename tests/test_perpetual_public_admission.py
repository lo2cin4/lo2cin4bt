"""Model-specific public admission, with existing strategy operation authority."""

import json
from pathlib import Path
import pytest
from backtester.EngineRequest_backtester import build_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import (
    preflight_execution_capability,
    ExecutionCapabilityPreflightError,
    DEFAULT_AUTHORITY_PATH,
)

ROOT = Path(__file__).resolve().parents[1]


def request(symbol="BTCUSDT"):
    config = json.loads(
        (ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json").read_text()
    )
    config["universe"]["symbols"] = [symbol]
    return build_engine_request(config)


@pytest.mark.parametrize("symbol", ["BTCUSDT", "ETHUSDT", "SOLUSDT"])
def test_perpetual_public_capability_uses_generic_blocks_and_native_output(symbol):
    result = preflight_execution_capability(request(symbol))
    assert result.output_capability_id == "perpetual_single_candidate_detail.v1"
    assert result.result_materialization == "full"
    assert result.to_dict()["account_model"] == "usdt_perpetual"
    assert result.detail_index_contract["index_schema"] == "candidate_detail_index.v1"


@pytest.mark.parametrize("workflow", ["walk_forward_analysis", "rolling_validation"])
def test_perpetual_unimplemented_workflows_fail_before_data(workflow):
    item = request()
    item["workflow"]["workflow_id"] = workflow
    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        preflight_execution_capability(item)
    assert (
        caught.value.code
        == "execution_capability_unsupported_account_model_combination"
    )


@pytest.mark.parametrize(
    "field",
    [
        "producer_evidence",
        "validator_evidence",
        "reader_evidence",
        "writer_evidence",
        "acceptance_tests",
    ],
)
def test_perpetual_model_cannot_borrow_legacy_output_evidence(tmp_path, field):
    authority = json.loads(DEFAULT_AUTHORITY_PATH.read_text())
    model = next(
        row
        for row in authority["output_capabilities"]
        if row["capability_id"] == "perpetual_single_candidate_detail.v1"
    )
    model[field] = []
    path = tmp_path / "authority.json"
    path.write_text(json.dumps(authority))
    with pytest.raises(ExecutionCapabilityPreflightError):
        preflight_execution_capability(request(), authority_path=path)


@pytest.mark.parametrize(
    "mutation", ["two_candidates", "matrix_scope", "wallet", "benchmark", "summary"]
)
def test_perpetual_public_declared_shape_is_enforced(mutation):
    item = request()
    kwargs = {}
    if mutation == "two_candidates":
        kwargs["candidate_count"] = 2
    elif mutation == "matrix_scope":
        item["workflow"]["run_scope"] = "matrix"
    elif mutation == "wallet":
        item["simulation"]["perpetual_execution_spec"]["account"]["initial_wallet"] = (
            "7"
        )
    elif mutation == "benchmark":
        item["outputs"]["metricstracker"]["benchmark_symbol"] = "BTCUSDT"
    else:
        kwargs["requested_materialization"] = "summary_only"
    with pytest.raises((ExecutionCapabilityPreflightError, ValueError)):
        preflight_execution_capability(item, **kwargs)


def test_actual_config_loader_shell_preserves_native_output_owner(tmp_path):
    from autorunner.ConfigLoader_autorunner import ConfigLoader
    from app.runtime.runtime import AppRuntimeService

    fixture = ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json"
    config = ConfigLoader().load_config(str(fixture))
    runtime = AppRuntimeService(tmp_path)
    runtime._prepare_managed_autorunner_outputs("public-native", config)
    expected = (
        runtime.registry.resolve_run_paths("public-native")["snapshot_dir"]
        / "managed_artifacts"
    )
    assert config.backtester_config["export_config"]["output_dir"] == str(expected)


def test_perpetual_completion_uses_committed_native_reader_not_legacy_projection(
    tmp_path, monkeypatch
):
    from app.runtime.runtime import AppRuntimeService

    runtime = AppRuntimeService(tmp_path)

    def legacy(*args, **kwargs):
        raise AssertionError("legacy financial detail projector must not run")

    monkeypatch.setattr(runtime, "_write_backtest_detail_payloads", legacy)
    assert (
        runtime._completion_backtest_detail_artifacts(
            "public-native",
            [],
            {
                "result_type": "usdt_perpetual",
                "Backtest_id": "generic_perpetual_config:single_backtest:fixed",
            },
            {"platform": {"workflow_id": "single_backtest"}},
            None,
        )
        == []
    )


def test_committed_summary_reader_uses_exact_long_path_bytes(tmp_path, monkeypatch):
    import hashlib
    from runtime_contracts.windows_path_io import io_path
    from app.api.payloads import AppPayloadService
    from app.runtime.registry import AppRegistry

    root = tmp_path
    while len(str(root)) < 290:
        root /= "committed_summary_component"
    Path(io_path(root)).mkdir(parents=True)
    path = root / "summary.json"
    raw = b"{}"
    with open(io_path(path), "xb") as stream:
        stream.write(raw)
    registry = AppRegistry(tmp_path / "app")
    monkeypatch.setattr(
        registry,
        "load_artifact_manifest",
        lambda run, *, artifact_types: {
            "artifacts": [
                {
                    "artifact_type": "portfolio_matrix_summary_json",
                    "path": str(path),
                    "content_hash": "sha256:" + hashlib.sha256(raw).hexdigest(),
                }
            ]
        },
    )
    monkeypatch.setattr(registry, "verified_artifact_path", lambda run, record: path)
    service = AppPayloadService(tmp_path / "app", registry)
    # The tiny JSON is intentionally invalid; reach schema rejection after
    # reading and hashing its exact bytes, rather than fail at filesystem I/O.
    from app.runtime.result_package import ResultPackageError

    with pytest.raises(ResultPackageError) as caught:
        service._verified_matrix_metadata("native", {"run_id": "native", "rows": []})
    assert caught.value.code == "artifact_identity_mismatch"


@pytest.mark.parametrize("path", sorted((ROOT / "backtester/contracts/strategy/examples").glob("strategy-run-*1m-*.json")), ids=lambda path: path.stem)
def test_public_minute_matrix_has_native_producer_evidence(path):
    config = json.loads(path.read_text())
    admission = preflight_execution_capability(build_engine_request(config))
    assert admission.to_dict()["account_model"] == "usdt_perpetual"
