from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path

import pytest

from tests.test_engine_request_rust_runtime import (
    KOSPI_SNDK_CONFIG,
    _seal_kospi_sndk_reference_bundle,
)
from tests.test_f2d5a_transport_identity import _supported_request


def _runner_module():
    return __import__(
        "backtester.UnifiedBacktestRunner_backtester", fromlist=["dummy"]
    )


def _assert_accepted_engine_service_binary() -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    binary = Path(bridge._ENGINE_SERVICE_BIN)
    assert binary.is_file(), binary
    assert bridge._rust_bin_command(binary, "engine_service_cli") == [str(binary)]
    expected = os.environ.get("LO2CIN4BT_TEST_NATIVE_SHA256")
    if expected:
        assert hashlib.sha256(binary.read_bytes()).hexdigest() == expected.lower()


def _opened_supported_bundle(tmp_path: Path):
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    bundle_module = __import__("dataloader.market_data_bundle", fromlist=["dummy"])
    bundle = bundle_module.MarketDataBundleV3.open(bundle_root / "manifest.json")
    request = _supported_request()
    bundle.validate_against_engine_request(request)
    return request, manifest, bundle


def _matrix_supported_request() -> dict:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    matrix_config_path = KOSPI_SNDK_CONFIG.parent / (
        "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    )
    config = json.loads(matrix_config_path.read_text(encoding="utf-8"))
    kospi_config = json.loads(KOSPI_SNDK_CONFIG.read_text(encoding="utf-8"))
    config["data"] = copy.deepcopy(kospi_config["data"])
    config["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    config["data"].pop("tradable_benchmark", None)
    config.get("combo_limits", {}).pop("execution_selection", None)
    config["universe"] = {"symbols": ["SNDK"], "universe_policy": "single_asset"}
    config["data"]["start_date"] = "2024-03-01"
    config["data"]["end_date"] = "2024-07-08"
    config["data"]["external_features"][0]["source"]["window"] = {
        "start": "2024-03-01T00:00:00Z",
        "end_exclusive": "2024-07-08T00:00:00Z",
    }
    config["data"]["bar_time"]["streams"][0]["stream_id"] = "execution_1d"
    config["data"]["stream_binding"] = {
        "execution_stream_id": "execution_1d",
        "decision_stream_id": "execution_1d",
    }
    config["data"]["external_features"][0]["alignment"][
        "destination_execution_stream_id"
    ] = "execution_1d"
    config["metadata"]["strategy_id"] = "resume_a_matrix_positive"
    config["platform"]["workflow_id"] = "parameter_matrix"
    config["computed_fields"][0]["period"] = {"param_ref": "short_ma"}
    config["computed_fields"][1]["period"] = 2
    config["allocation"]["method"] = "equal_weight"
    config["rebalance"] = {"trigger": {"op": "calendar.every_session"}}
    config["selection"] = {"rank_by": "short_ma", "top_n": 1}
    config["parameter_domains"] = {
        "short_ma": {"type": "range", "start": 1, "end": 2, "step": 1}
    }
    request = request_mod.build_engine_request(config)
    alignment = request["data_requirements"]["external_features"][0]["alignment"]
    alignment.update(
        {
            "policy_version": "asof_available.v1",
            "carry_policy": "bounded_by_max_age",
            "session_relation": "latest_available_at_destination_cutoff",
        }
    )
    request["data_requirements"]["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1",
        "start_mode": "cold_start",
    }
    request["workflow"]["window"] = {
        "history_start": "2024-03-01",
        "start": "2024-03-01",
        "end": "2024-07-08",
    }
    request["request_hash"] = request_mod.engine_request_hash(request)
    return request


def test_supported_asof_fixture_and_bundle_binding_are_sane(
    tmp_path: Path,
) -> None:
    request, manifest, bundle = _opened_supported_bundle(tmp_path)
    assert manifest["schema_version"] == "market_data_bundle.v3"
    assert manifest["seal"]["state"] == "sealed"
    assert bundle.read_manifest()["bundle_id"] == manifest["bundle_id"]
    assert bundle.load_frames()


def test_supported_asof_normal_runner_is_expected_to_succeed(
    tmp_path: Path,
) -> None:
    _assert_accepted_engine_service_binary()
    request, manifest, bundle = _opened_supported_bundle(tmp_path)
    runner_mod = _runner_module()
    result = runner_mod.UnifiedBacktestRunnerBacktester().run(
        market_data_bundle=bundle,
        engine_request=request,
    )
    assert result["success"] is True
    assert result["engine_request_hash"] == request["request_hash"]
    assert result["market_data_bundle_id"] == manifest["bundle_id"]
    assert result["market_data_bundle_hash"] == manifest["seal"]["content_hash"]
    assert result["evaluation_interval"] == {}
    assert result["portfolio_results"]


def test_supported_asof_matrix_runner_two_candidates_is_expected_to_succeed(
    tmp_path: Path,
) -> None:
    _assert_accepted_engine_service_binary()
    _single_request, _manifest, bundle = _opened_supported_bundle(tmp_path)
    request = _matrix_supported_request()
    bundle.validate_against_engine_request(request)
    runner_mod = _runner_module()
    runner = runner_mod.UnifiedBacktestRunnerBacktester()
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    strategy_config = request_mod.strategy_run_from_engine_request(request)
    portfolio_config = runner._portfolio_config_from_normalized(strategy_config)
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=portfolio_config,
        raw_config=strategy_config,
    )
    candidate_requests = runner._resolved_engine_requests_for_variants(
        engine_request=request,
        variants=variants,
    )
    assert len(variants) == len(candidate_requests) == 2
    assert all(len(item["request_hash"]) == 64 for item in candidate_requests)
    result = runner.run(
        market_data_bundle=bundle,
        engine_request=request,
    )
    summary = result["portfolio_matrix_summary"]
    assert result["success"] is True
    assert len(result["portfolio_results"]) == 2
    assert {
        item.strategy_id for item in result["portfolio_results"]
    } == {
        item["strategy"]["strategy_id"] for item in candidate_requests
    }
    assert summary["row_count"] == 2
    assert summary["coverage"] == "all_candidates"


def test_asof_matrix_materialization_requires_sealed_manifest() -> None:
    request = _supported_request()
    runner_mod = _runner_module()
    with pytest.raises(
        runner_mod.ExecutionCapabilityPreflightError,
        match="execution_capability_sealed_v3_context_required",
    ):
        runner_mod.UnifiedBacktestRunnerBacktester._select_result_materialization(
            engine_request=request,
            market_data_bundle=None,
            candidate_count=2,
            direct_artifacts_enabled=False,
        )


def test_asof_route_rejects_invalid_sealed_manifest_envelope() -> None:
    request = _supported_request()
    preflight = __import__(
        "backtester.ExecutionCapabilityPreflight_backtester", fromlist=["dummy"]
    )
    malformed = {
        "schema_version": "market_data_bundle.v3",
        "seal": {"state": "sealed", "content_hash": "not-a-sha256"},
    }
    with pytest.raises(
        preflight.ExecutionCapabilityPreflightError,
        match="execution_capability_sealed_v3_context_invalid",
    ):
        preflight.validate_sealed_v3_execution_route(request, malformed)


def test_asof_matrix_rejects_when_canonical_route_is_unsupported(tmp_path: Path) -> None:
    request, _manifest, bundle = _opened_supported_bundle(tmp_path)
    manifest = copy.deepcopy(bundle.read_manifest())
    manifest["reference_streams"][0]["feature_identity"]["alignment"] = {}

    class _ManifestOverride:
        def validate_against_engine_request(self, engine_request):
            bundle.validate_against_engine_request(engine_request)

        def read_manifest(self):
            return manifest

    runner_mod = _runner_module()
    with pytest.raises(
        runner_mod.ExecutionCapabilityPreflightError,
        match="execution_capability_unsupported_route",
    ):
        runner_mod.UnifiedBacktestRunnerBacktester._select_result_materialization(
            engine_request=request,
            market_data_bundle=_ManifestOverride(),
            candidate_count=2,
            direct_artifacts_enabled=False,
        )


def test_asof_normal_runner_rejects_unsupported_before_legacy_trim(
    tmp_path: Path,
) -> None:
    request, _manifest, bundle = _opened_supported_bundle(tmp_path)
    manifest = copy.deepcopy(bundle.read_manifest())
    manifest["reference_streams"][0]["feature_identity"]["alignment"] = {}

    class _UnsupportedBundle(type(bundle)):
        def read_manifest(self):
            return manifest

        def validate_against_engine_request(self, engine_request):
            bundle.validate_against_engine_request(engine_request)

        def load_execution_timeline(self):
            return bundle.load_execution_timeline()

        def load_frames(self):
            return bundle.load_frames()

    runner_mod = _runner_module()
    with pytest.raises(
        runner_mod.ExecutionCapabilityPreflightError,
        match="execution_capability_unsupported_route",
    ):
        runner_mod.UnifiedBacktestRunnerBacktester().run(
            market_data_bundle=_UnsupportedBundle(bundle.manifest_path),
            engine_request=request,
        )
