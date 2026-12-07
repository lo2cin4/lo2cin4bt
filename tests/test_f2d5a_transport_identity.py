from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pytest

from backtester.RustEffectiveContext_backtester import (
    RustEffectiveContextCompatibilityError,
    validate_effective_scoring_context,
)
from tests.test_engine_request_rust_runtime import (
    KOSPI_SNDK_CONFIG,
    _bind_historical_weight_account,
    _seal_kospi_sndk_reference_bundle,
)
from tests.test_rust_effective_context import _candidate


def _supported_request() -> dict:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    config = json.loads(KOSPI_SNDK_CONFIG.read_text(encoding="utf-8"))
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
    config["metadata"]["strategy_id"] = "f2d5a_transport_identity"
    _bind_historical_weight_account(config)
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


def _delay_reference_availability(table: pa.Table) -> pa.Table:
    index = table.schema.get_field_index("available_timestamp")
    values = [value + dt.timedelta(days=2) for value in table.column(index).to_pylist()]
    return table.set_column(
        index,
        "available_timestamp",
        pa.array(values, type=table.schema.field(index).type),
    )


def _remove_recent_reference_rows(table: pa.Table) -> pa.Table:
    row_ids = table.column("source_row_id").to_pylist()
    keep = [
        index
        for index, row_id in enumerate(row_ids)
        if row_id not in {"ks11-20240703", "ks11-20240704"}
    ]
    return table.take(pa.array(keep, type=pa.int64()))


def _execute_direct(request: dict, manifest: dict, bundle_root: Path):
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    from runtime_transport.engine_service_client import EngineServiceClient

    owned_client = EngineServiceClient(
        bridge._spawn_engine_service_process,
        availability_check=bridge.rust_core_available,
        readiness_timeout=bridge._positive_int_env(
            "LO2CIN4BT_RUST_STARTUP_TIMEOUT_SECONDS", 600
        ),
    )
    try:
        owned_client.start()
        return owned_client.execute_engine_request(
            request,
            manifest,
            market_data_bundle_root=str(bundle_root),
            timeout=300,
            idle_heartbeat_timeout=120,
        )
    finally:
        owned_client.close(graceful=True)


@pytest.mark.golden
def test_f2d5a_direct_bridge_records_loaded_binary_and_sealed_response(
    tmp_path: Path,
) -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    request = _supported_request()
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    request["simulation"]["fill_model"]["actions"][0]["action"] = "unknown_action"
    request["request_hash"] = request_mod.engine_request_hash(request)
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    bundle_module = __import__("dataloader.market_data_bundle", fromlist=["dummy"])
    bundle = bundle_module.MarketDataBundleV3.open(bundle_root / "manifest.json")

    runner_mod = __import__(
        "backtester.UnifiedBacktestRunner_backtester", fromlist=["dummy"]
    )
    assert runner_mod._supports_rust_effective_context_route(request, manifest)

    legacy_request = copy.deepcopy(request)
    legacy_request["data_requirements"]["evaluation_policy"]["start_mode"] = "legacy"
    assert not runner_mod._supports_rust_effective_context_route(
        legacy_request, manifest
    )

    selected_command = bridge._rust_bin_command(
        bridge._ENGINE_SERVICE_BIN, "engine_service_cli"
    )
    from runtime_transport.engine_service_client import EngineServiceClient

    owned_client = EngineServiceClient(
        bridge._spawn_engine_service_process,
        availability_check=bridge.rust_core_available,
        readiness_timeout=bridge._positive_int_env(
            "LO2CIN4BT_RUST_STARTUP_TIMEOUT_SECONDS", 600
        ),
    )
    try:
        process = owned_client.start()
        capabilities = owned_client.request("capabilities", {}, timeout=10)
        binary_path = Path(bridge._ENGINE_SERVICE_BIN)
        assert binary_path.is_file()
        fingerprint = hashlib.sha256(binary_path.read_bytes()).hexdigest()
        identity = {
            "selected_command": selected_command,
            "process_pid": process.pid,
            "actual_binary_path": str(binary_path),
            "actual_binary_sha256": fingerprint,
            "capability_operations": (
                capabilities.get("operations", [])
                if isinstance(capabilities, dict)
                else None
            ),
        }
        try:
            result = owned_client.execute_engine_request(
                request,
                bundle.read_manifest(),
                market_data_bundle_root=str(bundle_root),
                timeout=300,
                idle_heartbeat_timeout=120,
            )
        except Exception as exc:
            identity["runtime_error_type"] = type(exc).__name__
            identity["runtime_error_code"] = getattr(exc, "code", None)
            identity["runtime_error_message"] = str(exc)
            identity["recent_stderr"] = list(owned_client.recent_stderr)
            print(json.dumps(identity, sort_keys=True))
            assert getattr(exc, "code", None) == "unsupported_runtime_route"
            assert "allocation.method=position_state" in str(exc)
            return
        identity["response_keys"] = sorted(result)
        identity["response_engine_request_hash"] = result.get("engine_request_hash")
        print(json.dumps(identity, sort_keys=True))
        assert len(fingerprint) == 64
        assert isinstance(capabilities, dict)
        assert "execute_engine_request" in capabilities["commands"]
        pytest.fail("unknown action must remain rejected before execution")
    finally:
        owned_client.close(graceful=True)


@pytest.mark.golden
def test_f2d5a_direct_bridge_accepts_asof_offset_zero_with_sealed_mapping(
    tmp_path: Path,
) -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    request = _supported_request()
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    bundle_module = __import__("dataloader.market_data_bundle", fromlist=["dummy"])
    bundle = bundle_module.MarketDataBundleV3.open(bundle_root / "manifest.json")
    assert manifest["tables"]["eligibility_mapping"]["row_count"] == 4

    from runtime_transport.engine_service_client import EngineServiceClient

    owned_client = EngineServiceClient(
        bridge._spawn_engine_service_process,
        availability_check=bridge.rust_core_available,
        readiness_timeout=bridge._positive_int_env(
            "LO2CIN4BT_RUST_STARTUP_TIMEOUT_SECONDS", 600
        ),
    )
    try:
        owned_client.start()
        result = owned_client.execute_engine_request(
            request,
            bundle.read_manifest(),
            market_data_bundle_root=str(bundle_root),
            timeout=300,
            idle_heartbeat_timeout=120,
        )
    finally:
        owned_client.close(graceful=True)

    candidate = result["results"][0]
    assert (
        candidate["execution_identity"]["engine_request_hash"]
        == request["request_hash"]
    )
    assert candidate["days"] == 4


@pytest.mark.golden
def test_f2d5a_v2_validator_rejects_asof_offset_zero_before_sealed_runtime() -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request = _supported_request()
    from runtime_transport.engine_service_client import EngineServiceError

    with pytest.raises(EngineServiceError) as caught:
        bridge._ENGINE_SERVICE_CLIENT.request(
            "validate_engine_request", request, timeout=30
        )
    assert caught.value.code == "pre_session_dependency_proof_invalid"
    assert "lacks one sealed reference proof" in str(caught.value)


@pytest.mark.golden
def test_f2d5a_batch_accepts_two_asof_candidates_with_bound_identity(
    tmp_path: Path,
) -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request = _supported_request()
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    second = copy.deepcopy(request)
    second["strategy"]["base_strategy_id"] = "f2d5a_transport_identity_second"
    second["strategy"]["strategy_id"] = (
        "f2d5a_transport_identity_second:single_backtest:fixed"
    )
    second["request_id"] = "f2d5a_transport_identity_second"
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    second["request_hash"] = request_mod.engine_request_hash(second)
    batch = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
        [request, second],
        manifest,
        market_data_bundle_root=str(bundle_root),
        timeout=300,
    )
    assert batch["execution_mode"] == "grouped"
    assert batch["request_count"] == 2
    assert [candidate["days"] for candidate in batch["result"]["results"]] == [4, 4]
    assert (
        batch["result"]["results"][0]["execution_identity"]["engine_request_hash"]
        == request["request_hash"]
    )
    assert (
        batch["result"]["results"][1]["execution_identity"]["engine_request_hash"]
        == second["request_hash"]
    )


@pytest.mark.parametrize(
    ("name", "reference_mutation", "expected_fragment"),
    [
        ("late", _delay_reference_availability, "available_timestamp"),
        ("missing", _remove_recent_reference_rows, "row_count mismatch"),
    ],
)
def test_f2d5a_formal_producer_rejects_late_or_missing_raw_reference(
    tmp_path: Path, name, reference_mutation, expected_fragment: str
) -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    _unused_request = _supported_request()
    from runtime_transport.engine_service_client import EngineServiceError

    with pytest.raises(EngineServiceError) as caught:
        _seal_kospi_sndk_reference_bundle(
            tmp_path / name,
            asof_policy=True,
            reference_mutation=reference_mutation,
        )
    assert caught.value.code == "operation_failed"
    assert expected_fragment in str(caught.value)


def test_f2d5a_deferred_proof_rejects_stale_max_age(tmp_path: Path) -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request = _supported_request()
    request["data_requirements"]["external_features"][0]["availability"]["max_age"] = (
        "P0D"
    )
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    request["request_hash"] = request_mod.engine_request_hash(request)
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    from runtime_transport.engine_service_client import EngineServiceError

    with pytest.raises(EngineServiceError) as caught:
        _execute_direct(request, manifest, bundle_root)
    assert caught.value.code == "reference_max_age_duration_zero"
    assert "max_age" in str(caught.value)


def test_f2d5a_deferred_proof_rejects_wrong_feature_identity(tmp_path: Path) -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request = _supported_request()
    request["data_requirements"]["external_features"][0]["feature_id"] = "wrong_feature"
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    request["request_hash"] = request_mod.engine_request_hash(request)
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    from runtime_transport.engine_service_client import EngineServiceError

    with pytest.raises(EngineServiceError) as caught:
        _execute_direct(request, manifest, bundle_root)
    assert caught.value.code == "sealed_execution_identity_mismatch"
    assert "wrong_feature" in str(caught.value)


def test_f2d5a_deferred_proof_rejects_request_or_content_identity_tamper(
    tmp_path: Path,
) -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request = _supported_request()
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    from runtime_transport.engine_service_client import EngineServiceError

    wrong_request = copy.deepcopy(request)
    wrong_request["request_hash"] = "0" * 64
    with pytest.raises(EngineServiceError) as request_error:
        _execute_direct(wrong_request, manifest, bundle_root)
    assert request_error.value.code == "sealed_execution_identity_mismatch"
    assert "request" in str(request_error.value).lower()

    wrong_manifest = copy.deepcopy(manifest)
    wrong_manifest["seal"]["content_hash"] = "0" * 64
    with pytest.raises(EngineServiceError) as content_error:
        _execute_direct(request, wrong_manifest, bundle_root)
    assert content_error.value.code == "sealed_execution_identity_mismatch"
    assert "bundle_id is invalid" in str(content_error.value)


def test_f2d5a_ordinary_offset_zero_without_paired_flatten_rejects(
    tmp_path: Path,
) -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request = _supported_request()
    request["simulation"]["fill_model"]["actions"][1]["offset_bars"] = 1
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    request["request_hash"] = request_mod.engine_request_hash(request)
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    from runtime_transport.engine_service_client import EngineServiceError

    with pytest.raises(EngineServiceError) as caught:
        _execute_direct(request, manifest, bundle_root)
    assert caught.value.code == "unsupported_runtime_route"
    assert "allocation.method=position_state" in str(caught.value)


def test_f2d5a_batch_rejects_later_invalid_candidate_before_artifact_materialization(
    tmp_path: Path,
) -> None:
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request = _supported_request()
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    second = copy.deepcopy(request)
    second["strategy"]["base_strategy_id"] = "f2d5a_transport_identity_invalid"
    second["strategy"]["strategy_id"] = (
        "f2d5a_transport_identity_invalid:single_backtest:fixed"
    )
    second["request_id"] = "f2d5a_transport_identity_invalid"
    second["simulation"]["fill_model"]["actions"][0]["action"] = "unknown_action"
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    second["request_hash"] = request_mod.engine_request_hash(second)
    artifact_root = tmp_path / "batch-artifacts"
    from runtime_transport.engine_service_client import EngineServiceError

    with pytest.raises(EngineServiceError) as caught:
        bridge._ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
            [request, second],
            manifest,
            market_data_bundle_root=str(bundle_root),
            artifact_output_dir=str(artifact_root),
            artifact_run_id="later-invalid-candidate",
            timeout=300,
        )
    assert caught.value.code == "unsupported_runtime_route"
    assert "allocation.method=position_state" in str(caught.value)
    assert not artifact_root.exists() or not any(artifact_root.rglob("*"))


def test_f2d5a_validator_accepts_normal_matrix_context_metadata() -> None:
    context = validate_effective_scoring_context(
        _candidate(),
        expected_request_hash="a" * 64,
        expected_candidate_id="strategy:parameter_matrix:short_10",
        require_batch_plan=True,
    )
    assert context["schema_version"] == "effective_scoring_context.v1"
    assert context["common_effective_score_start"] == "2024-03-11"
    assert context["common_effective_score_end"] == "2024-07-05"


@pytest.mark.parametrize(
    "mutation, expected",
    [
        (
            lambda item: item["effective_scoring_context.v1"].update(
                {"request_hash": "0" * 64}
            ),
            "request_hash",
        ),
        (
            lambda item: item["effective_scoring_context.v1"].update(
                {"causal_unchecked": True}
            ),
            "unknown fields",
        ),
        (
            lambda item: item["effective_scoring_context.v1"].update(
                {"common_effective_score_end": "2024-07-04"}
            ),
            "common interval",
        ),
    ],
)
def test_f2d5a_validator_rejects_identity_or_matrix_metadata_tampering(
    mutation, expected: str
) -> None:
    item = copy.deepcopy(_candidate())
    mutation(item)
    with pytest.raises(RustEffectiveContextCompatibilityError, match=expected):
        validate_effective_scoring_context(
            item,
            expected_request_hash="a" * 64,
            expected_candidate_id="strategy:parameter_matrix:short_10",
            require_batch_plan=True,
        )
