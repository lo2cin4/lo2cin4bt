"""Direct Python bridge and resource/lifecycle RED for Slice 2.4."""

from __future__ import annotations

import hashlib
import importlib
import json
from pathlib import Path

import pytest

from runtime_transport import EngineServiceError


def _bridge() -> object:
    module = importlib.import_module("runtime_transport.rust_core_bridge")
    return getattr(module, "run_python_connector_ingress_via_cli")


def _transport_manifest(scratch_root: Path, token: str) -> tuple[Path, dict]:
    owned = scratch_root / "owned-transport"
    owned.mkdir()
    transport_path = owned / "transport.arrow"
    transport_path.write_bytes(b"not-a-valid-arrow-ipc-stream")
    request_identity = {
        "request_id": "req-123",
        "window": {
            "start": "2024-01-01T00:00:00Z",
            "end_exclusive": "2024-02-01T00:00:00Z",
            "boundary": "left_closed_right_open",
        },
        "symbols": ["QQQ"],
        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
        "price_basis": "split_dividend_adjusted",
        "source_calendar_id": "XNYS",
        "native_timezone": "America/New_York",
        "session_windows": [
            {
                "session_label": "2024-01-02",
                "open_timestamp": "2024-01-02T14:30:00Z",
                "close_timestamp": "2024-01-02T21:00:00Z",
            }
        ],
    }
    transport_hash = hashlib.sha256(transport_path.read_bytes()).hexdigest()
    manifest = {
        "schema_version": "python_connector_transport.v1",
        "contract_id": "lo2cin4bt.python_connector_transport.v1",
        "trust_state": "untrusted_python_transport",
        "transport": "arrow_ipc_stream",
        "provider_id": "yfinance",
        "connector_id": "yfinance_python_v1",
        "stream_role": "execution",
        "request_identity": request_identity,
        "native_payload": {
            "kind": "execution_native_bars",
            "physical_schema": [
                {"name": "source_unit_id", "arrow_type": "utf8", "nullable": False},
                {
                    "name": "source_unit_ordinal",
                    "arrow_type": "uint64",
                    "nullable": False,
                },
                {"name": "symbol", "arrow_type": "utf8", "nullable": False},
                {"name": "native_event_key", "arrow_type": "utf8", "nullable": False},
                {"name": "open", "arrow_type": "float64", "nullable": False},
                {"name": "high", "arrow_type": "float64", "nullable": False},
                {"name": "low", "arrow_type": "float64", "nullable": False},
                {"name": "close", "arrow_type": "float64", "nullable": False},
                {"name": "volume", "arrow_type": "float64", "nullable": False},
                {
                    "name": "native_row_ordinal",
                    "arrow_type": "uint64",
                    "nullable": False,
                },
            ],
        },
        "scratch": {
            "contained_relative_path": "owned-transport/transport.arrow",
            "ownership_token_hash": hashlib.sha256(token.encode()).hexdigest(),
            "exclusive_create": True,
            "writer_closed": True,
            "fsync_completed": True,
            "manifest_schema_hash": "a" * 64,
        },
        "resource_limits": {
            "batch_rows": 8192,
            "python_live_bytes": 67108864,
            "rust_live_bytes": 67108864,
            "native_response_rows": 1,
            "native_response_bytes": len(transport_path.read_bytes()),
        },
        "attempts": [
            {
                "attempt_ordinal": 1,
                "connector_id": "yfinance_python_v1",
                "endpoint_family": "yfinance.download",
                "window": request_identity["window"],
                "symbols": ["QQQ"],
                "price_basis": "split_dividend_adjusted",
                "reason": "initial",
                "outcome": "success",
            }
        ],
        "batches": [
            {
                "sequence": 0,
                "row_count": 1,
                "encoded_bytes": len(transport_path.read_bytes()),
                "source_units": [
                    {"source_unit_id": "QQQ:2024-01", "source_unit_ordinal": 1}
                ],
                "payload_hash": transport_hash,
            }
        ],
        "transport_content_hash": transport_hash,
    }
    manifest_path = owned / "transport-manifest.json"
    manifest_path.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    return manifest_path, manifest


def _request(
    scratch_root: Path, output_root: Path, token: str, manifest_path: Path
) -> dict:
    manifest_hash = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    return {
        "schema_version": "python_connector_ingress_request.v1",
        "transport_manifest": str(manifest_path.relative_to(scratch_root)),
        "expected_provider_id": "yfinance",
        "expected_connector_id": "yfinance_python_v1",
        "expected_stream_role": "execution",
        "expected_request_id": "req-123",
        "expected_canonical_source_id": "execution_1d",
        "expected_transport_content_hash": manifest["transport_content_hash"],
        "expected_manifest_content_hash": manifest_hash,
        "scratch_root": str(scratch_root),
        "ownership_token": token,
        "output_root": str(output_root),
        "destination_name": "canonical.parquet",
        "resource_limits": {"batch_rows": 8192, "rust_live_bytes": 67108864},
        "cancellation": {
            "token_id": "cancel-123",
            "checkpoint": "between_batches_and_source_units",
        },
    }


def test_direct_bridge_rejects_truncated_ipc_and_cleans_owned_scratch(
    tmp_path: Path,
) -> None:
    scratch = tmp_path / "scratch"
    output = tmp_path / "output"
    scratch.mkdir()
    output.mkdir()
    token = "0123456789abcdef0123456789abcdef"
    manifest_path, _manifest = _transport_manifest(scratch, token)
    request = _request(scratch, output, token, manifest_path)

    with pytest.raises(EngineServiceError) as captured:
        _bridge()(request)

    assert captured.value.code == "python_connector_transport_invalid"
    assert not (scratch / "owned-transport").exists()
    assert not list(output.iterdir())


def test_direct_bridge_rejects_scratch_symlink_without_consuming_external_target(
    tmp_path: Path,
) -> None:
    scratch = tmp_path / "scratch"
    output = tmp_path / "output"
    outside = tmp_path / "outside"
    scratch.mkdir()
    output.mkdir()
    outside.mkdir()
    token = "0123456789abcdef0123456789abcdef"
    manifest_path, _manifest = _transport_manifest(scratch, token)
    transport_path = scratch / "owned-transport" / "transport.arrow"
    original = transport_path.read_bytes()
    external_target = outside / "external.arrow"
    external_target.write_bytes(original)
    before_stat = external_target.stat()
    transport_path.unlink()
    try:
        transport_path.symlink_to(external_target)
    except OSError as error:
        pytest.skip(
            "symlink creation unavailable for scratch escape certification: "
            f"{type(error).__name__}: {error}"
        )
    request = _request(scratch, output, token, manifest_path)

    with pytest.raises(EngineServiceError) as captured:
        _bridge()(request)

    assert captured.value.code == "python_connector_scratch_symlink_forbidden"
    assert external_target.read_bytes() == original
    after_stat = external_target.stat()
    assert (after_stat.st_size, after_stat.st_mtime_ns) == (
        before_stat.st_size,
        before_stat.st_mtime_ns,
    )
    assert not list(output.iterdir())


@pytest.mark.parametrize(
    ("field", "value", "error_code"),
    [
        ("expected_provider_id", "futu", "python_connector_provider_identity_mismatch"),
        (
            "expected_connector_id",
            "futu_python_v1",
            "python_connector_identity_mismatch",
        ),
        ("expected_stream_role", "reference", "python_connector_role_mismatch"),
        (
            "expected_transport_content_hash",
            "f" * 64,
            "python_connector_content_hash_mismatch",
        ),
        (
            "expected_manifest_content_hash",
            "f" * 64,
            "python_connector_manifest_hash_mismatch",
        ),
    ],
)
def test_direct_bridge_tamper_fails_before_publish(
    tmp_path: Path,
    field: str,
    value: str,
    error_code: str,
) -> None:
    scratch = tmp_path / "scratch"
    output = tmp_path / "output"
    scratch.mkdir()
    output.mkdir()
    token = "0123456789abcdef0123456789abcdef"
    manifest_path, _manifest = _transport_manifest(scratch, token)
    request = _request(scratch, output, token, manifest_path)
    request[field] = value

    with pytest.raises(EngineServiceError) as captured:
        _bridge()(request)

    assert captured.value.code == error_code
    assert not list(output.iterdir())


def test_python_live_ledger_counts_all_simultaneous_categories() -> None:
    module = importlib.import_module("dataloader.connectors.arrow_ingress")
    ledger = module.PythonLiveByteLedger(limit_bytes=64 * 1024 * 1024)

    ledger.reserve("native_response", 24 * 1024 * 1024)
    ledger.reserve("extracted_values", 16 * 1024 * 1024)
    ledger.reserve("arrow_builder", 16 * 1024 * 1024)
    with pytest.raises(MarketDataContractError) as captured:
        ledger.reserve("ipc_writer", 9 * 1024 * 1024)

    assert captured.value.code == "python_connector_live_byte_limit_exceeded"
    assert ledger.current_bytes == 56 * 1024 * 1024
    assert ledger.peak_bytes == 56 * 1024 * 1024


def test_scratch_owner_uses_unpredictable_tokens_exclusive_create_and_exact_cleanup(
    tmp_path: Path,
) -> None:
    module = importlib.import_module("dataloader.connectors.arrow_ingress")
    first = module.ScratchTransportOwner.create(tmp_path, request_id="req-123")
    second = module.ScratchTransportOwner.create(tmp_path, request_id="req-123")

    assert first.ownership_token != second.ownership_token
    assert len(first.ownership_token) >= 32
    assert first.root != second.root
    assert first.root.parent.resolve() == tmp_path.resolve()
    assert second.root.parent.resolve() == tmp_path.resolve()
    first.cleanup()
    second.cleanup()
    assert not list(tmp_path.iterdir())


def test_progress_is_emitted_only_from_rust_sealed_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = importlib.import_module("dataloader.connectors.arrow_ingress")
    progress: list[dict] = []
    producer_progress = {"semantics": "python_written", "rows": 5}
    rust_progress = {
        "semantics": "rust_validated_and_sealed",
        "validated_batches": 1,
        "validated_rows": 5,
        "through_source_unit_ordinal": 1,
    }

    monkeypatch.setattr(
        module,
        "_produce_transport",
        lambda *_args, **_kwargs: {
            "transport_manifest": "owned/manifest.json",
            "producer_progress": producer_progress,
        },
    )
    monkeypatch.setattr(
        module,
        "run_python_connector_ingress_via_cli",
        lambda _request: {
            "schema_version": "python_connector_ingress_result.v1",
            "trust_state": "rust_validated",
            "status": "sealed",
            "progress": rust_progress,
        },
    )

    result = module.run_python_arrow_ingress(
        _request_payload_for_runtime(),
        scratch_root=tmp_path / "scratch",
        output_root=tmp_path / "output",
        adapter=object(),
        cancellation_check=lambda: False,
        progress_callback=progress.append,
    )

    assert result["trust_state"] == "rust_validated"
    assert progress == [rust_progress]


def _request_payload_for_runtime() -> dict:
    return {
        "schema_version": "python_connector_request.v1",
        "request_id": "req-123",
        "provider_id": "yfinance",
        "connector_id": "yfinance_python_v1",
        "stream_role": "execution",
        "window": {
            "start": "2024-01-01T00:00:00Z",
            "end_exclusive": "2024-02-01T00:00:00Z",
            "boundary": "left_closed_right_open",
        },
        "symbols": ["QQQ"],
        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
        "price_basis": "split_dividend_adjusted",
        "source_calendar_id": "XNYS",
        "native_timezone": "America/New_York",
        "session_windows": [
            {
                "session_label": "2024-01-02",
                "open_timestamp": "2024-01-02T14:30:00Z",
                "close_timestamp": "2024-01-02T21:00:00Z",
            }
        ],
    }


# Imported late so the structural RED remains importable before the shared module exists.
from dataloader.market_data_loader import MarketDataContractError  # noqa: E402
