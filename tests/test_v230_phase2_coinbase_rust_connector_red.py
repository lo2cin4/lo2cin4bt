"""TDD RED contract for the Coinbase Rust connector vertical slice.

The two authority tests are executable now.  The remaining tests are strict
xfail design gates: they deliberately fail until the single Rust Coinbase
connector and its bridge are implemented.  They do not call Coinbase or add a
network dependency to the repository.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ROOT = REPO_ROOT / "backtester" / "contracts" / "runtime"
ACTIVE_AUTHORITY = RUNTIME_ROOT / "provider-connector-authority-v1.json"
TARGET_AUTHORITY = (
    RUNTIME_ROOT / "examples" / "provider-connector-authority-v1.example.json"
)
COINBASE_RUST_SOURCE = (
    REPO_ROOT / "rust" / "lo2cin4bt_core" / "src" / "coinbase_market_data_ingress.rs"
)


def _json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _coinbase_rust_source(gap_code: str) -> str:
    if not COINBASE_RUST_SOURCE.is_file():
        pytest.fail(f"{gap_code}: Coinbase Rust connector source is not implemented")
    return COINBASE_RUST_SOURCE.read_text(encoding="utf-8")


def _assert_markers(source: str, gap_code: str, *markers: str) -> None:
    missing = [marker for marker in markers if marker not in source]
    if missing:
        pytest.fail(f"{gap_code}: missing connector contract markers {missing}")


def test_coinbase_target_blueprint_declares_one_rust_arrow_authority() -> None:
    target = _json(TARGET_AUTHORITY)
    connector = target["connectors"]["coinbase"]

    assert target["registry_role"] == "target_blueprint"
    assert target["migration_policy"] == "atomic_cutover"
    assert target["fallback_policy"] == "forbidden"
    assert connector == {
        "source_kind": "provider",
        "connector_id": "coinbase_rust_v1",
        "language": "rust",
        "output_contract": "market_data_ingress_batch.v1",
        "transport_shape": "arrow_record_batch",
        "supported_scopes": ["execution", "reference"],
        "activation_state": "target",
        "executable_authority_count": 1,
    }


def test_coinbase_active_runtime_uses_the_atomic_rust_authority() -> None:
    active = _json(ACTIVE_AUTHORITY)
    connector = active["connectors"]["coinbase"]

    assert active["registry_role"] == "active_runtime"
    assert active["bundle_contract"] == "market_data_bundle.v3"
    assert connector["connector_id"] == "coinbase_rust_v1"
    assert connector["language"] == "rust"
    assert connector["output_contract"] == "market_data_ingress_batch.v1"
    assert connector["transport_shape"] == "arrow_record_batch"
    assert connector["supported_scopes"] == ["execution", "reference"]
    assert connector["activation_state"] == "active"
    assert connector["executable_authority_count"] == 1

    loader_source = (REPO_ROOT / "dataloader" / "market_data_loader.py").read_text(
        encoding="utf-8"
    )
    # The public facade is provider-neutral; the registry is the sole place
    # that selects Coinbase's active Rust connector.
    assert "coinbase_rust_v1" not in loader_source
    assert "_download_coinbase" not in loader_source


def test_coinbase_rust_plans_300_candle_pages_with_half_open_overlap() -> None:
    source = _coinbase_rust_source("V230_GAP_COINBASE_RUST_PAGINATION")
    _assert_markers(
        source,
        "V230_GAP_COINBASE_RUST_PAGINATION",
        "pub fn plan_coinbase_candle_windows",
        "MAX_CANDLES_PER_REQUEST: usize = 300",
        "left_closed_right_open",
        "overlap_bars",
        "advance_bars",
    )


def test_coinbase_rust_uses_utc_1m_mapping_and_exact_six_field_payload() -> None:
    source = _coinbase_rust_source("V230_GAP_COINBASE_RUST_TIME_AND_PAYLOAD")
    _assert_markers(
        source,
        "V230_GAP_COINBASE_RUST_TIME_AND_PAYLOAD",
        "COINBASE_CANDLE_FIELDS",
        '"timestamp"',
        '"low"',
        '"high"',
        '"open"',
        '"close"',
        '"volume"',
        "60",
        "300",
        "900",
        "3600",
        "21600",
        "86400",
        "DateTime<Utc>",
    )


def test_coinbase_rust_classifies_http_shape_and_status_errors() -> None:
    source = _coinbase_rust_source("V230_GAP_COINBASE_RUST_HTTP_ERRORS")
    _assert_markers(
        source,
        "V230_GAP_COINBASE_RUST_HTTP_ERRORS",
        "CoinbaseHttpError",
        "coinbase_http_bad_request",
        "coinbase_http_not_found",
        "coinbase_http_rate_limited",
        "coinbase_http_server_error",
        "coinbase_candle_payload_invalid",
        "raise_for_status",
    )


def test_coinbase_rust_rate_limit_retry_is_bounded_same_endpoint_only() -> None:
    source = _coinbase_rust_source("V230_GAP_COINBASE_RUST_RATE_LIMIT_POLICY")
    _assert_markers(
        source,
        "V230_GAP_COINBASE_RUST_RATE_LIMIT_POLICY",
        "Retry-After",
        "max_attempts",
        "attempt_ledger",
        "same endpoint",
        "coinbase_retry_exhausted",
    )


def test_coinbase_rust_cancel_and_progress_are_batch_checkpoints() -> None:
    source = _coinbase_rust_source("V230_GAP_COINBASE_RUST_CANCEL_PROGRESS")
    _assert_markers(
        source,
        "V230_GAP_COINBASE_RUST_CANCEL_PROGRESS",
        "run_coinbase_market_data_ingress_with_observer",
        "between_batches",
        "cancellation",
        "coinbase canceled",
        "through_timestamp",
        "pages_completed",
        "rust_validated_and_sealed",
    )


def test_coinbase_rust_streams_pages_under_shared_resource_limits() -> None:
    source = _coinbase_rust_source("V230_GAP_COINBASE_RUST_RESOURCE_BOUNDARY")
    _assert_markers(
        source,
        "V230_GAP_COINBASE_RUST_RESOURCE_BOUNDARY",
        "8192",
        "64 * 1024 * 1024",
        "peak_live_bytes",
        "reserve",
        "release",
        "no whole history",
    )


def test_coinbase_rust_emits_shared_arrow_identity_and_atomic_seal() -> None:
    source = _coinbase_rust_source("V230_GAP_COINBASE_RUST_ARROW_IDENTITY")
    _assert_markers(
        source,
        "V230_GAP_COINBASE_RUST_ARROW_IDENTITY",
        "market_data_ingress_batch.v1",
        "lo2cin4bt.market_data_ingress_batch.v1",
        "coinbase_rust_v1",
        '"provider_id"',
        '"connector_id"',
        "source_identity",
        "logical_rows_hash",
        "atomic_publish",
    )
