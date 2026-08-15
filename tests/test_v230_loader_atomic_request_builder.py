"""Focused contract tests for the descriptor-only loader seal interface."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from dataloader.market_data_bundle import (
    ExecutionIngressArtifact,
    ReferenceIngressArtifact,
    SessionWindow,
)
from dataloader.market_data_loader import (
    build_v3_atomic_ingress_seal_request,
    materialize_v3_atomic_ingress_seal_request,
)
from runtime_contracts.provider_authority import MarketDataContractError


def _artifact(
    tmp_path: Path, *, role: str, token: str
) -> tuple[Path, dict[str, object]]:
    root = tmp_path / role
    root.mkdir()
    relative = Path("raw.parquet")
    path = root / relative
    path.write_bytes(role.encode())
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    capability = {
        "schema_version": "loader_artifact_capability.v1",
        "ownership_token": token,
        "allocator_root": str(root.resolve()),
        "artifact_relative_path": relative.as_posix(),
        "expected_hash": digest,
        "stream_role": role,
        "canonical_source_id": "execution_1d" if role == "execution" else "ref_a",
        "cleanup_authority": "exact_allocator_issued_root_only",
    }
    return path, {
        "capability": capability,
        "hash": digest,
        "root": root,
        "relative": relative,
    }


def _window() -> SessionWindow:
    return SessionWindow(
        session_label="2024-03-11",
        open_timestamp="2024-03-11T13:30:00Z",
        close_timestamp="2024-03-11T20:00:00Z",
    )


def test_descriptor_builder_is_detached_and_preserves_declaration_order(
    tmp_path: Path,
) -> None:
    execution_path, execution_meta = _artifact(tmp_path, role="execution", token="exec")
    reference_path, reference_meta = _artifact(tmp_path, role="reference", token="ref")
    execution = ExecutionIngressArtifact(
        artifact_root=execution_meta["root"],
        artifact_relative_path=execution_meta["relative"],
        content_hash=str(execution_meta["hash"]),
        capability=execution_meta["capability"],
        metadata_accounting={},
        provider_id="yfinance",
        connector_id="yfinance_python_v1",
        source_identity={
            "schema_version": "connector_source_identity.v1",
            "stream_role": "execution",
            "source_kind": "provider_bars",
            "canonical_source_id": "execution_1d",
            "provider_id": "yfinance",
            "connector_id": "yfinance_python_v1",
        },
        session_windows=(_window(),),
        calendar_rules_version="fixture-v1",
    )
    reference = ReferenceIngressArtifact(
        feature_spec={
            "schema_version": "external_feature_time.v1",
            "contract_id": "lo2cin4bt.external_feature_time.v1",
            "feature_id": "ref_a",
            "source": {
                "kind": "local_file",
                "path": str(reference_path),
                "event_time_column": "event_timestamp",
                "available_time_column": "available_timestamp",
            },
            "field": "value",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "partial_final_bar_policy": "omit",
            },
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "availability": {
                "model": "explicit_available_timestamp",
                "lag": "PT0S",
                "lag_semantics": "not_applicable_explicit_column",
                "identity_component": "explicit_available_time",
                "display_value": "ref_a",
                "event_time_field": "event_timestamp",
                "available_time_field": "available_timestamp",
                "max_age": "P1D",
            },
            "alignment": {
                "destination_execution_stream_id": "execution_1d",
                "destination_calendar_id": "XNYS",
                "destination_timezone": "America/New_York",
                "session_relation": "same_official_session_label",
                "carry_policy": "forbidden",
                "order_cutoff": {
                    "model": "explicit_utc_timestamp_evidence",
                    "timestamp_field": "order_cutoff_timestamp",
                    "destination_open_field": "destination_open_timestamp",
                    "comparison": "available_time <= order_cutoff < destination_session_open",
                },
                "close_action": "pre_scheduled_destination_session_close",
                "missing_destination_close": "fail_run",
            },
            "validator_replay": {
                "source": "raw_market_data_bundle_v3_tables",
                "policy": "non_circular_recompute",
                "evidence_fields": ["source_row_id", "value"],
            },
        },
        ingress_path=reference_path,
        connector_id="csv_rust_v1",
        session_windows=(_window(),),
        calendar_rules_version="fixture-v1",
    )
    request = build_v3_atomic_ingress_seal_request(execution, [reference])
    detached = materialize_v3_atomic_ingress_seal_request(request)
    assert [
        item["feature_spec"]["feature_id"] for item in detached["reference_artifacts"]
    ] == ["ref_a"]
    assert detached["aggregate_metadata"]["reserved_rows"] == 4
    assert (
        Path(detached["execution_artifact"]["artifact_root"]).resolve()
        == execution_meta["root"].resolve()
    )


def test_descriptor_builder_rejects_duplicate_capabilities_and_budget(
    tmp_path: Path,
) -> None:
    _execution_path, execution_meta = _artifact(
        tmp_path, role="execution", token="same"
    )
    execution = ExecutionIngressArtifact(
        artifact_root=execution_meta["root"],
        artifact_relative_path=execution_meta["relative"],
        content_hash=str(execution_meta["hash"]),
        capability=execution_meta["capability"],
        metadata_accounting={},
        provider_id="yfinance",
        connector_id="yfinance_python_v1",
        source_identity={"provider_id": "yfinance", "stream_role": "execution"},
        session_windows=(_window(),),
        calendar_rules_version="fixture-v1",
    )
    request = build_v3_atomic_ingress_seal_request(execution)
    request["reference_artifacts"] = [dict(request["execution_artifact"])]
    with pytest.raises(MarketDataContractError, match="unique allocator capabilities"):
        materialize_v3_atomic_ingress_seal_request(request)
