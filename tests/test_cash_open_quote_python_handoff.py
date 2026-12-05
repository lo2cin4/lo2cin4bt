"""Pure-Python contract tests for explicit v3 open-quote artifact handoff."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from dataloader.atomic_ingress_handoff import (
    _validate_v3_atomic_ingress_payload,
    materialize_v3_atomic_ingress_seal_request,
)
from dataloader.market_data_bundle import build_v3_atomic_draft_manifest
from dataloader.market_data_loader import build_v3_atomic_ingress_seal_request
from dataloader.market_data_loader_support import MarketDataContractError


def _descriptor(
    root: Path, *, role: str, path: str, token: str, source_identity: dict[str, str]
) -> dict[str, Any]:
    content_hash = (token.encode("utf-8").hex() + "0" * 64)[:64]
    common: dict[str, Any] = {
        "artifact_root": str(root.resolve()),
        "artifact_relative_path": path,
        "content_hash": content_hash,
        "metadata_accounting": {
            "reserved_rows": 1,
            "reserved_encoded_bytes": 1024,
            "reservation_phase": "before_python_materialization",
        },
        "source_identity": source_identity,
        "session_windows": [
            {
                "session_label": "2024-07-03",
                "open_timestamp": "2024-07-03T13:30:00Z",
                "close_timestamp": "2024-07-03T17:00:00Z",
            }
        ],
        "calendar_rules_version": "synthetic-calendar-v1",
    }
    if role == "quote":
        common.update(
            {
                "connector_id": "synthetic-open-quote-v1",
                "provider_id": "synthetic-fixture",
                "capability": {
                    "ownership_token": token,
                    "allocator_root": str(root.resolve()),
                    "artifact_relative_path": path,
                    "expected_hash": content_hash,
                },
            }
        )
    else:
        common.update(
            {
                "connector_id": f"synthetic-{role}-v1",
                "capability": {
                    "schema_version": "loader_artifact_capability.v1",
                    "ownership_token": f"loader-cap-{token}",
                    "allocator_root": str(root.resolve()),
                    "artifact_relative_path": path,
                    "expected_hash": content_hash,
                    "stream_role": "execution",
                    "canonical_source_id": role,
                    "cleanup_authority": "exact_allocator_issued_root_only",
                },
            }
        )
        if role == "execution":
            common.update(
                {
                    "provider_id": "synthetic-fixture",
                    "source_identity": {
                        "schema_version": "connector_source_identity.v1",
                        "stream_role": "execution",
                        "source_kind": "provider_bars",
                        "canonical_source_id": "execution_1d",
                        "provider_id": "synthetic-fixture",
                        "connector_id": "synthetic-execution-v1",
                    },
                }
            )
    return common


def _spec() -> dict[str, Any]:
    return {
        "symbols": ["SNDK"],
        "adjustment_policy": "raw_tradable",
        "session_model": {"calendar_id": "XNYS", "timezone": "America/New_York"},
        "execution_stream": {
            "stream_id": "execution_1d",
            "session_scope": "regular",
            "bar_spec": {"step": 1, "unit": "day"},
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
            },
        },
        "external_features": [],
    }


def _atomic_request(root: Path, *, include_quote: bool = True) -> dict[str, Any]:
    execution = _descriptor(
        root,
        role="execution",
        path="tables/execution_rows.parquet",
        token="execution",
        source_identity={},
    )
    cash = _descriptor(
        root,
        role="cash",
        path="tables/cash_execution_evidence.parquet",
        token="cash-capacity",
        source_identity={"kind": "cash_execution_evidence", "id": "synthetic-SNDK-capacity"},
    )
    quote = _descriptor(
        root,
        role="quote",
        path="tables/cash_open_quote_evidence.parquet",
        token="synthetic-open-quotes",
        source_identity={"kind": "synthetic_open_quote", "id": "synthetic-SNDK-2024-07-03"},
    )
    request: dict[str, Any] = {
        "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": execution,
        "reference_artifacts": [],
        "cash_evidence_artifact": cash,
        "aggregate_metadata": {
            # CashEvidence is tied to the execution reservation but contributes
            # encoded bytes only; the aggregate row budget covers execution,
            # references, and the optional quote artifact.
            "reserved_rows": 1 + int(include_quote),
            "reserved_encoded_bytes": 2048 + 1024 * int(include_quote),
            "max_rows": 32768,
            "max_encoded_bytes": 67108864,
            "reservation_mode": "streaming_before_materialize",
        },
    }
    if include_quote:
        request["cash_open_quote_artifact"] = quote
    return request


def test_explicit_null_quote_artifact_is_rejected(tmp_path: Path) -> None:
    request = _atomic_request(tmp_path)
    request["cash_open_quote_artifact"] = None

    with pytest.raises(MarketDataContractError) as raised:
        materialize_v3_atomic_ingress_seal_request(request)

    assert getattr(raised.value, "code", None) == "ingress_artifact_descriptor_invalid"


def test_quote_descriptor_path_must_match_its_owned_table_capability(
    tmp_path: Path,
) -> None:
    request = _atomic_request(tmp_path)
    request["cash_open_quote_artifact"]["capability"][
        "artifact_relative_path"
    ] = "tables/another_quote.parquet"

    with pytest.raises(MarketDataContractError) as raised:
        materialize_v3_atomic_ingress_seal_request(request)

    assert getattr(raised.value, "code", None) == "ingress_artifact_capability_mismatch"


def test_quote_artifact_requires_cash_capacity_sidecar(tmp_path: Path) -> None:
    request = _atomic_request(tmp_path)
    request.pop("cash_evidence_artifact")
    request["aggregate_metadata"]["reserved_rows"] = 2
    request["aggregate_metadata"]["reserved_encoded_bytes"] = 2048

    with pytest.raises(MarketDataContractError) as raised:
        materialize_v3_atomic_ingress_seal_request(request)

    assert getattr(raised.value, "code", None) == "cash_open_quote_requires_cash_evidence"


def test_cash_v2_handoff_keeps_parent_row_budget_and_counts_encoded_bytes(
    tmp_path: Path,
) -> None:
    request = _atomic_request(tmp_path, include_quote=False)
    request["cash_evidence_artifact"][
        "evidence_schema_version"
    ] = "cash_execution_evidence.v2"
    materialized = materialize_v3_atomic_ingress_seal_request(
        build_v3_atomic_ingress_seal_request(request)
    )

    assert materialized["cash_evidence_artifact"]["evidence_schema_version"] == (
        "cash_execution_evidence.v2"
    )
    assert materialized["aggregate_metadata"]["reserved_rows"] == 1
    assert materialized["aggregate_metadata"]["reserved_encoded_bytes"] == 2048

    request["cash_evidence_artifact"]["metadata_accounting"]["reserved_rows"] = 2
    with pytest.raises(MarketDataContractError) as raised:
        materialize_v3_atomic_ingress_seal_request(
            build_v3_atomic_ingress_seal_request(request)
        )
    assert getattr(raised.value, "code", None) == (
        "cash_evidence_execution_row_reservation_mismatch"
    )


def test_fractional_quote_row_reservation_is_rejected_with_typed_error(
    tmp_path: Path,
) -> None:
    request = _atomic_request(tmp_path)
    request["cash_open_quote_artifact"]["metadata_accounting"][
        "reserved_rows"
    ] = 1.5

    with pytest.raises(MarketDataContractError):
        materialize_v3_atomic_ingress_seal_request(request)


def test_numeric_string_aggregate_reservation_is_rejected_with_typed_error(
    tmp_path: Path,
) -> None:
    request = _atomic_request(tmp_path)
    request["aggregate_metadata"]["reserved_rows"] = "2"

    with pytest.raises(MarketDataContractError):
        materialize_v3_atomic_ingress_seal_request(request)


def test_explicit_quote_artifact_flows_into_v3_atomic_request_and_draft_current(tmp_path: Path) -> None:
    raw_request = _current_atomic_request(tmp_path)
    request = build_v3_atomic_ingress_seal_request(raw_request)
    materialized = materialize_v3_atomic_ingress_seal_request(request)
    _validate_v3_atomic_ingress_payload(materialized)

    draft = build_v3_atomic_draft_manifest(_spec(), materialized)
    quote = raw_request["cash_open_quote_artifact"]
    assert materialized["cash_open_quote_artifact"] == quote
    assert draft["tables"]["cash_open_quote_evidence"]["path"] == quote[
        "artifact_relative_path"
    ]
    assert draft["tables"]["cash_open_quote_evidence"]["role"] == (
        "cash_open_quote_evidence_v1"
    )
    assert draft["tables"]["cash_open_quote_evidence"]["row_count"] == 1
    assert "cash_open_quote_evidence" in draft["lineage"]["source_units"]


def test_quote_artifact_omission_preserves_ordinary_v3_shape_current(tmp_path: Path) -> None:
    raw_request = _current_atomic_request(tmp_path, include_quote=False)
    request = build_v3_atomic_ingress_seal_request(raw_request)
    materialized = materialize_v3_atomic_ingress_seal_request(request)
    _validate_v3_atomic_ingress_payload(materialized)

    draft = build_v3_atomic_draft_manifest(_spec(), materialized)
    assert "cash_open_quote_artifact" not in materialized
    assert "cash_open_quote_evidence" not in draft["tables"]
    assert "cash_open_quote_evidence" not in draft["lineage"]["source_units"]


def test_daily_execution_bar_descriptor_does_not_synthesize_quote_evidence_current(
    tmp_path: Path,
) -> None:
    request = _current_atomic_request(tmp_path, include_quote=False)
    request["execution_artifact"]["source_identity"] = {
        "schema_version": "connector_source_identity.v1",
        "stream_role": "execution",
        "source_kind": "provider_bars",
        "canonical_source_id": "execution_1d",
        "provider_id": "synthetic-fixture",
        "connector_id": "synthetic-execution-v1",
    }
    daily_spec = _spec()
    daily_spec["execution_stream"]["bar_spec"] = {"step": 1, "unit": "day"}
    daily_spec["execution_stream"]["timestamp_semantics"] = {
        "timestamp_convention": "bar_close",
        "interval_boundary": "left_open_right_closed",
        "availability_policy": "bar_close",
    }

    materialized = materialize_v3_atomic_ingress_seal_request(
        build_v3_atomic_ingress_seal_request(request)
    )
    _validate_v3_atomic_ingress_payload(materialized)
    draft = build_v3_atomic_draft_manifest(daily_spec, materialized)

    assert "cash_open_quote_artifact" not in materialized
    assert "cash_open_quote_evidence" not in draft["tables"]
    assert "cash_open_quote_evidence" not in draft["lineage"]["source_units"]


@pytest.mark.parametrize(
    ("schema_version", "expected_role", "expected_price_fields"),
    [
        (None, "cash_execution_evidence", ["raw_price_atoms"]),
        (
            "cash_execution_evidence.v2",
            "cash_execution_evidence_v2",
            ["open_price_atoms", "close_price_atoms"],
        ),
    ],
)
def test_cash_evidence_schema_version_selects_manifest_role_without_changing_table_id_current(
    tmp_path: Path,
    schema_version: str | None,
    expected_role: str,
    expected_price_fields: list[str],
) -> None:
    request = _current_atomic_request(tmp_path, include_quote=False)
    if schema_version is not None:
        request["cash_evidence_artifact"]["evidence_schema_version"] = schema_version

    materialized = materialize_v3_atomic_ingress_seal_request(
        build_v3_atomic_ingress_seal_request(request)
    )
    _validate_v3_atomic_ingress_payload(materialized)
    draft = build_v3_atomic_draft_manifest(_spec(), materialized)
    table = draft["tables"]["cash_execution_evidence"]

    assert table["table_id"] == "cash_execution_evidence"
    assert table["role"] == expected_role
    assert [
        field["name"]
        for field in table["ordered_fields"]
        if "price_atoms" in field["name"]
    ] == expected_price_fields


def _current_atomic_request(root: Path, *, include_quote: bool = True) -> dict[str, Any]:
    request = _atomic_request(root, include_quote=include_quote)
    request["aggregate_metadata"]["max_rows"] = 65_536
    return request
