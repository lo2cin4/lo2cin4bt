"""RED contract for preserving legacy XLS through the single spreadsheet connector."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import openpyxl
import pyarrow.ipc as ipc
import pytest
import xlwt

from runtime_contracts.provider_authority import MarketDataContractError


REPO_ROOT = Path(__file__).resolve().parents[1]
TARGET_AUTHORITY_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "provider-connector-authority-v1.example.json"
)


def _request(path: Path) -> dict[str, Any]:
    return {
        "schema_version": "python_connector_request.v1",
        "request_id": "legacy-xls-request",
        "provider_id": "xlsx",
        "connector_id": "xlsx_python_v1",
        "stream_role": "execution",
        "window": {
            "start": "2024-01-01T00:00:00Z",
            "end_exclusive": "2024-01-04T00:00:00Z",
            "boundary": "left_closed_right_open",
        },
        "symbols": ["QQQ"],
        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
        "price_basis": "raw",
        "source_calendar_id": "XNYS",
        "native_timezone": "America/New_York",
        "availability_assumption": None,
        "feature_id": None,
        "provider_options": {"path": str(path), "sheet": "prices"},
    }


def _write_fixture(path: Path) -> None:
    workbook = xlwt.Workbook()
    sheet = workbook.add_sheet("prices")
    for column, value in enumerate(("Time", "QQQ")):
        sheet.write(0, column, value)
    for row, (date, close) in enumerate(
        (("2024-01-02", 100.0), ("2024-01-03", 101.0)),
        start=1,
    ):
        sheet.write(row, 0, date)
        sheet.write(row, 1, close)
    workbook.save(str(path))


def _write_reference_xlsx(path: Path) -> None:
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "reference"
    sheet.append(("event_timestamp", "available_timestamp", "value"))
    sheet.append(("2024-01-02", "2024-01-02T07:00:00Z", 100.0))
    sheet.append(("2024-01-03", "2024-01-03T07:00:00Z", 101.0))
    workbook.save(path)


def _reference_request(path: Path) -> dict[str, Any]:
    return {
        "schema_version": "python_connector_request.v1",
        "request_id": "xlsx-reference-request",
        "provider_id": "xlsx",
        "connector_id": "xlsx_python_v1",
        "stream_role": "reference",
        "canonical_source_id": "local_direction",
        "window": {
            "start": "2024-01-01T00:00:00Z",
            "end_exclusive": "2024-01-04T00:00:00Z",
            "boundary": "left_closed_right_open",
        },
        "symbols": ["LOCAL_DIRECTION"],
        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
        "price_basis": "raw",
        "source_calendar_id": "XKRX",
        "native_timezone": "Asia/Seoul",
        "availability_assumption": {
            "model": "explicit_column",
            "lag": "PT0S",
            "lag_semantics": "not_applicable_explicit_column",
            "identity_component": "explicit_available_time",
            "event_time_field": "native_event_key",
            "available_time_field": "native_available_key",
        },
        "feature_id": "local_direction",
        "provider_options": {
            "path": str(path),
            "sheet": "reference",
            "event_time_column": "event_timestamp",
            "available_time_column": "available_timestamp",
            "value_column": "value",
        },
    }


def test_target_blueprint_keeps_xls_on_the_single_spreadsheet_connector() -> None:
    target = json.loads(TARGET_AUTHORITY_PATH.read_text(encoding="utf-8"))

    assert ".xls" in target["aliases"]
    assert ".xlsx" in target["aliases"]
    assert target["connectors"]["xlsx"]["certified_source_selectors"] == [
        ".xls",
        ".xlsx",
    ]
    assert not any(
        item["status"] == "blocked"
        for item in target.get("activation_prerequisites", [])
        if item["prerequisite_id"] == "legacy_xls_public_contract_resolution"
    )


def test_xls_is_read_by_the_same_bounded_connector_and_publishes_no_dataframe(
    tmp_path: Path,
) -> None:
    from dataloader.connectors import xlsx_connector

    source = tmp_path / "prices.xls"
    _write_fixture(source)

    result = xlsx_connector.produce_transport(
        _request(source),
        scratch_root=tmp_path / "scratch",
        cancellation_check=lambda: False,
    )

    assert result["connector_id"] == "xlsx_python_v1"
    assert result["resource_usage"]["max_native_response_rows"] == 2
    assert result["resource_usage"]["max_native_response_bytes"] > 0
    assert result["attempts"][0]["endpoint_family"] == "xlrd.on_demand_rows"


def test_oversized_xls_fails_before_parser_and_publishes_nothing(
    tmp_path: Path,
) -> None:
    from dataloader.connectors import xlsx_connector

    source = tmp_path / "too-large.xls"
    source.write_bytes(b"0" * (xlsx_connector.MAX_XLS_SOURCE_BYTES + 1))
    with pytest.raises(MarketDataContractError) as captured:
        xlsx_connector.produce_transport(
            _request(source),
            scratch_root=tmp_path / "scratch",
            cancellation_check=lambda: False,
        )

    assert captured.value.code == "spreadsheet_native_file_limit_exceeded"
    assert not list((tmp_path / "scratch").glob("**/*.arrow"))


def test_xlsx_reference_transport_preserves_explicit_available_timestamp(
    tmp_path: Path,
) -> None:
    from dataloader.connectors import xlsx_connector

    source = tmp_path / "reference.xlsx"
    _write_reference_xlsx(source)
    result = xlsx_connector.produce_transport(
        _reference_request(source),
        scratch_root=tmp_path / "scratch",
        cancellation_check=lambda: False,
    )

    transport = tmp_path / "scratch" / result["transport_manifest"]
    manifest = json.loads(transport.read_text(encoding="utf-8"))
    arrow_path = tmp_path / "scratch" / manifest["scratch"]["contained_relative_path"]
    with arrow_path.open("rb") as handle:
        rows = ipc.open_stream(handle).read_all().to_pylist()

    assert manifest["request_identity"]["availability_assumption"]["model"] == (
        "explicit_column"
    )
    assert [row["native_available_key"] for row in rows] == [
        "2024-01-02T07:00:00Z",
        "2024-01-03T07:00:00Z",
    ]
    assert [row["value"] for row in rows] == [100.0, 101.0]


def test_v3_local_xlsx_reference_uses_xlsx_connector_and_rust_seal(
    tmp_path: Path,
) -> None:
    from dataloader.market_data_loader import (
        IngressHandoffMetadataBudget,
        MultiAssetMarketDataLoader,
    )

    source = tmp_path / "reference.xlsx"
    _write_reference_xlsx(source)
    feature = json.loads(
        (
            REPO_ROOT
            / "backtester"
            / "contracts"
            / "runtime"
            / "examples"
            / "external-feature-time-local-file-v1.example.json"
        ).read_text(encoding="utf-8")
    )
    feature["feature_id"] = "local_direction"
    feature["source"].update({"path": str(source), "sheet": "reference"})
    loader = MultiAssetMarketDataLoader(repo_root=REPO_ROOT)
    owned_roots: list[Path] = []
    try:
        descriptor = loader._collect_v3_file_reference_descriptor(  # noqa: SLF001
            feature=feature,
            config_file_path=None,
            window={
                "start": "2024-01-01T00:00:00Z",
                "end_exclusive": "2024-01-04T00:00:00Z",
                "boundary": "left_closed_right_open",
            },
            execution_calendar_id="XNYS",
            execution_session_windows=[],
            cancellation_check=lambda: False,
            observer=IngressHandoffMetadataBudget(
                max_rows=8192, max_encoded_bytes=64 * 1024 * 1024
            ),
            owned_roots=owned_roots,
        )

        assert descriptor["connector_id"] == "xlsx_python_v1"
        assert descriptor["source_identity"]["source_kind"] == "local_file"
        assert descriptor["feature_spec"]["feature_id"] == "local_direction"
        assert (
            Path(descriptor["artifact_root"]) / descriptor["artifact_relative_path"]
        ).is_file()
    finally:
        loader._cleanup_v3_ingress_roots(owned_roots)  # noqa: SLF001
