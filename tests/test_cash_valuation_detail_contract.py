from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.api.cash_valuation_detail_contract import (
    CashValuationDetailContractService,
    CashValuationDetailError,
)
from app.runtime.result_package import ResultPackageStore
from app.runtime.registry import AppRegistry
from runtime_contracts.windows_path_io import io_path
from utils.filename_utils import artifact_run_id_from_canonical_id


RUN_ID = "cash-api-run"
CANDIDATE_ID = "cash:single_backtest:base"
REQUEST_ID = "request-api-1"
REQUEST_HASH = "a" * 64
SOURCE_BUNDLE_ID = "bundle-api-1"
SOURCE_CONTENT_HASH = "b" * 64


def _valuation_row(index: int) -> dict[str, str]:
    return {
        "stable_mark_event_id": f"request-api-1::valuation_mark:{index}:source-{index}",
        "source_row_id": f"source-{index}",
        "source_identity": "provider:fixture:SNDK:raw",
        "event_time_ns": str(1_720_209_600_000_000_000 + index),
        "available_time_ns": str(1_720_209_601_000_000_000 + index),
        "sequence_decimal": str(index + 1),
        "mark_price_atoms": "10",
        "cash_atoms": "1000",
        "position_quantity_atoms": "2",
        "position_basis_atoms": "20",
        "entry_fee_pool_atoms": "0",
        "market_value_atoms": "20",
        "unrealized_atoms": "0",
        "nav_atoms": "1020",
        "currency": "USD",
        "currency_source_identity": "resolver:fixture:SNDK:USD",
        "price_scale": "0",
        "price_basis": "raw_tradable",
        "corporate_action_status": "none",
    }


def _publish_valuation(
    root: Path,
    *,
    row_count: int = 3,
    nav_status: str = "available",
    candidate_id: str = CANDIDATE_ID,
    request_id: str = REQUEST_ID,
    source_content_hash: str = SOURCE_CONTENT_HASH,
    series_source_content_hash: str | None = None,
    series_request_id: str | None = None,
    series_manifest_overrides: dict[str, object] | None = None,
    series_manifest_record_schema: str = "cash_valuation_series_manifest.v1",
    summary_manifest_overrides: dict[str, object] | None = None,
) -> tuple[ResultPackageStore, Path, Path, Path, Path]:
    store = ResultPackageStore(root)
    managed = root / "managed_artifacts" / "cash"
    managed.mkdir(parents=True, exist_ok=True)
    series_path = managed / "cash_valuation_series.v1.parquet"
    series_manifest_path = managed / "cash_valuation_series.v1.manifest.json"
    summary_path = managed / "cash_valuation_result.v1.json"
    summary_manifest_path = managed / "cash_valuation_result.v1.manifest.json"

    rows = [_valuation_row(index) for index in range(row_count)]
    pq.write_table(pa.Table.from_pylist(rows), series_path, row_group_size=1)
    series_digest = hashlib.sha256(series_path.read_bytes()).hexdigest()
    observed = row_count
    expected = row_count if nav_status == "available" else row_count + 1
    series_manifest = {
        "schema_version": "cash_valuation_series.v1",
        "run_id": artifact_run_id_from_canonical_id(candidate_id),
        "candidate_id": candidate_id,
        "request_id": series_request_id or request_id,
        "request_hash": REQUEST_HASH,
        "source_bundle_id": SOURCE_BUNDLE_ID,
        "source_content_hash": series_source_content_hash or source_content_hash,
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "series_complete": nav_status == "available",
        "expected_mark_count": expected,
        "observed_mark_count": observed,
        "row_count": row_count,
        "artifact_file_sha256": series_digest,
        "artifact_path": str(series_path),
    }
    series_manifest.update(series_manifest_overrides or {})
    series_manifest_bytes = json.dumps(
        series_manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    series_manifest_path.write_bytes(series_manifest_bytes)
    series_manifest_digest = hashlib.sha256(series_manifest_bytes).hexdigest()

    summary = {
        "schema_version": "cash_valuation_result.v1",
        "result_type": "cash_valuation",
        "candidate_id": candidate_id,
        "request_id": request_id,
        "request_hash": REQUEST_HASH,
        "source_bundle_id": SOURCE_BUNDLE_ID,
        "source_content_hash": source_content_hash,
        "currency": "USD",
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "nav_status": nav_status,
        "series_complete": nav_status == "available",
        "expected_mark_count": str(expected),
        "observed_mark_count": str(observed),
        "window_start": "2026-09-01",
        "window_end": "2026-09-03",
        "final_nav_atoms": "1020" if nav_status == "available" else None,
        "terminal_position_open": True,
        "terminal_liquidation": False,
        "performance_claims": False,
        "total_return_status": "unavailable",
        "unavailable_reason": None if nav_status == "available" else "required_mark_unavailable",
        "artifacts": {
            "valuation_series": {
                "schema_version": "cash_valuation_series.v1",
                "sha256": series_digest,
                "manifest_sha256": series_manifest_digest,
                "row_count": str(row_count),
            }
        },
    }
    summary_bytes = json.dumps(
        summary, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    summary_path.write_bytes(summary_bytes)
    summary_digest = "sha256:" + hashlib.sha256(summary_bytes).hexdigest()
    summary_manifest = {
        "schema_version": "cash_valuation_result_manifest.v1",
        "run_id": RUN_ID,
        "candidate_id": candidate_id,
        "request_id": request_id,
        "request_hash": REQUEST_HASH,
        "source_bundle_id": SOURCE_BUNDLE_ID,
        "source_content_hash": source_content_hash,
        "currency": "USD",
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "nav_status": nav_status,
        "series_complete": nav_status == "available",
        "expected_mark_count": str(expected),
        "observed_mark_count": str(observed),
        "window_start": "2026-09-01",
        "window_end": "2026-09-03",
        "final_nav_atoms": "1020" if nav_status == "available" else None,
        "unavailable_reason": None if nav_status == "available" else "required_mark_unavailable",
        "terminal_liquidation": False,
        "performance_claims": False,
        "total_return_status": "unavailable",
        "summary_sha256": summary_digest,
        "summary_size_bytes": len(summary_bytes),
        "valuation_series_sha256": series_digest,
        "valuation_series_manifest_sha256": series_manifest_digest,
    }
    summary_manifest.update(summary_manifest_overrides or {})
    summary_manifest_bytes = json.dumps(
        summary_manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    summary_manifest_path.write_bytes(summary_manifest_bytes)

    store.publish(
        run_id=RUN_ID,
        workflow="backtest",
        candidates=[{"candidate_id": candidate_id}],
        artifacts=[
            {
                "path": series_path,
                "artifact_type": "cash_valuation_series.v1",
                "schema_version": "cash_valuation_series.v1",
                "row_count": row_count,
                "candidate_id": candidate_id,
            },
            {
                "path": series_manifest_path,
                "artifact_type": "cash_valuation_series_manifest.v1",
                "schema_version": series_manifest_record_schema,
                "row_count": 1,
                "candidate_id": candidate_id,
            },
            {
                "path": summary_path,
                "artifact_type": "cash_valuation_result.v1",
                "schema_version": "cash_valuation_result.v1",
                "row_count": 1,
                "candidate_id": candidate_id,
            },
            {
                "path": summary_manifest_path,
                "artifact_type": "cash_valuation_result_manifest.v1",
                "schema_version": "cash_valuation_result_manifest.v1",
                "row_count": 1,
                "candidate_id": candidate_id,
            },
        ],
    )
    return store, series_path, series_manifest_path, summary_path, summary_manifest_path


def _service(store: ResultPackageStore) -> CashValuationDetailContractService:
    registry = type("Registry", (), {"result_packages": store})()
    return CashValuationDetailContractService(registry)


def test_cash_valuation_detail_reads_exact_rows_from_committed_candidate_package(
    tmp_path: Path,
) -> None:
    store, *_ = _publish_valuation(tmp_path)

    first = _service(store).load_page(RUN_ID, CANDIDATE_ID, page_size=2)

    assert first["schema_version"] == "cash_valuation_detail.v1"
    assert first["run_id"] == RUN_ID
    assert first["candidate_id"] == CANDIDATE_ID
    assert first["nav_status"] == "available"
    assert first["request_id"] == REQUEST_ID
    assert first["source_content_hash"] == SOURCE_CONTENT_HASH
    assert first["window_start"] == "2026-09-01"
    assert first["window_end"] == "2026-09-03"
    assert first["final_nav_atoms"] == "1020"
    assert first["performance_claims"] is False
    assert first["total_return_status"] == "unavailable"
    assert first["terminal_liquidation"] is False
    assert [row["stable_mark_event_id"] for row in first["rows"]] == [
        "request-api-1::valuation_mark:0:source-0",
        "request-api-1::valuation_mark:1:source-1",
    ]
    assert first["rows"][0]["nav_atoms"] == "1020"
    assert first["rows"][0]["event_time_ns"] == "1720209600000000000"
    assert all(isinstance(value, str) for value in first["rows"][0].values())
    assert first["pagination"]["total_count"] == 3
    assert first["pagination"]["has_more"] is True
    next_cursor = first["pagination"]["next_cursor"]
    assert next_cursor

    second = _service(store).load_page(
        RUN_ID,
        CANDIDATE_ID,
        cursor=next_cursor,
        page_size=2,
    )
    assert [row["stable_mark_event_id"] for row in second["rows"]] == [
        "request-api-1::valuation_mark:2:source-2"
    ]
    assert second["pagination"]["has_more"] is False


def test_valuation_reader_parses_manifest_at_real_style_windows_long_path(
    tmp_path: Path,
) -> None:
    managed = tmp_path / "outputs" / "app" / "run_snapshots" / RUN_ID
    managed = managed / "managed_artifacts" / "portfolio" / "cash-runtime-v230"
    managed = managed / ("cash_v3_ordinary_request_atoms_probe_" + "x" * 88)
    manifest_path = managed / "cash_valuation_series.v1" / "cash_valuation_series.v1.manifest.json"
    assert len(str(manifest_path)) > 260

    os.makedirs(io_path(manifest_path.parent), exist_ok=True)
    with open(io_path(manifest_path), "w", encoding="utf-8") as manifest_file:
        json.dump({"schema_version": "cash_valuation_series.v1"}, manifest_file)

    assert CashValuationDetailContractService._read_json(  # noqa: SLF001
        manifest_path, "series manifest"
    ) == {"schema_version": "cash_valuation_series.v1"}


def test_valuation_page_reads_real_style_windows_long_parquet_path(
    tmp_path: Path,
) -> None:
    managed = tmp_path / "outputs" / "app" / "run_snapshots" / RUN_ID
    managed = managed / "managed_artifacts" / "portfolio" / "cash-runtime-v230"
    managed = managed / ("cash_v3_ordinary_request_atoms_probe_" + "x" * 88)
    series_path = managed / "cash_valuation_series.v1" / "cash_valuation_series.v1.parquet"
    assert len(str(series_path)) > 260

    os.makedirs(io_path(series_path.parent), exist_ok=True)
    pq.write_table(pa.Table.from_pylist([_valuation_row(0)]), io_path(series_path))

    rows, has_more = CashValuationDetailContractService._read_series_page(  # noqa: SLF001
        series_path,
        summary={"currency": "USD"},
        start_index=0,
        page_size=1,
        total_count=1,
    )

    assert rows[0]["stable_mark_event_id"] == "request-api-1::valuation_mark:0:source-0"
    assert has_more is False


def test_unavailable_valuation_returns_prefix_without_final_nav(
    tmp_path: Path,
) -> None:
    store, *_ = _publish_valuation(tmp_path, row_count=1, nav_status="unavailable")

    payload = _service(store).load_page(RUN_ID, CANDIDATE_ID)

    assert payload["nav_status"] == "unavailable"
    assert payload["unavailable_reason"] == "required_mark_unavailable"
    assert payload["final_nav_atoms"] is None
    assert payload["series_complete"] is False
    assert payload["rows"][0]["nav_atoms"] == "1020"
    assert payload["performance_claims"] is False
    assert payload["total_return_status"] == "unavailable"


@pytest.mark.parametrize(
    ("change", "expected_code"),
    [
        ({"candidate_id": "cash:other:base"}, "cursor_identity_mismatch"),
        ({"run_id": "other-run"}, "cursor_identity_mismatch"),
        ({"page_size": 201}, "page_size_exceeded"),
    ],
)
def test_valuation_cursor_and_identity_are_bound_to_candidate_package(
    tmp_path: Path,
    change: dict[str, object],
    expected_code: str,
) -> None:
    store, *_ = _publish_valuation(tmp_path)
    service = _service(store)
    cursor = service.load_page(RUN_ID, CANDIDATE_ID, page_size=1)["pagination"]["next_cursor"]
    kwargs: dict[str, object] = {
        "run_id": RUN_ID,
        "candidate_id": CANDIDATE_ID,
        "cursor": cursor,
        "page_size": 1,
    }
    kwargs.update(change)

    with pytest.raises(CashValuationDetailError) as exc:
        service.load_page(**kwargs)
    assert exc.value.code == expected_code


def test_valuation_reader_rejects_committed_summary_hash_tampering(
    tmp_path: Path,
) -> None:
    store, _, _, summary_path, _ = _publish_valuation(tmp_path)
    summary_path.write_bytes(summary_path.read_bytes() + b" ")

    with pytest.raises(CashValuationDetailError, match="artifact_invalid"):
        _service(store).load_page(RUN_ID, CANDIDATE_ID)


def test_valuation_reader_rejects_tampered_committed_series_manifest_bytes(
    tmp_path: Path,
) -> None:
    store, _, series_manifest_path, _, _ = _publish_valuation(tmp_path)
    series_manifest_path.write_bytes(series_manifest_path.read_bytes() + b" ")

    with pytest.raises(CashValuationDetailError) as exc:
        _service(store).load_page(RUN_ID, CANDIDATE_ID)

    assert exc.value.code == "artifact_invalid"


def test_valuation_reader_rejects_wrong_committed_series_manifest_record(
    tmp_path: Path,
) -> None:
    store, *_ = _publish_valuation(
        tmp_path,
        series_manifest_record_schema="cash_valuation_series.v1",
    )

    with pytest.raises(CashValuationDetailError) as exc:
        _service(store).load_page(RUN_ID, CANDIDATE_ID)

    assert exc.value.code == "artifact_identity"


def test_valuation_reader_rejects_summary_manifest_source_mismatch(
    tmp_path: Path,
) -> None:
    store, _, _, _, summary_manifest_path = _publish_valuation(tmp_path)
    # This is a committed but internally inconsistent package fixture.
    package = store.load_committed(RUN_ID)
    record = next(
        row for row in package["artifacts"]
        if row["artifact_type"] == "cash_valuation_result_manifest.v1"
    )
    summary_manifest = json.loads(summary_manifest_path.read_text(encoding="utf-8"))
    summary_manifest["source_content_hash"] = "c" * 64
    # The persisted bytes no longer match the committed digest and must fail closed.
    summary_manifest_path.write_text(json.dumps(summary_manifest), encoding="utf-8")
    assert record["candidate_id"] == CANDIDATE_ID

    with pytest.raises(CashValuationDetailError, match="artifact_invalid"):
        _service(store).load_page(RUN_ID, CANDIDATE_ID)


def test_valuation_reader_rejects_validly_committed_wrong_series_source(
    tmp_path: Path,
) -> None:
    store, *_ = _publish_valuation(
        tmp_path,
        series_source_content_hash="c" * 64,
    )

    with pytest.raises(CashValuationDetailError, match="series manifest source_content_hash"):
        _service(store).load_page(RUN_ID, CANDIDATE_ID)


def test_valuation_reader_rejects_validly_committed_wrong_series_request(
    tmp_path: Path,
) -> None:
    store, *_ = _publish_valuation(
        tmp_path,
        series_request_id="other-request",
    )

    with pytest.raises(CashValuationDetailError, match="series manifest request_id"):
        _service(store).load_page(RUN_ID, CANDIDATE_ID)


@pytest.mark.parametrize(
    ("series_manifest_change", "expected_code"),
    [
        ({"run_id": RUN_ID}, "artifact_identity"),
        ({"run_id": "wrong-logical-id"}, "artifact_identity"),
        ({"candidate_id": "cash:other:base"}, "artifact_identity"),
        ({"schema_version": "cash_valuation_series_manifest.v1"}, "artifact_schema"),
        ({"artifact_file_sha256": "0" * 64}, "artifact_hash"),
    ],
)
def test_valuation_reader_rejects_wrong_series_identity_or_digest(
    tmp_path: Path,
    series_manifest_change: dict[str, object],
    expected_code: str,
) -> None:
    store, *_ = _publish_valuation(
        tmp_path,
        series_manifest_overrides=series_manifest_change,
    )

    with pytest.raises(CashValuationDetailError) as exc:
        _service(store).load_page(RUN_ID, CANDIDATE_ID)

    assert exc.value.code == expected_code


def test_valuation_reader_keeps_summary_manifest_bound_to_app_run_id(
    tmp_path: Path,
) -> None:
    store, *_ = _publish_valuation(
        tmp_path,
        summary_manifest_overrides={"run_id": "wrong-app-run"},
    )

    with pytest.raises(CashValuationDetailError) as exc:
        _service(store).load_page(RUN_ID, CANDIDATE_ID)

    assert exc.value.code == "artifact_identity"


@pytest.mark.parametrize(
    ("manifest_change", "message"),
    [
        ({"nav_status": "unavailable"}, "nav_status"),
        ({"window_start": "2026-08-01"}, "window_start"),
    ],
)
def test_valuation_reader_rejects_validly_committed_summary_status_or_window_mismatch(
    tmp_path: Path,
    manifest_change: dict[str, object],
    message: str,
) -> None:
    store, *_ = _publish_valuation(
        tmp_path,
        summary_manifest_overrides=manifest_change,
    )

    with pytest.raises(CashValuationDetailError, match=message):
        _service(store).load_page(RUN_ID, CANDIDATE_ID)


def test_legacy_candidate_without_cash_summary_has_no_weight_fallback(
    tmp_path: Path,
) -> None:
    store = ResultPackageStore(tmp_path)
    store.publish(
        run_id=RUN_ID,
        workflow="backtest",
        candidates=[{"candidate_id": CANDIDATE_ID}],
        artifacts=[],
    )

    with pytest.raises(CashValuationDetailError) as exc:
        _service(store).load_page(RUN_ID, CANDIDATE_ID)
    assert exc.value.code == "detail_unavailable"


def test_public_valuation_route_uses_committed_reader_and_returns_exact_page_current(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    _publish_valuation(registry.app_paths["root"], row_count=2)
    from app.api.service import AppAPIService

    api_service = AppAPIService.__new__(AppAPIService)
    api_service.registry = registry
    api_service.product_root = tmp_path
    api_service.perpetual_detail_contract = type("UnavailablePerpetual", (), {"SECTIONS": frozenset()})()
    api_service._cash_policy_detail_metadata = lambda *_: {}
    api_service.cash_valuation_detail_contract = _service(registry.result_packages)
    with patch("app.api.app.AppAPIService", return_value=api_service):
        client = TestClient(create_app(tmp_path))
    response = client.get(
        f"/api/app/backtests/{RUN_ID}/{CANDIDATE_ID}/sections/cash_valuation",
        params={"page_size": 1},
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["schema_version"] == "cash_valuation_detail.v1"
    assert payload["rows"][0]["nav_atoms"] == "1020"
    assert payload["pagination"]["total_count"] == 2
    assert payload["pagination"]["next_cursor"]


def test_service_dispatches_valuation_section_without_changing_other_sections_current(
    tmp_path: Path,
) -> None:
    class _FakeValuation:
        def load_page(
            self,
            run_id: str,
            candidate_id: str,
            *,
            cursor: str | None,
            page_size: int,
        ) -> dict[str, object]:
            return {
                "run_id": run_id,
                "candidate_id": candidate_id,
                "cursor": cursor,
                "page_size": page_size,
            }

    from app.api.service import AppAPIService

    service = AppAPIService.__new__(AppAPIService)
    service.cash_valuation_detail_contract = _FakeValuation()
    service._cash_policy_detail_metadata = lambda *_: {}
    payload = service.backtest_detail_section(
        RUN_ID,
        CANDIDATE_ID,
        "cash_valuation",
        cursor="opaque",
        page_size=25,
    )
    assert payload == {
        "run_id": RUN_ID,
        "candidate_id": CANDIDATE_ID,
        "cursor": "opaque",
        "page_size": 25,
    }
