from __future__ import annotations

import hashlib
import json
import base64
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.api.cash_financial_detail_contract import (
    CashFinancialDetailContractService,
    CashFinancialDetailError,
)
from app.api.service import AppAPIService
from app.runtime.registry import AppRegistry
from app.runtime.result_package import ResultPackageStore


class _DetailFlagStore:
    def __init__(self, store: ResultPackageStore, detail_available: bool, **updates: object):
        self._store = store
        self._detail_available = detail_available
        self._updates = updates

    def require_candidate_artifact(self, run_id: str, candidate_id: str, artifact_types: tuple[str, ...]):
        record, path = self._store.require_candidate_artifact(run_id, candidate_id, artifact_types)
        flagged = dict(record)
        flagged["detail_available"] = self._detail_available
        flagged.update(self._updates)
        return flagged, path

    def verify_artifact_path(self, run_id: str, path: Path):
        return self._store.verify_artifact_path(run_id, path)


def _write_cash_fixture(
    root: Path,
    *,
    row_count: int = 120,
    detail_available: bool = True,
    run_id: str = "run-cash",
    candidate_id: str = "candidate-a",
) -> ResultPackageStore:
    store = ResultPackageStore(root)
    rows = []
    for index in range(row_count):
        kind = ("fill", "order", "mark")[index % 3]
        event_id = f"event-{index:04d}"
        payload = {
            "schema_version": "cash_financial_event.v1",
            "event_id": event_id,
            "event_kind": kind,
            "order_id": f"order-{index:04d}",
            "fill_id": f"fill-{index:04d}" if kind == "fill" else None,
            "quantity_decimal": f"{index + 1}.00",
            "price_decimal": "100.00",
            "fee_decimal": "1.00",
            "cash_delta_decimal": "-101.00",
            "reserved_cash_decimal": "0.00",
            "currency": "USD",
        }
        rows.append(
            {
                "stable_event_id": event_id,
                "event_order": index + 1,
                "fill_id": payload["fill_id"],
                "event_kind": kind,
                "effective_time_decimal": f"20260101{index:04d}",
                "sequence_decimal": str((index + 1) * 10),
                "canonical_payload": json.dumps(
                    payload, ensure_ascii=False, separators=(",", ":")
                ),
            }
        )
    table = pa.Table.from_pylist(rows)
    artifact = root / "managed" / "cash_financial_events.v1.parquet"
    artifact.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, artifact, row_group_size=7)
    content_hash = "sha256:" + hashlib.sha256(artifact.read_bytes()).hexdigest()
    store.publish(
        run_id=run_id,
        workflow="single",
        candidates=[{"candidate_id": candidate_id, "artifact_refs": [artifact.name]}],
        artifacts=[
            {
                "path": artifact,
                "artifact_type": "cash_financial_events.v1",
                "schema_version": "cash_financial_events.v1",
                "row_count": row_count,
                "candidate_id": candidate_id,
                "detail_available": detail_available,
                "content_hash": content_hash,
            }
        ],
    )
    return store


def _write_seven_cash_event_fixture(
    root: Path, *, include_accepted_order_id: bool
) -> ResultPackageStore:
    root.mkdir(parents=True, exist_ok=True)
    store = ResultPackageStore(root)
    rows = []
    for index, kind in enumerate(
        ("accepted_order", "fill", "mark", "mark", "mark", "mark", "mark"),
        start=1,
    ):
        event_id = f"cash-event-{index}"
        payload: dict[str, object] = {
            "schema": "cash_financial_event.v1",
            "event_id": event_id,
            "event_kind": kind,
            "side": "Buy" if kind == "accepted_order" else "",
            "quantity_decimal": "13" if kind == "accepted_order" else "0",
            "price_decimal": "76131" if kind == "fill" else "76169" if kind == "mark" else "0",
            "fee_decimal": "0",
        }
        if kind == "accepted_order" and include_accepted_order_id:
            payload["order_id"] = "order-1"
        elif kind == "fill":
            payload.update({"order_id": "order-1", "fill_id": "fill-1"})
        rows.append(
            {
                "stable_event_id": event_id,
                "event_order": index,
                "fill_id": payload.get("fill_id"),
                "event_kind": kind,
                "effective_time_decimal": str(1_789_675_200_000_000_000 + index),
                "sequence_decimal": str(index),
                "canonical_payload": json.dumps(
                    payload, ensure_ascii=False, separators=(",", ":")
                ),
            }
        )
    artifact = root / "managed" / "cash_financial_events.v1.parquet"
    artifact.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), artifact, row_group_size=2)
    content_hash = "sha256:" + hashlib.sha256(artifact.read_bytes()).hexdigest()
    store.publish(
        run_id="run-cash-seven",
        workflow="single",
        candidates=[
            {"candidate_id": "candidate-seven", "artifact_refs": [artifact.name]}
        ],
        artifacts=[
            {
                "path": artifact,
                "artifact_type": "cash_financial_events.v1",
                "schema_version": "cash_financial_events.v1",
                "row_count": 7,
                "candidate_id": "candidate-seven",
                "detail_available": True,
                "content_hash": content_hash,
            }
        ],
    )
    return store


def test_cash_page_is_bounded_and_returns_opaque_candidate_cursor(tmp_path: Path) -> None:
    store = _write_cash_fixture(tmp_path)
    service = CashFinancialDetailContractService(type("Registry", (), {"result_packages": store})())

    first = service.load_page("run-cash", "candidate-a")
    assert first["detail_availability"] == "full"
    assert first["pagination"]["page_size"] == 50
    assert len(first["rows"]["fills"]) + len(first["rows"]["orders"]) + len(first["rows"]["marks"]) == 50
    assert first["pagination"]["next_cursor"]
    assert not first["pagination"]["next_cursor"].startswith("rowid:")

    second = service.load_page(
        "run-cash",
        "candidate-a",
        cursor=first["pagination"]["next_cursor"],
        page_size=50,
    )
    assert second["pagination"]["has_next"] is True
    assert first["rows"] != second["rows"]


@pytest.mark.parametrize(
    "change",
    [
        {"candidate_id": "candidate-b"},
        {"run_id": "run-other"},
        {"page_size": 25},
    ],
)
def test_cursor_rejects_identity_or_page_size_mismatch(
    tmp_path: Path, change: dict[str, object]
) -> None:
    store = _write_cash_fixture(tmp_path)
    service = CashFinancialDetailContractService(type("Registry", (), {"result_packages": store})())
    cursor = service.load_page("run-cash", "candidate-a")["pagination"]["next_cursor"]
    args: dict[str, object] = {
        "run_id": "run-cash",
        "candidate_id": "candidate-a",
        "cursor": cursor,
        "page_size": 50,
    }
    args.update(change)
    with pytest.raises(CashFinancialDetailError, match="cursor"):
        service.load_page(**args)


def test_cash_rows_preserve_decimal_strings_and_family_availability(
    tmp_path: Path,
) -> None:
    store = _write_cash_fixture(tmp_path, row_count=3)
    service = CashFinancialDetailContractService(type("Registry", (), {"result_packages": store})())

    payload = service.load_page("run-cash", "candidate-a", page_size=200)
    assert payload["detail_availability"] == "full"
    assert payload["family_availability"]["fills"]["available"] is True
    assert payload["family_availability"]["orders"]["available"] is True
    assert payload["family_availability"]["marks"]["available"] is True
    fill = payload["rows"]["fills"][0]
    assert fill["quantity_decimal"] == "1.00"
    assert fill["price_decimal"] == "100.00"
    assert fill["fee_decimal"] == "1.00"
    assert isinstance(fill["cash_delta_decimal"], str)


def test_seven_cash_events_keep_accepted_order_and_fill_link_across_cursor_pages(
    tmp_path: Path,
) -> None:
    for include_order_id in (False, True):
        case_root = tmp_path / ("with-order-id" if include_order_id else "legacy-order")
        store = _write_seven_cash_event_fixture(
            case_root, include_accepted_order_id=include_order_id
        )
        service = CashFinancialDetailContractService(
            type("Registry", (), {"result_packages": store})()
        )
        pages = []
        cursor = None
        while True:
            page = service.load_page(
                "run-cash-seven",
                "candidate-seven",
                cursor=cursor,
                page_size=3,
            )
            pages.append(page)
            cursor = page["pagination"]["next_cursor"]
            if not cursor:
                break

        counts = {
            family: sum(len(page["rows"][family]) for page in pages)
            for family in ("orders", "fills", "marks")
        }
        assert counts == {"orders": 1, "fills": 1, "marks": 5}
        assert all(page["retention"]["event_count"] == "7" for page in pages)
        assert sum(counts.values()) == 7
        assert [len(page["rows"]["orders"]) + len(page["rows"]["fills"]) + len(page["rows"]["marks"]) for page in pages] == [3, 3, 1]
        event_ids = [
            row["stable_event_id"]
            for page in pages
            for family in ("orders", "fills", "marks")
            for row in page["rows"][family]
        ]
        assert len(event_ids) == len(set(event_ids)) == 7
        order = next(row for page in pages for row in page["rows"]["orders"])
        fill = next(row for page in pages for row in page["rows"]["fills"])
        assert fill["order_id"] == "order-1"
        if include_order_id:
            assert order["order_id"] == fill["order_id"]
        else:
            assert "order_id" not in order


def test_v1_financial_reader_joins_versioned_rust_fill_lineage_sidecar(
    tmp_path: Path,
) -> None:
    from utils.filename_utils import artifact_run_id_from_canonical_id

    app_run_id = "app-cash-run-2026-09-25"
    candidate_id = "cash:v3:single_backtest:lineage"
    logical_run_id = artifact_run_id_from_canonical_id(candidate_id)
    store = _write_cash_fixture(
        tmp_path,
        row_count=1,
        run_id=app_run_id,
        candidate_id=candidate_id,
    )
    artifact_path = tmp_path / "managed" / "cash_financial_events.v1.parquet"
    lineage_path = tmp_path / "managed" / "cash_fill_lineage.v1.parquet"
    lineage_manifest_path = (
        tmp_path / "managed" / "cash_fill_lineage.v1.manifest.json"
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "fill_id": "fill-0000",
                    "execution_source_row_id": "source-row-001",
                    "destination_row_id": "destination-row-002",
                    "prior_capacity_source_row_id": "capacity-row-000",
                    "prior_capacity_source_identity": "provider:fixture:prior-capacity",
                }
            ]
        ),
        lineage_path,
    )
    lineage_manifest_path.write_text(
        json.dumps(
            {
                "schema_version": "cash_fill_lineage.v1",
                "run_id": logical_run_id,
                "candidate_id": candidate_id,
                "financial_artifact_sha256": hashlib.sha256(
                    artifact_path.read_bytes()
                ).hexdigest(),
                "artifact_file_sha256": hashlib.sha256(
                    lineage_path.read_bytes()
                ).hexdigest(),
                "row_count": 1,
            }
        ),
        encoding="utf-8",
    )
    service = CashFinancialDetailContractService(
        type("Registry", (), {"result_packages": store})()
    )

    payload = service.load_page(app_run_id, candidate_id, page_size=200)

    assert payload["run_id"] == app_run_id
    assert payload["lineage"]["schema_version"] == "cash_fill_lineage.v1"
    fill = payload["rows"]["fills"][0]
    assert fill["execution_source_row_id"] == "source-row-001"
    assert fill["destination_row_id"] == "destination-row-002"
    assert fill["prior_capacity_source_row_id"] == "capacity-row-000"
    assert fill["prior_capacity_source_identity"] == "provider:fixture:prior-capacity"


@pytest.mark.parametrize(
    ("manifest_change", "expected_code"),
    [
        ({"run_id": "app-cash-run-2026-09-25"}, "lineage_identity"),
        ({"run_id": "wrong-logical-id"}, "lineage_identity"),
        ({"candidate_id": "cash:v3:single_backtest:other"}, "lineage_identity"),
        ({"financial_artifact_sha256": "0" * 64}, "lineage_identity"),
        ({"artifact_file_sha256": "f" * 64}, "lineage_artifact_invalid"),
    ],
)
def test_v1_financial_reader_rejects_wrong_lineage_provenance(
    tmp_path: Path,
    manifest_change: dict[str, object],
    expected_code: str,
) -> None:
    from utils.filename_utils import artifact_run_id_from_canonical_id

    app_run_id = "app-cash-run-2026-09-25"
    candidate_id = "cash:v3:single_backtest:lineage"
    store = _write_cash_fixture(
        tmp_path,
        row_count=1,
        run_id=app_run_id,
        candidate_id=candidate_id,
    )
    artifact_path = tmp_path / "managed" / "cash_financial_events.v1.parquet"
    lineage_path = tmp_path / "managed" / "cash_fill_lineage.v1.parquet"
    lineage_manifest_path = tmp_path / "managed" / "cash_fill_lineage.v1.manifest.json"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "fill_id": "fill-0000",
                    "execution_source_row_id": "source-row-001",
                    "destination_row_id": "destination-row-002",
                    "prior_capacity_source_row_id": "capacity-row-000",
                    "prior_capacity_source_identity": "provider:fixture:prior-capacity",
                }
            ]
        ),
        lineage_path,
    )
    manifest = {
        "schema_version": "cash_fill_lineage.v1",
        "run_id": artifact_run_id_from_canonical_id(candidate_id),
        "candidate_id": candidate_id,
        "financial_artifact_sha256": hashlib.sha256(artifact_path.read_bytes()).hexdigest(),
        "artifact_file_sha256": hashlib.sha256(lineage_path.read_bytes()).hexdigest(),
        "row_count": 1,
    }
    manifest.update(manifest_change)
    lineage_manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    service = CashFinancialDetailContractService(
        type("Registry", (), {"result_packages": store})()
    )

    with pytest.raises(CashFinancialDetailError) as exc:
        service.load_page(app_run_id, candidate_id, page_size=200)

    assert exc.value.code == expected_code


def test_missing_family_is_typed_without_hiding_available_fills(tmp_path: Path) -> None:
    store = _write_cash_fixture(tmp_path, row_count=1)
    service = CashFinancialDetailContractService(type("Registry", (), {"result_packages": store})())

    payload = service.load_page("run-cash", "candidate-a", page_size=200)
    assert payload["rows"]["fills"]
    assert payload["family_availability"]["orders"]["available"] is False
    assert payload["family_availability"]["marks"]["available"] is False
    assert payload["family_availability"]["orders"]["reason"]


def test_tampered_legacy_artifact_is_rejected_after_commit_verification(tmp_path: Path) -> None:
    store = _write_cash_fixture(tmp_path, row_count=3)
    artifact = tmp_path / "managed" / "cash_financial_events.v1.parquet"
    artifact.write_bytes(artifact.read_bytes() + b"tampered")
    legacy_store = _DetailFlagStore(
        store,
        True,
        legacy=True,
        schema_version="cash_financial_events.v0",
    )
    service = CashFinancialDetailContractService(
        type("Registry", (), {"result_packages": legacy_store})()
    )

    with pytest.raises(CashFinancialDetailError, match="artifact_invalid") as exc:
        service.load_page("run-cash", "candidate-a")
    assert exc.value.code == "artifact_invalid"


def test_page_size_is_bounded(tmp_path: Path) -> None:
    store = _write_cash_fixture(tmp_path)
    service = CashFinancialDetailContractService(type("Registry", (), {"result_packages": store})())

    with pytest.raises(CashFinancialDetailError, match="page_size"):
        service.load_page("run-cash", "candidate-a", page_size=201)


def test_tampered_cursor_binding_is_rejected(tmp_path: Path) -> None:
    store = _write_cash_fixture(tmp_path)
    service = CashFinancialDetailContractService(type("Registry", (), {"result_packages": store})())
    cursor = service.load_page("run-cash", "candidate-a")["pagination"]["next_cursor"]
    raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
    body = json.loads(raw)
    body["after_event_order"] = 99
    tampered = base64.urlsafe_b64encode(
        json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).decode("ascii").rstrip("=")
    with pytest.raises(CashFinancialDetailError, match="cursor"):
        service.load_page("run-cash", "candidate-a", cursor=tampered)


def test_never_materializes_whole_parquet_table(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = _write_cash_fixture(tmp_path, row_count=80)
    service = CashFinancialDetailContractService(type("Registry", (), {"result_packages": store})())

    def fail_read_table(*args: object, **kwargs: object) -> None:
        raise AssertionError("whole-table read is forbidden")

    monkeypatch.setattr(pq, "read_table", fail_read_table)
    payload = service.load_page("run-cash", "candidate-a", page_size=50)
    assert len(payload["rows"]["fills"]) + len(payload["rows"]["orders"]) + len(payload["rows"]["marks"]) == 50


def test_service_dispatches_cash_section_without_changing_legacy_page_sections() -> None:
    class _FakeCash:
        def load_page(self, run_id: str, candidate_id: str, *, cursor: str | None, page_size: int):
            return {
                "run_id": run_id,
                "candidate_id": candidate_id,
                "cursor": cursor,
                "page_size": page_size,
            }

    service = AppAPIService.__new__(AppAPIService)
    service.cash_financial_detail_contract = _FakeCash()
    payload = service.backtest_detail_section(
        "run-cash", "candidate-a", "cash_financial_events", cursor="opaque", page_size=200
    )
    assert payload == {
        "run_id": "run-cash",
        "candidate_id": "candidate-a",
        "cursor": "opaque",
        "page_size": 200,
    }


def test_public_cash_route_uses_real_service_and_preserves_legacy_page_contract(
    tmp_path: Path,
) -> None:
    candidate_id = "strategy:single_backtest:fixed"
    registry = AppRegistry(tmp_path)
    _write_cash_fixture(
        registry.app_paths["root"],
        row_count=120,
        candidate_id=candidate_id,
    )
    app = create_app(tmp_path)
    client = TestClient(app)
    url = f"/api/app/backtests/run-cash/{candidate_id}/sections/cash_financial_events"

    first = client.get(url)
    assert first.status_code == 200
    first_payload = first.json()
    assert first_payload["pagination"]["page_size"] == 50
    assert sum(len(rows) for rows in first_payload["rows"].values()) == 50
    next_cursor = first_payload["pagination"]["next_cursor"]
    assert next_cursor

    mismatch = client.get(url, params={"cursor": next_cursor, "page_size": 25})
    assert mismatch.status_code == 409
    assert mismatch.json()["error"]["code"] == "cursor_identity_mismatch"

    too_large = client.get(url, params={"page_size": 201})
    assert too_large.status_code == 409
    assert too_large.json()["error"]["code"] == "page_size_exceeded"

    page_number = client.get(url, params={"page": 2})
    assert page_number.status_code == 409
    assert page_number.json()["error"]["code"] == "cash_page_unsupported"

    class _LegacySection:
        def load_section_page(
            self,
            run_id: str,
            backtest_id: str,
            section: str,
            *,
            page: int,
            page_size: int,
        ) -> dict[str, object]:
            assert (run_id, backtest_id, section, page, page_size) == (
                "run-cash",
                candidate_id,
                "returns",
                2,
                3,
            )
            return {
                "rows": [{"value": "legacy"}],
                "total_rows": 4,
                "total_pages": 2,
                "has_next": False,
            }

    app.state.app_service.backtest_detail_contract = _LegacySection()
    legacy = client.get(
        f"/api/app/backtests/run-cash/{candidate_id}/sections/returns",
        params={"page": 2, "page_size": 3},
    )
    assert legacy.status_code == 200
    assert legacy.json()["pagination"] == {
        "page": 2,
        "page_size": 3,
        "total_rows": 4,
        "total_pages": 2,
        "has_next": False,
    }


def test_summary_artifact_has_no_false_full_detail_current(tmp_path: Path) -> None:
    store = _write_cash_fixture(tmp_path, row_count=3, detail_available=False)
    flagged_store = _DetailFlagStore(store, False)
    service = CashFinancialDetailContractService(
        type("Registry", (), {"result_packages": flagged_store})()
    )

    payload = service.load_page("run-cash", "candidate-a")
    assert payload["detail_availability"] == "summary"
    assert payload["rows"] == {"orders": [], "fills": [], "marks": [], "borrow_fees": []}
    assert payload["pagination"]["next_cursor"] is None


def test_legacy_artifact_is_typed_without_detail_rows_current(tmp_path: Path) -> None:
    store = _write_cash_fixture(tmp_path, row_count=3)
    legacy_store = _DetailFlagStore(
        store,
        True,
        legacy=True,
        schema_version="cash_financial_events.v0",
    )
    service = CashFinancialDetailContractService(
        type("Registry", (), {"result_packages": legacy_store})()
    )

    payload = service.load_page("run-cash", "candidate-a")
    assert payload["detail_availability"] == "legacy"
    assert payload["unavailable_reason"] == "legacy_artifact_schema"
    assert payload["rows"] == {"orders": [], "fills": [], "marks": [], "borrow_fees": []}
    assert payload["retention"]["mode"] == "legacy"
    assert payload["retention"]["event_count"] == "3"
    assert payload["retention"]["artifact"]["relative_path"] == "managed/cash_financial_events.v1.parquet"


def test_existing_section_route_passes_cash_cursor_to_service_current(tmp_path: Path) -> None:
    calls: list[dict[str, object]] = []

    class _FakeService:
        product_root = tmp_path
        perpetual_detail_contract = type("UnavailablePerpetual", (), {"SECTIONS": frozenset()})()
        registry = AppRegistry(tmp_path)

        def backtest_detail_section(self, *args: object, **kwargs: object):
            calls.append({"args": args, "kwargs": kwargs})
            return {"schema_version": "cash_financial_detail.v1", "rows": {}}

    fake = _FakeService()
    with patch("app.api.app.AppAPIService", return_value=fake):
        client = TestClient(create_app(tmp_path))
        response = client.get(
            "/api/app/backtests/run-cash/candidate-a/sections/cash_financial_events",
            params={"cursor": "opaque", "page_size": 200},
        )
    assert response.status_code == 200
    assert calls == [
        {
            "args": ("run-cash", "candidate-a", "cash_financial_events"),
            "kwargs": {"page": 1, "page_size": 200, "cursor": "opaque"},
        }
    ]
