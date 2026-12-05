"""Bounded native-cycle query contract; synthetic Parquet is not finance evidence."""

import hashlib
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app.api.cash_financial_detail_contract import CashFinancialDetailError
from app.api.perpetual_detail_contract import PerpetualDetailContractService


@pytest.fixture
def reader(tmp_path, monkeypatch):
    import app.api.perpetual_detail_contract as module

    rows = [
        dict(
            Backtest_id="candidate",
            cycle_id=f"cycle-{i:03}",
            side="long" if i % 2 == 0 else "short",
            completed=i != 10,
            entry_time_ns=str(100 + i // 2),
            net_realized_atoms=str(9007199254740992 + i // 2),
            order_id="order-a" if i < 8 else "order-b",
        )
        for i in range(12)
    ]
    path = tmp_path / "cycles.parquet"
    pq.write_table(pa.Table.from_pylist(rows), path, row_group_size=3)
    index = tmp_path / "index.json"
    index.write_text("{}")
    result_path = tmp_path / "result.json"
    result_path.write_text("{}")

    def digest(p):
        return "sha256:" + hashlib.sha256(p.read_bytes()).hexdigest()

    ref = {"path": str(path), "row_count": len(rows), "sha256": digest(path)}
    result = {
        "candidate_id": "candidate",
        "artifacts": {s: ref for s in module.PerpetualDetailContractService.SECTIONS},
        "execution_spec": {
            "account": {
                "scales": {"money_scale": 8},
                "identity": {"base_currency": "USDT"},
            }
        },
    }

    class Package:
        def require_candidate_artifact(self, run, candidate, kinds):
            p = result_path if kinds[0] == "perpetual_backtest_result.v1" else path
            return {
                "content_hash": digest(p),
                "row_count": len(rows),
                "schema_version": kinds[0],
            }, p

        def read_artifact(self, *args):
            return result

        def verify_artifact_path(self, run, p):
            return {"content_hash": digest(p)}

    monkeypatch.setattr(
        module, "VALIDATOR", SimpleNamespace(validate=lambda result: None)
    )
    monkeypatch.setattr(
        module,
        "load_candidate_detail_index",
        lambda *a, **k: {
            "tables": {s: ref for s in module.PerpetualDetailContractService.SECTIONS}
        },
    )
    service = PerpetualDetailContractService(
        SimpleNamespace(
            result_packages=Package(),
            resolve_run_paths=lambda run: {"snapshot_dir": tmp_path},
        )
    )
    metadata = {
        "schema_version": "shared_matrix_artifact_metadata.v2",
        "index_path": str(index),
    }
    return SimpleNamespace(
        service=service,
        rows=rows,
        path=path,
        metadata=metadata,
        ref=ref,
        digest=digest,
        page=lambda section="perpetual_trade_cycles", **kw: service.load_page(
            "run", "candidate", section, metadata=metadata, **kw
        ),
    )


def collect(reader, **query):
    result = reader.page(page_size=2, **query)
    rows = list(result["rows"])
    while result["pagination"]["has_next"]:
        result = reader.page(
            page_size=2, cursor=result["pagination"]["next_cursor"], **query
        )
        rows.extend(result["rows"])
    return result, rows


def test_complete_candidate_filters_precise_integer_sort_and_counts(reader):
    result, rows = collect(
        reader,
        side="long",
        entry_from_ns="101",
        entry_to_ns="105",
        min_net_realized_atoms="9007199254740993",
    )
    assert [r["cycle_id"] for r in rows] == [
        "cycle-002",
        "cycle-004",
        "cycle-006",
        "cycle-008",
        "cycle-010",
    ]
    assert result["pagination"]["row_count"] == 5
    assert result["pagination"]["global_row_count"] == 12
    _, opened = collect(reader, completed=False)
    assert [r["cycle_id"] for r in opened] == ["cycle-010"]
    # The open cycle still uses its formally attributed net realized amount.
    assert (
        reader.page(completed=False, min_net_realized_atoms="9007199254740997")["rows"]
        == opened
    )
    assert (
        reader.page(completed=False, min_net_realized_atoms="9007199254740998")["rows"]
        == []
    )
    for field, prefix in [
        ("entry_time_ns", "entry"),
        ("net_realized_atoms", "net_realized"),
    ]:
        for direction in ["asc", "desc"]:
            result, rows = collect(reader, sort_by=f"{prefix}_{direction}")
            sign = -1 if direction == "desc" else 1
            expected = sorted(
                enumerate(reader.rows),
                key=lambda p: (sign * int(p[1][field]), p[0], p[1]["cycle_id"]),
            )
            assert [r["cycle_id"] for r in rows] == [r["cycle_id"] for _, r in expected]
    assert (
        reader.page(min_net_realized_atoms="9007199254740993")["pagination"][
            "row_count"
        ]
        == 10
    )


@pytest.mark.parametrize(
    "changed",
    [
        dict(side="short"),
        dict(completed=False),
        dict(entry_from_ns="101"),
        dict(entry_to_ns="104"),
        dict(min_net_realized_atoms="9007199254740993"),
        dict(sort_by="entry_desc"),
    ],
)
def test_cursor_rejects_changed_query(reader, changed):
    cursor = reader.page(page_size=2)["pagination"]["next_cursor"]
    with pytest.raises(CashFinancialDetailError, match="cursor_identity"):
        reader.page(page_size=2, cursor=cursor, **changed)


def test_cursor_rejects_removed_filter_and_sort(reader):
    for query in [
        dict(side="long"),
        dict(completed=True),
        dict(sort_by="entry_desc"),
        dict(order_id="order-a"),
    ]:
        cursor = reader.page(page_size=2, **query)["pagination"]["next_cursor"]
        with pytest.raises(CashFinancialDetailError, match="cursor_identity"):
            reader.page(page_size=2, cursor=cursor)


@pytest.mark.parametrize(
    "query",
    [
        dict(side="buy"),
        dict(completed="yes"),
        dict(sort_by="bogus"),
        dict(entry_from_ns="1.5"),
        dict(entry_to_ns="1e3"),
        dict(min_net_realized_atoms=3),
        dict(entry_from_ns=str(2**63)),
        dict(min_net_realized_atoms=str(-(2**63) - 1)),
        dict(entry_from_ns="5", entry_to_ns="4"),
    ],
)
def test_invalid_query_rejected_before_artifact_read(query):
    with pytest.raises(CashFinancialDetailError, match="filter_invalid|sort_invalid"):
        PerpetualDetailContractService(None).load_page(
            "run", "candidate", "perpetual_trade_cycles", metadata={}, **query
        )


def test_legacy_native_order_and_other_sections(reader):
    _, rows = collect(reader)
    assert rows == reader.rows
    assert reader.page(order_id="order-b")["pagination"]["row_count"] == 4
    assert reader.page("perpetual_fills", cycle_id="cycle-010")["rows"] == [
        reader.rows[10]
    ]
    for section in PerpetualDetailContractService.SECTIONS - {"perpetual_trade_cycles"}:
        assert reader.page(section)["pagination"]["row_count"] == 12
        for query in [
            dict(side="long"),
            dict(completed=False),
            dict(sort_by="native"),
            dict(entry_from_ns="0"),
        ]:
            with pytest.raises(CashFinancialDetailError, match="filter_section"):
                reader.page(section, **query)


def test_all_scanned_rows_verified_and_sort_budget_rejects(reader, monkeypatch):
    monkeypatch.setattr(reader.service, "MAX_SORT_ROWS", 2)
    with pytest.raises(CashFinancialDetailError, match="query_budget"):
        reader.page(sort_by="entry_asc")
    monkeypatch.setattr(reader.service, "MAX_SORT_ROWS", 20_000)
    monkeypatch.setattr(reader.service, "MAX_SORT_BYTES", 1)
    with pytest.raises(CashFinancialDetailError, match="query_budget"):
        reader.page(sort_by="entry_asc")
    # A rejected row must still be checked before filtering, not only page rows.
    reader.rows[-1]["Backtest_id"] = "foreign"
    pq.write_table(pa.Table.from_pylist(reader.rows), reader.path)
    reader.ref["sha256"] = reader.digest(reader.path)
    with pytest.raises(CashFinancialDetailError, match="perpetual_row_identity"):
        reader.page(side="long")


def test_http_query_forwarding_and_cross_section_errors(reader, tmp_path, monkeypatch):
    from app.api.app import create_app
    from app.api.service import AppAPIService
    from app.runtime.registry import AppRegistry
    from fastapi.testclient import TestClient

    api = object.__new__(AppAPIService)
    api.registry = AppRegistry(tmp_path)
    api.payloads = SimpleNamespace(
        load_committed_candidate_index_metadata=lambda run: reader.metadata
    )
    api.perpetual_detail_contract = reader.service
    api.product_root = tmp_path
    monkeypatch.setattr("app.api.app.AppAPIService", lambda root, *, product_root: api)
    client = TestClient(create_app(tmp_path), base_url="http://127.0.0.1")
    url = "/api/app/backtests/run/candidate/sections/"
    response = client.get(
        url + "perpetual_trade_cycles",
        params={
            "side": "long",
            "completed": "true",
            "sort_by": "net_realized_desc",
            "page_size": 2,
            "entry_from_ns": "101",
            "entry_to_ns": "104",
            "min_net_realized_atoms": "9007199254740993",
        },
    )
    assert response.status_code == 200, response.text
    assert [r["cycle_id"] for r in response.json()["rows"]] == [
        "cycle-008",
        "cycle-006",
    ]
    assert response.json()["pagination"]["row_count"] == 4
    assert client.get(url + "perpetual_fills").status_code == 200
    for section in ["perpetual_fills", "cash_orders", "trades"]:
        response = client.get(url + section, params={"side": "long"})
        assert response.status_code == 409
        assert response.json()["error"]["code"] == "perpetual_filter_section"
    for query in [
        dict(side="buy"),
        dict(completed="1"),
        dict(entry_from_ns="bad"),
        dict(sort_by="random"),
    ]:
        response = client.get(url + "perpetual_trade_cycles", params=query)
        assert response.status_code == 409
        assert "code" in response.json()["error"]
