import json
from pathlib import Path
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.api.backtest_detail_contract import BacktestDetailContractService
from app.api.service import AppAPIService
from app.api.shared_chart_series import SharedChartSeriesStore
from app.runtime.registry import AppRegistry


def _payload(run_id: str, backtest_id: str, row_count: int = 120) -> dict:
    rows = [{"index": index} for index in range(row_count)]
    return {
        "schema_version": "backtest_detail_bundle.v3",
        "contract_id": "lo2cin4bt.backtest_detail_bundle.v3",
        "run_id": run_id,
        "backtest_id": backtest_id,
        "ohlc": [{"time": "2026-01-01", "close": 1.0}],
        "equity_series": rows,
        "benchmark_series": rows,
        "trade_rows": rows,
        "audit_rows": rows,
    }


def test_v2_initial_and_section_page_read_only_bounded_refs(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    store = SharedChartSeriesStore(registry)
    run_id = "run-bounded"
    index = store.compact_backtest_detail(run_id, _payload(run_id, "candidate-a"))
    _publish_shared_series(registry, run_id)

    original_load = store.load
    loaded_kinds: list[str] = []

    def record_load(run: str, ref: dict, *, expected_kind: str | None = None):
        loaded_kinds.append(str(expected_kind))
        return original_load(run, ref, expected_kind=expected_kind)

    with patch.object(store, "load", side_effect=record_load):
        initial = store.materialize_backtest_detail_initial(run_id, index)
        loaded_kinds.clear()
        page = store.materialize_backtest_detail_section_page(
            run_id, index, "trade_rows", page=2, page_size=10
        )

    assert len(initial["equity_series"]) == 120
    assert len(initial["trade_rows"]) == 50
    assert len(initial["audit_rows"]) == 50
    assert page["rows"] == [{"index": index} for index in range(10, 20)]
    assert page["total_rows"] == 120
    assert loaded_kinds == ["backtest_detail.section.trade_rows.page.1"]


def test_section_page_crosses_storage_boundary_and_reads_only_adjacent_pages(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    store = SharedChartSeriesStore(registry)
    run_id = "run-boundary"
    index = store.compact_backtest_detail(
        run_id, _payload(run_id, "candidate-a", row_count=1100)
    )
    _publish_shared_series(registry, run_id)
    original_load = store.load
    loaded_kinds: list[str] = []

    def record_load(run: str, ref: dict, *, expected_kind: str | None = None):
        loaded_kinds.append(str(expected_kind))
        return original_load(run, ref, expected_kind=expected_kind)

    with patch.object(store, "load", side_effect=record_load):
        page = store.materialize_backtest_detail_section_page(
            run_id, index, "trade_rows", page=2, page_size=300
        )

    assert page["rows"] == [{"index": value} for value in range(300, 600)]
    assert page["total_rows"] == 1100
    assert page["has_next"] is True
    assert loaded_kinds == [
        "backtest_detail.section.trade_rows.page.1",
        "backtest_detail.section.trade_rows.page.2",
    ]


def test_section_page_preserves_final_partial_page_metadata(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    store = SharedChartSeriesStore(registry)
    run_id = "run-final-page"
    index = store.compact_backtest_detail(
        run_id, _payload(run_id, "candidate-a", row_count=1100)
    )
    _publish_shared_series(registry, run_id)

    page = store.materialize_backtest_detail_section_page(
        run_id, index, "trade_rows", page=4, page_size=300
    )

    assert page["rows"] == [{"index": value} for value in range(900, 1100)]
    assert page["total_rows"] == 1100
    assert page["total_pages"] == 4
    assert page["has_next"] is False


def test_section_page_does_not_read_unrelated_sections(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    store = SharedChartSeriesStore(registry)
    run_id = "run-no-unrelated"
    index = store.compact_backtest_detail(
        run_id, _payload(run_id, "candidate-a", row_count=1100)
    )
    _publish_shared_series(registry, run_id)
    original_load = store.load
    loaded_kinds: list[str] = []

    def record_load(run: str, ref: dict, *, expected_kind: str | None = None):
        loaded_kinds.append(str(expected_kind))
        return original_load(run, ref, expected_kind=expected_kind)

    with patch.object(store, "load", side_effect=record_load):
        store.materialize_backtest_detail_section_page(
            run_id, index, "trade_rows", page=2, page_size=300
        )

    assert loaded_kinds
    assert all("trade_rows" in kind for kind in loaded_kinds)
    assert all("audit_rows" not in kind for kind in loaded_kinds)


def test_legacy_detail_index_fails_clear_without_materializing(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    service = BacktestDetailContractService(registry)
    run_id = "run-legacy"
    backtest_id = "candidate-a"
    path = service.artifact_path(run_id, backtest_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "schema_version": "backtest_detail_index.v1",
                "contract_id": "lo2cin4bt.backtest_detail_index.v1",
                "run_id": run_id,
                "backtest_id": backtest_id,
                "payload": {},
                "shared_series_refs": {},
            }
        ),
            encoding="utf-8",
    )
    registry.result_packages.publish(
        run_id=run_id,
        workflow="single",
        candidates=[{"candidate_id": backtest_id}],
        artifacts=[
            {
                "path": path,
                    "artifact_type": "backtest_detail_index",
                    "schema_version": "backtest_detail_index.v1",
                    "row_count": 1,
                    "candidate_id": backtest_id,
                }
        ],
    )

    with pytest.raises(ValueError, match="legacy.*bounded"):
        service.load_initial(run_id, backtest_id)


def test_detail_routes_are_selected_and_raw_download_is_file_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda self: None)
    app = create_app(tmp_path)
    service = app.state.app_service
    monkeypatch.setattr(
        service,
        "backtest_detail_initial",
        lambda run_id, backtest_id, **_kwargs: {
            "run_id": run_id,
            "backtest_id": backtest_id,
        },
    )
    monkeypatch.setattr(
        service,
        "backtest_detail_section",
        lambda run_id, backtest_id, section, *, page, page_size: {
            "run_id": run_id,
            "backtest_id": backtest_id,
            "section": section,
            "page": page,
            "page_size": page_size,
        },
    )
    raw_path = tmp_path / "candidate.detail.json"
    raw_path.write_text('{"raw": true}', encoding="utf-8")
    monkeypatch.setattr(
        service,
        "backtest_detail_raw_download",
        lambda run_id, backtest_id: (raw_path, "candidate.detail.json", False),
    )

    client = TestClient(app)
    initial = client.get("/api/app/backtests/run-a/candidate-a")
    section = client.get(
        "/api/app/backtests/run-a/candidate-a/sections/trade_rows?page=3&page_size=10"
    )
    raw = client.get("/api/app/backtests/run-a/candidate-a/export.raw")

    assert initial.json() == {"run_id": "run-a", "backtest_id": "candidate-a"}
    assert section.json()["backtest_id"] == "candidate-a"
    assert section.json()["page"] == 3
    assert raw.status_code == 200
    assert raw.json() == {"raw": True}
def _publish_shared_series(registry: AppRegistry, run_id: str) -> None:
    artifacts = []
    for path in registry.resolve_run_paths(run_id)["shared_series_dir"].rglob("*.json"):
        payload = json.loads(path.read_text(encoding="utf-8"))
        artifacts.append(
            {
                "path": path,
                "artifact_type": "chart_shared_series_json",
                "schema_version": str(payload["schema_version"]),
                "row_count": 1,
            }
        )
    registry.result_packages.publish(
        run_id=run_id,
        workflow="single",
        candidates=[{"candidate_id": "candidate-a"}],
        artifacts=artifacts,
    )

