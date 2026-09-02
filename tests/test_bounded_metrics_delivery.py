from __future__ import annotations

import json

import pytest

from app.api.shared_chart_series import SharedChartSeriesStore
from app.api.metrics_contract_payload import MetricsContractPayloadService
from app.runtime.registry import AppRegistry


def _write_index(tmp_path, count: int = 171):
    registry = AppRegistry(tmp_path)
    store = SharedChartSeriesStore(registry)
    run_id = "bounded-metrics-run"
    series = [
        {
            "series_id": f"candidate-{index}",
            "backtest_id": f"candidate-{index}",
            "label": f"Candidate {index}",
            "x": [f"2026-01-{(point % 28) + 1:02d}" for point in range(500)],
            "y": [100.0 + index + point / 10 for point in range(500)],
        }
        for index in range(count)
    ]
    payload = {
        "schema_version": "1.28",
        "contract_id": "lo2cin4bt-app-metrics-overview-payload-v1",
        "run_id": run_id,
        "rows": [{"backtest_id": f"candidate-{index}", "sharpe": index} for index in range(count)],
        "series": series,
        "benchmark_series": {
            "series_id": "benchmark",
            "label": "Benchmark",
            "x": series[0]["x"],
            "y": series[0]["y"],
        },
    }
    path = registry.build_run_paths(run_id)["chart_payload_dir"] / "metrics_overview_payload.json"
    store.write_json(path, store.compact_metrics_overview(run_id, payload))
    chart_files = sorted(path.parent.rglob("*.json"))

    def package_artifact(chart_file):
        chart_payload = json.loads(chart_file.read_text(encoding="utf-8"))
        rows = chart_payload.get("rows")
        return {
            "path": chart_file,
            "artifact_type": "shared_chart_series",
            "schema_version": chart_payload["schema_version"],
            "row_count": len(rows) if isinstance(rows, list) else 1,
        }

    registry.result_packages.publish(
        run_id=run_id,
        workflow="parameter_matrix",
        candidates=[{"candidate_id": f"candidate-{index}"} for index in range(count)],
        artifacts=[package_artifact(chart_file) for chart_file in chart_files],
    )
    return registry, store, run_id, path


def test_summary_overview_keeps_all_rows_but_never_materializes_171_curves(tmp_path):
    registry, _store, run_id, path = _write_index(tmp_path)
    service = MetricsContractPayloadService(registry)
    service.ensure = lambda _run_id, force=False: path  # type: ignore[method-assign]

    summary = service.load(run_id)

    assert len(summary["rows"]) == 171
    assert len(summary["series"]) == 171
    assert all("x" not in item and "y" not in item for item in summary["series"])
    assert summary["benchmark_series"] is not None
    assert "x" not in summary["benchmark_series"]
    assert path.stat().st_size > len(json.dumps(summary, separators=(",", ":")))
    assert summary["data_delivery"]["full_series_included"] is False


def test_metrics_overview_header_does_not_copy_ranking_or_portfolio_rows(tmp_path):
    _registry, store, run_id, path = _write_index(tmp_path)
    index = json.loads(path.read_text(encoding="utf-8"))

    header = store.materialize_metrics_overview_header(run_id, index)

    assert header["run_id"] == run_id
    assert "rows" not in header
    assert "portfolio" not in header


def test_selected_series_is_bounded_and_candidate_scoped(tmp_path):
    registry, _store, run_id, _path = _write_index(tmp_path)
    service = MetricsContractPayloadService(registry)
    service.ensure = lambda _run_id, force=False: _path  # type: ignore[method-assign]

    selected = service.load_series(
        run_id,
        candidate_ids=["candidate-42"],
        include_benchmark=False,
        point_limit=25,
    )

    assert [item["backtest_id"] for item in selected["series"]] == ["candidate-42"]
    assert len(selected["series"][0]["x"]) <= 25
    assert selected["benchmark_series"] is None
    assert selected["data_delivery"]["raw_data_available"] is True


def test_unbounded_series_request_fails_closed(tmp_path):
    registry, _store, run_id, _path = _write_index(tmp_path)
    service = MetricsContractPayloadService(registry)
    service.ensure = lambda _run_id, force=False: _path  # type: ignore[method-assign]

    with pytest.raises(ValueError, match="exceeds 8 candidates"):
        service.load_series(
            run_id,
            candidate_ids=[f"candidate-{index}" for index in range(9)],
        )
