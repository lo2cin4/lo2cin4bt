import json
import os
from pathlib import Path

import pandas as pd
import pytest

from app.api.payloads import AppPayloadService
from app.api.shared_chart_series import SharedChartSeriesStore
from app.runtime.registry import AppRegistry
from app.runtime.result_package import ResultPackageError
from runtime_contracts.windows_path_io import io_path


def test_ai_readable_output_keeps_shared_metrics_series_indexed(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "run-ai-shared"
    paths = registry.build_run_paths(run_id)
    points = 2_000
    overview = {
        "schema_version": "1.28",
        "contract_id": "lo2cin4bt-app-metrics-overview-payload-v1",
        "run_id": run_id,
        "series": [
            {
                "backtest_id": "candidate-a",
                "label": "Candidate A",
                "x": [f"2026-01-{(index % 28) + 1:02d}" for index in range(points)],
                "y": [101.0 + index for index in range(points)],
            }
        ],
        "benchmark_series": None,
    }
    store = SharedChartSeriesStore(registry)
    store.write_json(
        paths["chart_payload_dir"] / "metrics_overview_payload.json",
        store.compact_metrics_overview(run_id, overview),
    )
    chart_artifacts = []
    for path in paths["chart_payload_dir"].rglob("*.json"):
        payload = json.loads(path.read_text(encoding="utf-8"))
        chart_artifacts.append(
            {
                "artifact_type": "metrics_overview_json",
                "path": path,
                "schema_version": str(payload.get("schema_version") or "json.v1"),
                "row_count": 1,
            }
        )
    registry.publish_result_package(
        run_id=run_id,
        workflow="single_backtest",
        candidates=[{"candidate_id": "candidate-a"}],
        artifacts=chart_artifacts,
    )

    output_path = service.ensure_ai_readable_output(run_id, module="autorunner")
    output = json.loads(output_path.read_text(encoding="utf-8"))

    embedded = output["source_payloads"]["metrics_overview_payload"]
    assert embedded["schema_version"] == "1.28"
    assert embedded["series"][0]["backtest_id"] == "candidate-a"
    assert "x" not in embedded["series"][0]
    assert "y" not in embedded["series"][0]
    assert embedded["data_delivery"] == {
        "schema_version": "metrics_response_budget.v1",
        "mode": "summary",
        "full_series_included": False,
        "series_count": 1,
        "series_endpoint": f"/api/app/metrics/{run_id}/series",
    }
    assert output_path.stat().st_size < 100_000


def test_ai_readable_output_does_not_embed_nested_shared_series_json(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "run-ai-nested-shared"
    paths = registry.build_run_paths(run_id)
    nested = paths["chart_payload_dir"] / "shared_series" / "curve.json"
    nested.parent.mkdir(parents=True, exist_ok=True)
    nested.write_text(json.dumps({"schema_version": "chart_shared_series.v1", "y": list(range(20_000))}), encoding="utf-8")
    top_level = paths["chart_payload_dir"] / "metrics_overview_payload.json"
    top_level.write_text(json.dumps({"schema_version": "9.9", "rows": [{"sharpe": 1.2}]}), encoding="utf-8")
    registry.publish_result_package(
        run_id=run_id,
        workflow="single_backtest",
        candidates=[{"candidate_id": "candidate-a"}],
        artifacts=[
            {"artifact_type": "chart_shared_series_json", "path": nested, "schema_version": "chart_shared_series.v1", "row_count": 1},
            {"artifact_type": "metrics_overview_json", "path": top_level, "schema_version": "9.9", "row_count": 1},
        ],
    )
    verified_paths = []
    original_verify = registry.verified_artifact_path

    def track_verify(selected_run_id, item):
        verified_paths.append(Path(str(item.get("path") or "")))
        return original_verify(selected_run_id, item)

    registry.verified_artifact_path = track_verify

    output_path = service.ensure_ai_readable_output(run_id, module="autorunner")
    output = json.loads(output_path.read_text(encoding="utf-8"))

    assert set(output["source_payloads"]) == {"metrics_overview_payload"}
    assert nested not in verified_paths
    assert output_path.stat().st_size < 100_000


def test_ai_readable_output_auto_embeds_payload_metrics_and_artifact_columns(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "20260515_ai_pack"
    paths = registry.build_run_paths(run_id)

    registry.write_registry_entry(
        {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-run-registry-v1",
            "run_id": run_id,
            "module": "autorunner",
            "entrypoint": "test",
            "status": "completed",
            "created_at": "2026-05-15T00:00:00+08:00",
            "completed_at": "2026-05-15T00:00:01+08:00",
            "config_filename": "example.json",
        }
    )
    registry.write_stage_status(
        run_id,
        {"schema_version": "1.0", "status": "completed", "stages": []},
    )
    chart_payload = {
        "schema_version": "9.9",
        "contract_id": "test-future-payload",
        "run_id": run_id,
        "rows": [
            {
                "total_return": 0.12,
                "future_metric_score": 2.5,
            }
        ],
    }
    chart_path = paths["chart_payload_dir"] / "metrics_overview_payload.json"
    chart_path.write_text(json.dumps(chart_payload), encoding="utf-8")
    lineage_path = registry.write_snapshot_file(
        run_id,
        "data_lineage_manifest.json",
        {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-data-lineage-manifest-v1",
            "run_id": run_id,
            "lineage_status": "partial",
        },
    )

    table_path = paths["snapshot_dir"] / "future_metrics.parquet"
    pd.DataFrame(
        {
            "backtest_id": ["a", "b"],
            "future_artifact_score": [1.1, 1.4],
        }
    ).to_parquet(table_path, index=False)
    registry.publish_result_package(
        run_id=run_id,
        workflow="single_backtest",
        candidates=[{"candidate_id": "a"}, {"candidate_id": "b"}],
        artifacts=[
            {
                "artifact_type": "metricstracker_parquet",
                "path": table_path,
                "schema_version": "metricstracker_parquet.v1",
                "row_count": 2,
            },
            {
                "artifact_type": "metrics_overview_json",
                "path": chart_path,
                "schema_version": "9.9",
                "row_count": 1,
            },
            {
                "artifact_type": "data_lineage_manifest_json",
                "path": lineage_path,
                "schema_version": "1.0",
                "row_count": 1,
            },
        ],
    )

    output_path = service.ensure_ai_readable_output(run_id, module="autorunner")
    payload = json.loads(output_path.read_text(encoding="utf-8"))

    assert payload["contract_id"] == "lo2cin4bt-app-ai-readable-output-v1"
    assert (
        payload["source_payloads"]["metrics_overview_payload"]["rows"][0][
            "future_metric_score"
        ]
        == 2.5
    )
    assert (
        payload["snapshot_payloads"]["data_lineage_manifest"]["contract_id"]
        == "lo2cin4bt-app-data-lineage-manifest-v1"
    )
    field_paths = {item["path"] for item in payload["metric_field_catalog"]["fields"]}
    assert (
        "source_payloads.metrics_overview_payload.rows[].future_metric_score"
        in field_paths
    )
    table_profile = payload["artifact_table_profiles"][0]
    assert "future_artifact_score" in table_profile["columns"]
    assert table_profile["numeric_summary"]["future_artifact_score"]["max"] == 1.4

    manifest = registry.load_artifact_manifest(run_id)
    assert any(
        item.get("artifact_type") == "ai_readable_output_json"
        for item in manifest["artifacts"]
    )
    ai_artifact = next(
        item
        for item in manifest["artifacts"]
        if item.get("artifact_type") == "ai_readable_output_json"
    )
    assert ai_artifact["schema_version"] == "1.0"
    assert ai_artifact["content_hash"].startswith("sha256:")
    assert ai_artifact["size_bytes"] > 0
    registry_entry = registry.load_registry_entry(run_id)
    assert registry_entry["artifacts_total"] == len(manifest["artifacts"])
    assert registry_entry["artifacts_ready"] == len(manifest["artifacts"])


def test_latest_runs_summary_keeps_lineage_registry_fields(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    run_id = "20260515_lineage_summary"
    paths = registry.build_run_paths(run_id)

    registry.write_registry_entry(
        {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-run-registry-v1",
            "run_id": run_id,
            "module": "autorunner",
            "entrypoint": "test",
            "status": "completed",
            "created_at": "2026-05-15T00:00:00+08:00",
            "completed_at": "2026-05-15T00:00:01+08:00",
            "config_filename": "example.json",
            "symbol": "QQQ",
            "execution_stream_id": "execution_daily",
            "decision_stream_id": "execution_daily",
            "execution_bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "alignment": "session_open",
            },
            "strategy_mode": "auto",
            "semantic_label": "example",
            "display_label": "Example",
            "run_type": "test",
            "data_lineage_manifest_path": str(paths["data_lineage_manifest"]),
            "lineage_status": "partial",
            "warning_count": 0,
            "error_count": 0,
        }
    )

    summary = registry.list_runs()[0]
    assert summary["data_lineage_manifest_path"] == str(paths["data_lineage_manifest"])
    assert summary["lineage_status"] == "partial"


def test_ai_readable_output_does_not_profile_manifest_paths_outside_repo(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    run_id = "20260515_malicious_manifest"
    outside = tmp_path.parent / "outside_payload.csv"
    outside.write_text("secret\n1\n", encoding="utf-8")

    registry.write_registry_entry(
        {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-run-registry-v1",
            "run_id": run_id,
            "module": "autorunner",
            "entrypoint": "test",
            "status": "completed",
            "created_at": "2026-05-15T00:00:00+08:00",
            "completed_at": "2026-05-15T00:00:01+08:00",
            "config_filename": "example.json",
        }
    )
    registry.write_stage_status(
        run_id, {"schema_version": "1.0", "status": "completed", "stages": []}
    )
    with pytest.raises(ResultPackageError, match="artifact_path_escape"):
        registry.publish_result_package(
            run_id=run_id,
            workflow="single_backtest",
            candidates=[{"candidate_id": "candidate-a"}],
            artifacts=[
                {
                    "artifact_type": "metricstracker_parquet",
                    "path": outside,
                    "schema_version": "metricstracker_parquet.v1",
                    "row_count": 1,
                }
            ],
        )


def test_ai_readable_profiles_long_cash_valuation_parquet(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "cash-ai-long-valuation-profile"
    long_dir = registry.app_paths["root"] / "managed_artifacts" / "cash"
    while len(str(long_dir / "cash_valuation_series.v1.parquet")) <= 280:
        long_dir = long_dir / (
            f"long-path-segment-{len(long_dir.parts):02d}-0123456789"
        )
    os.makedirs(io_path(long_dir), exist_ok=True)
    table_path = long_dir / "cash_valuation_series.v1.parquet"
    pd.DataFrame(
        {
            "stable_mark_event_id": ["request-1::mark:1", "request-1::mark:2"],
            "event_time_ns": [1_720_209_600_000_000_000, 1_720_296_000_000_000_000],
            "cash_atoms": [1_000_000, 1_005_000],
            "nav_atoms": [1_000_000, 1_025_000],
        }
    ).to_parquet(io_path(table_path), index=False)
    assert len(str(table_path)) > 260

    registry.publish_result_package(
        run_id=run_id,
        workflow="single_backtest",
        candidates=[{"candidate_id": "candidate-a"}],
        artifacts=[
            {
                "artifact_type": "cash_valuation_series.v1",
                "path": table_path,
                "schema_version": "cash_valuation_series.v1",
                "row_count": 2,
                "candidate_id": "candidate-a",
            }
        ],
    )

    output_path = service.ensure_ai_readable_output(run_id, module="autorunner")
    output = json.loads(output_path.read_text(encoding="utf-8"))
    profile = next(
        item
        for item in output["artifact_table_profiles"]
        if item["artifact_type"] == "cash_valuation_series.v1"
    )

    assert profile["status"] == "profiled"
    assert profile["row_count"] == 2
    assert profile["column_count"] == 4
    assert profile["columns"] == [
        "stable_mark_event_id",
        "event_time_ns",
        "cash_atoms",
        "nav_atoms",
    ]
    assert profile["numeric_summary"]["nav_atoms"] == {
        "count": 2,
        "min": 1_000_000.0,
        "max": 1_025_000.0,
        "mean": 1_012_500.0,
        "last": 1_025_000.0,
    }
