import json
import os
from pathlib import Path

import pytest

from app.api.payloads import AppPayloadService
from app.runtime.registry import AppRegistry
from runtime_contracts.windows_path_io import io_path


def _publish_canonical_cash_bundle(registry: AppRegistry, run_id: str) -> None:
    canonical = registry.build_run_paths(run_id)["snapshot_dir"] / "canonical_result_bundle.json"
    canonical.write_text(json.dumps({"artifact_type": "cash_spot_bundle"}), encoding="utf-8")
    registry.publish_result_package(
        run_id=run_id,
        workflow="single_backtest",
        candidates=[{"candidate_id": "ordinary_candidate"}],
        artifacts=[{
            "path": canonical,
            "artifact_type": "canonical_result_bundle_json",
            "schema_version": "canonical_result_bundle.v1",
            "row_count": 1,
        }],
    )


def test_run_payload_generation_reports_each_postprocessing_step(
    tmp_path: Path, monkeypatch
) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "run-progress"
    registry.write_registry_entry({"run_id": run_id, "module": "autorunner"})
    _publish_canonical_cash_bundle(registry, run_id)
    monkeypatch.setattr(
        "app.api.metrics_contract_payload.MetricsContractPayloadService.ensure",
        lambda _self, _run_id: tmp_path / "metrics.json",
    )
    monkeypatch.setattr(
        service,
        "ensure_parameter_matrix_payload",
        lambda _run_id: tmp_path / "matrix.json",
    )
    monkeypatch.setattr(
        service,
        "ensure_ai_readable_output",
        lambda _run_id, module=None: tmp_path / "ai.json",
    )
    events = []

    service.ensure_run_payloads(
        run_id,
        module="autorunner",
        on_step=lambda event: events.append(event),
    )

    assert [event["substep"] for event in events] == [
        "metrics_overview_start",
        "metrics_overview_complete",
        "parameter_matrix_start",
        "parameter_matrix_complete",
        "ai_review_index_start",
        "ai_review_index_complete",
    ]
    assert all(event["stage"] == "postprocessing" for event in events)
    assert all(event["run_id"] == run_id for event in events)
    assert all(event["timestamp_utc"].endswith("Z") for event in events)


def test_cash_ledger_run_skips_performance_payloads_and_keeps_ai_review(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "cash-postprocessing-run"
    candidate_id = "cash_v3_postprocessing:single_backtest:fixed"
    registry.build_run_paths(run_id)
    registry.write_registry_entry(
        {"run_id": run_id, "module": "autorunner", "status": "completed"}
    )
    registry.write_snapshot_file(
        run_id,
        "cash_ledger_validation.json",
        {
            "schema_version": "cash_ledger_validation.v1",
            "status": "valid",
            "run_id": run_id,
            "candidate_id": candidate_id,
            "cash_ledger_status": "filled",
            "performance_claims": False,
            "metrics_status": {
                "status": "unavailable",
                "reason": "cash_ledger_only_no_performance",
            },
            "artifacts": [],
        },
    )
    registry.write_snapshot_file(
        run_id,
        "backtest_result_index.json",
        {
            "run_id": run_id,
            "backtests": [
                {
                    "backtest_id": candidate_id,
                    "strategy_id": candidate_id,
                    "result_type": "cash_ledger_only",
                    "performance_claims": False,
                }
            ],
        },
    )
    registry.publish_result_package(
        run_id=run_id,
        workflow="single_backtest",
        candidates=[{"candidate_id": candidate_id}],
        artifacts=[],
    )
    events = []

    created = service.ensure_run_payloads(
        run_id,
        module="autorunner",
        on_step=events.append,
    )

    assert created["metrics_overview"].startswith("skipped:")
    assert created["parameter_matrix"].startswith("skipped:")
    ai_output_path = Path(created["ai_readable_output"])
    assert ai_output_path.is_file()
    ai_output = json.loads(ai_output_path.read_text(encoding="utf-8"))
    assert ai_output["run_id"] == run_id
    assert ai_output["artifact_summary"]["total"] == 0
    assert [event["substep"] for event in events] == [
        "metrics_overview_start",
        "metrics_overview_complete",
        "parameter_matrix_start",
        "parameter_matrix_complete",
        "ai_review_index_start",
        "ai_review_index_complete",
    ]
    assert "not applicable" in events[1]["message"].lower()
    assert "not applicable" in events[3]["message"].lower()
    assert not (
        registry.build_run_paths(run_id)["chart_payload_dir"]
        / "asset_curve_compare.json"
    ).exists()


def test_cash_postprocessing_profiles_real_style_long_series_manifest(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "cash-long-manifest-postprocessing-run"
    candidate_id = "cash_v3_postprocessing:single_backtest:fixed"
    paths = registry.build_run_paths(run_id)
    registry.write_registry_entry(
        {"run_id": run_id, "module": "autorunner", "status": "completed"}
    )
    registry.write_snapshot_file(
        run_id,
        "cash_ledger_validation.json",
        {
            "schema_version": "cash_ledger_validation.v1",
            "status": "valid",
            "run_id": run_id,
            "candidate_id": candidate_id,
            "cash_ledger_status": "filled",
            "performance_claims": False,
            "artifacts": [],
        },
    )
    registry.write_snapshot_file(
        run_id,
        "backtest_result_index.json",
        {
            "run_id": run_id,
            "backtests": [
                {
                    "backtest_id": candidate_id,
                    "strategy_id": candidate_id,
                    "result_type": "cash_ledger_only",
                    "performance_claims": False,
                }
            ],
        },
    )
    managed = paths["snapshot_dir"] / "managed_artifacts" / "portfolio"
    managed = managed / "cash-runtime-v230"
    managed = managed / ("cash_v3_postprocessing_" + "x" * 90)
    manifest_path = (
        managed
        / "cash_valuation_series.v1"
        / "cash_valuation_series.v1.manifest.json"
    )
    assert len(str(manifest_path)) > 260
    os.makedirs(io_path(manifest_path.parent), exist_ok=True)
    with open(io_path(manifest_path), "w", encoding="utf-8") as manifest_file:
        json.dump(
            {
                "schema_version": "cash_valuation_series.v1",
                "candidate_id": candidate_id,
                "row_count": 6,
                "expected_mark_count": 6,
                "observed_mark_count": 6,
            },
            manifest_file,
        )
    registry.publish_result_package(
        run_id=run_id,
        workflow="single_backtest",
        candidates=[{"candidate_id": candidate_id}],
        artifacts=[
            {
                "path": manifest_path,
                "artifact_type": "cash_valuation_series_manifest.v1",
                "schema_version": "cash_valuation_series_manifest.v1",
                "row_count": 1,
                "candidate_id": candidate_id,
            }
        ],
    )
    events = []

    created = service.ensure_run_payloads(
        run_id,
        module="autorunner",
        on_step=events.append,
    )

    output = json.loads(Path(created["ai_readable_output"]).read_text(encoding="utf-8"))
    assert [event["substep"] for event in events][-2:] == [
        "ai_review_index_start",
        "ai_review_index_complete",
    ]
    profile = next(
        item
        for item in output["artifact_json_profiles"]
        if item["artifact_type"] == "cash_valuation_series_manifest.v1"
    )
    assert profile["status"] == "profiled"
    assert "row_count" in profile["top_level_keys"]
    assert profile["numeric_field_catalog"]["numeric_field_count"] == 3
    assert output["artifact_manifest"]["artifacts"][-1]["schema_version"] == (
        "cash_valuation_series_manifest.v1"
    )


def test_ordinary_autorunner_postprocessing_still_requires_plotbundle(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "ordinary-postprocessing-run"
    registry.build_run_paths(run_id)
    registry.write_registry_entry(
        {"run_id": run_id, "module": "autorunner", "status": "completed"}
    )
    _publish_canonical_cash_bundle(registry, run_id)

    with pytest.raises(FileNotFoundError, match="PlotBundle index not found"):
        service.ensure_run_payloads(run_id, module="autorunner")


def test_cash_ledger_snapshot_without_committed_candidate_still_requires_plotbundle(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    service = AppPayloadService(tmp_path, registry)
    run_id = "uncommitted-cash-postprocessing-run"
    candidate_id = "cash_v3_uncommitted:single_backtest:fixed"
    registry.build_run_paths(run_id)
    registry.write_registry_entry(
        {"run_id": run_id, "module": "autorunner", "status": "completed"}
    )
    registry.write_snapshot_file(
        run_id,
        "cash_ledger_validation.json",
        {
            "schema_version": "cash_ledger_validation.v1",
            "status": "valid",
            "run_id": run_id,
            "candidate_id": candidate_id,
            "cash_ledger_status": "filled",
            "performance_claims": False,
        },
    )
    registry.write_snapshot_file(
        run_id,
        "backtest_result_index.json",
        {
            "run_id": run_id,
            "backtests": [
                {
                    "backtest_id": candidate_id,
                    "strategy_id": candidate_id,
                    "result_type": "cash_ledger_only",
                    "performance_claims": False,
                }
            ],
        },
    )

    assert not service._is_committed_cash_ledger_only_run(run_id)
    from app.runtime.result_package import ResultPackageError

    with pytest.raises(ResultPackageError, match="committed candidate summary is missing"):
        service.ensure_run_payloads(run_id, module="autorunner")
