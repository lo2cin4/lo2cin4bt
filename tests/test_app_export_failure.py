from pathlib import Path

import pandas as pd
import pytest

from app.runtime.runtime import AppRuntimeService
from app.runtime import run_orchestration as orchestration


@pytest.mark.parametrize("failure_method", ["_collect_autorunner_artifacts", "_write_backtest_chart_payloads", "_publish_result_package"])
def test_export_failure_closes_registry_and_preserves_completed_compute(tmp_path, monkeypatch, failure_method):
    runtime = AppRuntimeService(tmp_path)
    run_id = "export-failure"
    config = Path(__file__).resolve().parents[1] / "tests/fixtures/retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
    monkeypatch.setattr(runtime, "_new_run_id", lambda: run_id)

    class Bundle:
        content_hash = "a" * 64
        bundle_id = "export-test-bundle"
        manifest_path = tmp_path / "manifest.json"

        def read_manifest(self):
            return {"schema_version": "market_data_bundle.v3", "bundle_id": self.bundle_id, "tables": []}

        def primary_frame(self, *, financial_window=None):
            return pd.DataFrame({"Time": pd.to_datetime(["2026-01-01"])})

        def artifact_paths(self):
            return []

    class Loader:
        def __init__(self, **kwargs):
            pass

        def load_market_data_bundle(self, *args, **kwargs):
            return Bundle()

    class Runner:
        def __init__(self, **kwargs):
            pass

        def run_backtest(self, *args, **kwargs):
            return {"resolved_engine_mode": "rust", "exported_files": []}

    monkeypatch.setattr(orchestration, "_autorunner_data_loader_cls", lambda: Loader)
    monkeypatch.setattr(orchestration, "_autorunner_backtest_runner_cls", lambda: Runner)
    for name in ["_write_run_snapshot", "_write_portfolio_matrix_summary", "_run_result_validation_stage", "_write_backtest_result_index", "_cash_ledger_metrics_unavailable", "_run_metrics_stage", "_run_statanalyser_stage"]:
        monkeypatch.setattr(runtime, name, lambda *args, **kwargs: None)
    monkeypatch.setattr(runtime, "_collect_autorunner_artifacts", lambda **kwargs: [])
    monkeypatch.setattr(runtime, "_normalize_managed_artifact_names", lambda **kwargs: kwargs["artifacts"])
    monkeypatch.setattr(runtime, "_build_dataloader_health", lambda **kwargs: {"warnings": []})
    monkeypatch.setattr(runtime, "_write_data_lineage_manifest", lambda **kwargs: {})
    monkeypatch.setattr(runtime, "_build_artifact_manifest", lambda *args: {"artifacts": []})
    monkeypatch.setattr(runtime, "_write_backtest_chart_payloads", lambda *args: [])
    monkeypatch.setattr(runtime, "_completion_backtest_detail_artifacts", lambda *args: [])
    monkeypatch.setattr(runtime, "_finalize_data_lineage_manifest_links", lambda *args: {})

    def fail(*args, **kwargs):
        raise TimeoutError("export packet did not finish")

    monkeypatch.setattr(runtime, failure_method, fail)
    result = runtime.run_autorunner_config(str(config), lambda *args: None)
    registry = runtime.registry.load_registry_entry(run_id)
    stages = runtime.registry.load_stage_status(run_id)
    assert result["status"] == registry["status"] == "failed"
    assert registry["completed_at"]
    assert result["failure"]["stage"] == "app_export"
    assert "export packet did not finish" in registry["failure"]["message"]
    by_name = {stage["stage"]: stage for stage in stages["stages"]}
    assert by_name["backtester"]["status"] == "completed"
    assert by_name["app_export"]["status"] == "failed"
    assert by_name["app_export"]["failure"] == result["failure"]
