from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from app.api.service import AppAPIService


def test_cash_selector_reuses_verified_header_without_rebuilding_calendar(tmp_path):
    (tmp_path / "cash_ledger_validation.json").write_text("{}")
    (tmp_path / "backtest_result_index.json").write_text("{}")
    service = AppAPIService.__new__(AppAPIService)
    service.registry = SimpleNamespace(resolve_run_paths=lambda _: {"snapshot_dir": tmp_path})
    summary = {"asset_label": "ASSET", "logic_steps": []}
    manifest = {"artifacts": []}
    service._current_metrics_header = Mock(return_value=(summary, manifest))
    service._decorate_run = Mock(return_value={"run_id": "run", "display_label": "saved name"})
    validation = {"schema_version": "cash_ledger_validation.v1", "status": "valid", "performance_claims": False, "candidate_id": "candidate"}
    index = {"backtests": [{"backtest_id": "candidate", "result_type": "cash_ledger_only", "performance_claims": False}]}
    with patch("app.api.service.AppPayloadService._load_json", side_effect=[validation,index]):
        result = service._cash_ledger_run_projection({"run_id":"run"})
    service._decorate_run.assert_called_once_with({"run_id":"run"}, strategy_summary=summary, manifest=manifest)
    assert result["display_label"] == "saved name"
    assert result["candidate_id"] == "candidate"


def test_cash_selector_keeps_legacy_fallback_when_no_saved_header(tmp_path):
    (tmp_path / "cash_ledger_validation.json").write_text("{}")
    (tmp_path / "backtest_result_index.json").write_text("{}")
    service = AppAPIService.__new__(AppAPIService)
    service.registry = SimpleNamespace(resolve_run_paths=lambda _: {"snapshot_dir": tmp_path})
    service._current_metrics_header = Mock(return_value=None)
    service._decorate_run = Mock(return_value={"run_id":"run"})
    validation = {"schema_version":"cash_ledger_validation.v1","status":"valid","performance_claims":False,"candidate_id":"candidate"}
    index = {"backtests":[{"backtest_id":"candidate","result_type":"cash_ledger_only","performance_claims":False}]}
    with patch("app.api.service.AppPayloadService._load_json",side_effect=[validation,index]):
        assert service._cash_ledger_run_projection({"run_id":"run"}) is not None
    service._decorate_run.assert_called_once_with({"run_id":"run"})
