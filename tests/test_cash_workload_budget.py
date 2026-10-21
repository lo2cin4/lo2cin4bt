"""Cash submission propagates a bounded per-job budget without changing defaults."""
from types import SimpleNamespace
import pytest
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester


@pytest.mark.parametrize("budget, expected_timeout, expected_idle", [(None, None, 120), (600, 600, 600)])
def test_cash_submission_budget_arguments(monkeypatch, tmp_path, budget, expected_timeout, expected_idle):
    from runtime_transport import rust_core_bridge
    captured = {}

    class SubmissionObserved(Exception):
        pass

    def execute(*args, **kwargs):
        captured.update(kwargs)
        raise SubmissionObserved()

    monkeypatch.setattr(rust_core_bridge, "_ENGINE_SERVICE_CLIENT", SimpleNamespace(execute_engine_request=execute))
    runner = object.__new__(UnifiedBacktestRunnerBacktester)
    monkeypatch.setattr(runner, "_direct_artifacts_request", lambda config: (True, str(tmp_path)))
    fill = {} if budget is None else {"rust_timeout_seconds": budget}
    request = {"strategy": {"strategy_id": "budget:single_backtest:fixed"}, "simulation": {"fill_model": fill}}
    bundle = SimpleNamespace(read_manifest=lambda: {}, manifest_path=tmp_path / "manifest.json")
    with pytest.raises(SubmissionObserved):
        runner._run_cash_ledger_only_v3(market_data_bundle=bundle, engine_request=request, strategy_config={}, export_config={})
    assert captured["timeout"] == expected_timeout
    assert captured["idle_heartbeat_timeout"] == expected_idle
