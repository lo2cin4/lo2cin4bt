from pathlib import Path

import pytest

from autorunner.DataLoader_autorunner import DataLoaderAutorunner
from backtester.EngineRequest_backtester import build_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import ExecutionCapabilityPreflightError
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader


@pytest.mark.parametrize("name", [
    "wfa-run-qqq-yfinance-daily-sma-cross-example.json",
    "wfa-run-btcusdt-binance-1m-sma-wide-matrix-example.json",
])
def test_wfa_input_reaches_data_spec_only_after_input_admission(monkeypatch, tmp_path, name):
    import autorunner.DataLoader_autorunner as module

    root = Path(__file__).resolve().parents[1]
    path = root / "backtester/contracts/strategy/examples" / name
    packet = ConfigLoader(repo_root=root).load_required(str(path))
    request = build_engine_request(packet.backtester_config["strategy_run_config"], run_scope="single")
    reached = []
    def stop_at_spec(*args):
        reached.append(True)
        raise RuntimeError("data spec reached")
    monkeypatch.setattr(module, "market_data_spec_from_requirements", stop_at_spec)
    with pytest.raises(RuntimeError, match="data spec reached"):
        DataLoaderAutorunner().load_market_data_bundle(request, output_root=tmp_path, input_purpose="validation")
    assert reached == [True]
    request["strategy"]["strategy_profile_id"] = "missing_profile"
    with pytest.raises(ExecutionCapabilityPreflightError):
        DataLoaderAutorunner().load_market_data_bundle(request, output_root=tmp_path, input_purpose="validation")
    assert reached == [True]
