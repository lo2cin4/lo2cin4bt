from pathlib import Path
import json
import shutil

import pytest

from app.runtime import AppRuntimeService
from backtester.EngineRequest_backtester import build_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
from validation_workflow.ConfigValidator_validation_workflow import ConfigValidator

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "backtester/contracts/strategy/examples"
CONFIGS = sorted(EXAMPLES.glob("wfa-run-*.json"))
CONFIGS += [path for path in sorted((ROOT / "workspace/wfa").glob("*.json"))
            if path.name not in {item.name for item in CONFIGS}]


@pytest.mark.parametrize("path", CONFIGS, ids=lambda path: path.stem)
def test_app_wfa_admission_reaches_engine_without_inventing_window(tmp_path, monkeypatch, path):
    """Exercise the app entrypoint, not just the already-correct WFA runner."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    strategy_relative = raw["strategy_run_path"]
    strategy_source = EXAMPLES / Path(strategy_relative).name
    if not strategy_source.exists():
        strategy_source = ROOT / strategy_relative
    strategy_target = tmp_path / strategy_relative
    strategy_target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(strategy_source, strategy_target)
    local_path = tmp_path / "workspace/wfa" / path.name
    local_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(path, local_path)
    path = local_path
    packet = ConfigLoader().load_config(str(path))
    assert packet is not None
    strategy = packet.backtester_config["strategy_run_config"]
    # A real window execution must still reject missing window bounds.
    with pytest.raises(ValueError, match="require workflow.window"):
        build_engine_request(strategy, run_scope="validation_train_window")
    request = build_engine_request(strategy, run_scope="single")
    workflow = strategy["platform"]["workflow_id"]
    assert request["workflow"]["workflow_id"] == workflow
    assert request["workflow"]["window"] is None
    assert preflight_execution_capability(request).workflow_id == workflow

    reached = []

    class NoNetworkEngine:
        def __init__(self, config_data, **kwargs):
            reached.append(config_data)

        def run(self):
            return None  # Stop after admission; no network or strategy execution.

    runtime = AppRuntimeService(tmp_path)
    monkeypatch.setattr(runtime, "_wfa_dependencies", lambda: (
        ConfigLoader, ConfigValidator, object, NoNetworkEngine,
    ))
    result = runtime.run_wfa_config(str(path), lambda *_: None)
    assert len(reached) == 1
    assert result["status"] == "failed"  # Deliberate test stop, not admission failure.
    assert result["failure"]["stage"] == "validation_workflow"


def test_wfa_engine_preserves_failure_reason(monkeypatch):
    from types import SimpleNamespace
    from validation_workflow.WalkForwardEngine_validation_workflow import WalkForwardEngine

    engine = WalkForwardEngine(SimpleNamespace(wfa_config={}))

    def fail():
        raise ValueError("source table is missing: example")

    monkeypatch.setattr(engine, "_run_canonical_workflow", fail)
    assert engine.run() is None
    assert engine.failure_message == "Validation workflow failed: source table is missing: example"
