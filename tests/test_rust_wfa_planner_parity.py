"""Compare the native planner against the production Python fold planner."""

import copy
import json
import os
import subprocess
from pathlib import Path

import pandas as pd
import pytest

from runtime_transport.rust_core_bridge import rust_core_profile
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
    UnifiedPortfolioWFARunner,
)

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = sorted((ROOT / "backtester/contracts/strategy/examples").glob("wfa-run-*.json"))


@pytest.fixture(scope="module")
def engine():
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT.parent / ".cache/rust-target"))
    binary = target / rust_core_profile() / ("engine_service_cli.exe" if os.name == "nt" else "engine_service_cli")
    if not binary.is_file():
        pytest.skip("Built engine_service_cli is required")
    return binary


def _plan(engine, repo, wrapper, timeline):
    return subprocess.run(
        [str(engine), "plan-wfa", str(repo), str(wrapper), str(timeline)],
        capture_output=True,
        check=False,
        timeout=15,
    )


def test_official_wfa_catalog_size():
    assert len(EXAMPLES) == 11


@pytest.mark.parametrize("wrapper", EXAMPLES, ids=lambda wrapper: wrapper.stem)
def test_official_wfa_folds(engine, wrapper, tmp_path):
    loaded = ConfigLoader(repo_root=ROOT).load_required(str(wrapper))
    shell = loaded.raw_config
    source = loaded.frozen.strategy.path
    runner = UnifiedPortfolioWFARunner.__new__(UnifiedPortfolioWFARunner)
    runner.wfa_config = shell["wfa_config"]
    runner.strategy_config = loaded.frozen.strategy.normalized()
    # Deterministic prepared-session fixtures exercise the planner without
    # asking data providers for current market history.
    crypto = "btc" in wrapper.name
    labels = pd.date_range("2016-01-01", "2024-12-31", freq="D" if crypto else "B").strftime("%Y-%m-%d").tolist()
    runner._ordered_session_labels = labels
    runner._evaluation_session_labels = labels
    timeline = {"session_labels": labels}
    if "-1m-" in wrapper.name:
        counts = [1440 if index % 8 else 200 for index in range(len(labels))]
        timeline["decision_bar_counts"] = counts
        runner._decision_counts_for_sessions = lambda _: counts
    windows = runner._windows()
    expected = {
        "strategy_run_path": shell["strategy_run_path"],
        "resolved_strategy_run_path": source.relative_to(ROOT).as_posix(),
        "fold_count": len(windows),
        "train_size": runner._last_windowing_metadata["effective_train_size"],
        "test_size": runner._last_windowing_metadata["effective_test_size"],
        "step_size": runner._last_windowing_metadata["effective_step_size"],
        "windows": [{key: value.strftime("%Y-%m-%d") for key, value in row.items()} for row in windows],
    }
    timeline_file = tmp_path / "timeline.json"
    timeline_file.write_text(json.dumps(timeline), encoding="utf-8")
    result = _plan(engine, ROOT, wrapper, timeline_file)
    assert result.returncode == 0, result.stderr.decode()
    assert json.loads(result.stdout) == expected


@pytest.mark.parametrize(
    ("section", "key", "value"),
    [
        (None, "strategy_run_path", "../escape.json"),
        (None, "strategy_run_path", "missing.json"),
        (None, "schema_version", "wfa_run.v2"),
        ("platform", "workflow_id", "parameter_matrix"),
        ("windowing", "mode", "anchored"),
        ("windowing", "size_mode", "fixed"),
        ("windowing", "size_mode", "ratio"),
        ("optimizer", "type", "optuna"),
        ("optimizer", "primary_objective", "total_return"),
        ("acceptance", "min_trade_count", 1),
    ],
)
def test_invalid_wfa_fails_closed(engine, tmp_path, section, key, value):
    config = json.loads(EXAMPLES[0].read_bytes())
    strategy = ROOT / config["strategy_run_path"]
    (tmp_path / "source.json").write_bytes(strategy.read_bytes())
    config["strategy_run_path"] = "source.json"
    invalid = copy.deepcopy(config)
    (invalid if section is None else invalid[section])[key] = value
    if section == "windowing" and value == "ratio":
        invalid[section]["test_ratio"] = 0.9
    wrapper = tmp_path / "wfa.json"
    wrapper.write_text(json.dumps(invalid), encoding="utf-8")
    timeline = tmp_path / "timeline.json"
    timeline.write_text('{"session_labels":["2024-01-01","2024-01-02"]}', encoding="utf-8")
    with pytest.raises(ValueError):
        ConfigLoader(repo_root=tmp_path).load_required(str(wrapper))
    outcome = _plan(engine, tmp_path, wrapper, timeline)
    assert outcome.returncode != 0 and outcome.stderr and not outcome.stdout
