"""Formal config-series identity and latest-run projection contracts."""

from __future__ import annotations

import copy
import json

from app.api.service import AppAPIService
from app.runtime.registry import AppRegistry
from app.runtime.strategy_series import (
    ISOLATED_ID_PREFIX,
    SERIES_ID_PREFIX,
    load_strategy_series_identity,
    strategy_series_id,
)


def strategy_config(*, end_date: str = "2026-08-01", label: str = "Shown title"):
    return {
        "schema_version": "strategy_run",
        "platform": {
            "workflow_id": "single_backtest",
            "display_label": label,
        },
        "data": {"provider": "yfinance", "end_date": end_date},
        "metadata": {"strategy_id": "stable_strategy"},
    }


def test_series_identity_is_canonical_but_not_title_based():
    first = strategy_config(label="Same title")
    reordered = json.loads(json.dumps(first, sort_keys=True))
    assert strategy_series_id(first) == strategy_series_id(reordered)
    assert strategy_series_id(first).startswith(SERIES_ID_PREFIX)
    retitled = strategy_config(label="Different presentation title")
    assert strategy_series_id(first) == strategy_series_id(retitled)
    changed = strategy_config(end_date="2026-09-01", label="Same title")
    assert strategy_series_id(first) != strategy_series_id(changed)


def test_missing_or_invalid_snapshot_is_never_merged(tmp_path):
    registry = AppRegistry(tmp_path)
    registry.build_run_paths("missing")
    missing = load_strategy_series_identity(registry, "missing")
    assert missing.status == "isolated"
    assert missing.series_id.startswith(ISOLATED_ID_PREFIX)
    registry.write_snapshot_file("invalid", "strategy_run.json", {"not": "a contract"})
    invalid = load_strategy_series_identity(registry, "invalid")
    assert invalid.status == "isolated"
    assert invalid.series_id != missing.series_id


def test_metrics_selector_retains_history_and_marks_latest(tmp_path):
    registry = AppRegistry(tmp_path)
    for run_id, config in (
        ("old", strategy_config()),
        ("new", strategy_config()),
        ("changed", strategy_config(end_date="2026-09-01")),
    ):
        registry.write_snapshot_file(run_id, "strategy_run.json", config)
    service = object.__new__(AppAPIService)
    service.registry = registry
    rows = [
        {"run_id": "old", "config_filename": "same.json", "created_at": "2026-08-01"},
        {"run_id": "new", "config_filename": "same.json", "created_at": "2026-08-02"},
        {
            "run_id": "changed",
            "config_filename": "same.json",
            "created_at": "2026-08-03",
        },
    ]
    selected = service._metrics_runs_with_history(copy.deepcopy(rows))
    assert {row["run_id"] for row in selected} == {"old", "new", "changed"}
    latest = next(row for row in selected if row["run_id"] == "new")
    assert latest["history_count"] == 2
    assert latest["is_latest"] is True
    assert next(row for row in selected if row["run_id"] == "old")["is_latest"] is False
