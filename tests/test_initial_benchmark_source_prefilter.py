import json
from pathlib import Path

import pytest

from backtester.InitialHoldBenchmark_backtester import resolve_source


class Registry:
    def __init__(self, root, candidates):
        self.root = root
        self.candidates = candidates
        self.result_packages = self
        self.loaded = []

    def resolve_run_paths(self, run_id):
        return {"snapshot_dir": self.root / run_id}

    def list_benchmark_source_runs(self, **kwargs):
        return [{"run_id": run_id} for run_id in self.candidates]

    def load_committed(self, run_id):
        self.loaded.append(run_id)
        raise ValueError(f"corrupt package {run_id}")


def write_config(root, run_id, data):
    path = root / run_id
    path.mkdir()
    (path / "run_config.json").write_text(json.dumps(data), encoding="utf-8")


def lookup(registry, source_run_id=None):
    return resolve_source(
        registry, "primary", {"data_requirements": {"provider_config": {"provider": "yfinance"}}},
        {"weights": {"SPY": 1}}, Path("unused"), source_run_id=source_run_id,
    )


def test_auto_prefilter_skips_only_definite_mismatch_and_checks_unknown(tmp_path):
    write_config(tmp_path, "primary", {"data": {"provider": "yfinance"}, "universe": {"symbols": ["XLB"]}})
    write_config(tmp_path, "unknown", {"data": {}, "universe": {"symbols": ["XLB"]}})
    write_config(tmp_path, "matching", {"data": {"provider": "yfinance"}, "universe": {"symbols": ["SPY"]}})
    registry = Registry(tmp_path, ["unknown", "missing", "matching"])
    with pytest.raises(ValueError, match="corrupt package matching"):
        lookup(registry)
    assert registry.loaded == ["unknown", "missing", "matching"]


def test_explicit_source_keeps_original_package_checks_even_when_mismatched(tmp_path):
    for run_id in ("primary", "explicit"):
        write_config(tmp_path, run_id, {"data": {"provider": "yfinance"}, "universe": {"symbols": ["XLB"]}})
    registry = Registry(tmp_path, [])
    with pytest.raises(ValueError, match="explicit source invalid: corrupt package explicit"):
        lookup(registry, source_run_id="explicit")
    assert registry.loaded == ["primary", "explicit"]
