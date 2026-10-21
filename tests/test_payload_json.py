from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from app.api.payload_json import load_json
from runtime_contracts.windows_path_io import io_path


def _long_json_path(root: Path, *, filename: str = "cash_valuation_series.v1.manifest.json") -> Path:
    directory = root / "outputs" / "app" / "run_snapshots" / "run-1"
    directory = directory / "managed_artifacts" / "portfolio" / "cash-runtime-v230"
    directory = directory / ("cash_v3_ordinary_request_atoms_probe_" + "x" * 88)
    path = directory / "cash_valuation_series.v1" / filename
    assert len(str(path)) > 260
    return path


def test_load_json_reads_real_style_windows_long_path(tmp_path: Path) -> None:
    path = _long_json_path(tmp_path)
    os.makedirs(io_path(path.parent), exist_ok=True)
    expected = {
        "schema_version": "cash_valuation_series.v1",
        "candidate_id": "cash:single_backtest:base",
        "row_count": 6,
    }
    with open(io_path(path), "w", encoding="utf-8") as handle:
        json.dump(expected, handle)

    assert load_json(path, {}) == expected


def test_load_json_preserves_long_path_missing_and_invalid_semantics(
    tmp_path: Path,
) -> None:
    missing = _long_json_path(tmp_path)
    sentinel = {"fallback": True}
    assert load_json(missing, sentinel) is sentinel

    invalid = _long_json_path(tmp_path, filename="invalid.json")
    os.makedirs(io_path(invalid.parent), exist_ok=True)
    with open(io_path(invalid), "w", encoding="utf-8") as handle:
        handle.write("{")
    with pytest.raises(ValueError, match="Unable to read JSON artifact"):
        load_json(invalid, sentinel)
