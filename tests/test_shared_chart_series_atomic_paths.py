"""Shared writer regressions; all files belong to pytest's isolated temp root."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile

import pytest

from app.api.shared_chart_series import SharedChartSeriesStore
from app.runtime.registry import AppRegistry


def _native(path):
    text = os.path.abspath(path)
    if os.name == "nt" and not text.startswith("\\\\?\\"):
        text = "\\\\?\\UNC\\" + text[2:] if text.startswith("\\\\") else "\\\\?\\" + text
    return Path(text)


@pytest.mark.parametrize("length", [250, 280, 350])
def test_atomic_json_roundtrip_at_long_final_paths(tmp_path, length):
    # 250 + the old temporary suffix's 18 characters crosses MAX_PATH.
    parent = tmp_path
    while len(str(parent / ("a" * 64 + ".json"))) + 51 < length:
        parent /= "d" * 50
    padding = length - len(str(parent / ("a" * 64 + ".json"))) - 1
    if padding > 0:
        parent /= "d" * padding
    path = parent / ("a" * 64 + ".json")
    assert len(str(path)) == length
    payload = {"value": [1, 2, 3], "label": "長路徑"}
    SharedChartSeriesStore.write_json(path, payload)
    assert SharedChartSeriesStore.read_json(path) == payload
    assert list(_native(parent).iterdir()) == [_native(path)]


def test_exclusive_temp_collision_preserves_other_file(tmp_path, monkeypatch):
    collision = tmp_path / ".s-collision.tmp"
    collision.write_bytes(b"another writer owns this")
    monkeypatch.setattr(tempfile, "_get_candidate_names", lambda: iter(["collision", "unique"]))
    destination = tmp_path / "result.json"
    SharedChartSeriesStore.write_json(destination, {"value": 1})
    assert collision.read_bytes() == b"another writer owns this"
    assert set(tmp_path.iterdir()) == {collision, destination}


def test_failed_replace_keeps_previous_payload_and_removes_owned_temp(tmp_path, monkeypatch):
    destination = tmp_path / "result.json"
    destination.write_bytes(b'{"value":"old"}')

    def fail_replace(source, target):
        assert Path(source).parent == Path(target).parent
        assert json.loads(Path(source).read_text()) == {"value": "new"}
        raise PermissionError("injected publication failure")

    monkeypatch.setattr(os, "replace", fail_replace)
    with pytest.raises(PermissionError, match="injected publication failure"):
        SharedChartSeriesStore.write_json(destination, {"value": "new"})
    assert destination.read_bytes() == b'{"value":"old"}'
    assert list(tmp_path.iterdir()) == [destination]


def test_concurrent_publish_uses_independent_owned_temps(tmp_path):
    payloads = [{"writer": i, "value": [i] * 2000} for i in range(32)]

    def publish(payload):
        destination = tmp_path / (str(payload["writer"]) + ".json")
        SharedChartSeriesStore.write_json(destination, payload)
        assert SharedChartSeriesStore.read_json(destination) == payload

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(publish, payloads))
    assert len(list(tmp_path.iterdir())) == len(payloads)


def test_long_shared_series_reuses_identity_and_rejects_tamper(tmp_path):
    root = tmp_path / ("r" * 100)
    store = SharedChartSeriesStore(AppRegistry(root))
    run_id = "run-long-shared"
    value = {"x": ["2026-01-01"], "y": [100.0]}
    first = store.put(run_id, "chart_xy", value)
    assert first == store.put(run_id, "chart_xy", value)
    path = root / "outputs/app/chart_payloads" / run_id / "shared_series" / (first["series_id"] + ".json")
    assert len(str(path)) > 260
    assert len(list(_native(path.parent).iterdir())) == 1
    assert store._load_envelope(run_id, first, expected_kind="chart_xy", verify_package=False) == value
    envelope = json.loads(_native(path).read_text())
    envelope["value"]["y"][0] = 999.0
    _native(path).write_text(json.dumps(envelope))
    with pytest.raises(ValueError, match="content hash"):
        store.put(run_id, "chart_xy", value)
