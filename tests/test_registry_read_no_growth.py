import hashlib
import os
import pytest
from app.runtime.registry import AppRegistry


def test_unchanged_list_runs_does_not_rewrite_cache(tmp_path, monkeypatch):
    registry = AppRegistry(tmp_path)
    expected = registry.list_runs()
    cache = registry.app_paths['latest_runs']
    os.utime(cache, ns=(1_600_000_000_000_000_000, 1_600_000_000_000_000_000))
    before = (hashlib.sha256(cache.read_bytes()).hexdigest(), cache.stat().st_mtime_ns)
    writes = []
    original = registry._write_json
    def record(path, payload):
        writes.append(path)
        return original(path, payload)
    monkeypatch.setattr(registry, '_write_json', record)
    assert registry.list_runs() == expected
    assert registry.list_runs() == expected
    after = (hashlib.sha256(cache.read_bytes()).hexdigest(), cache.stat().st_mtime_ns)
    assert after == before
    assert writes == []


@pytest.mark.parametrize('damage', ['missing', 'corrupt'])
def test_latest_cache_rebuilds_and_tracks_authority(tmp_path, damage):
    registry = AppRegistry(tmp_path)
    cache = registry.app_paths['latest_runs']
    if cache.exists():
        cache.rename(tmp_path / 'initial-cache.saved')
    if damage == 'corrupt':
        cache.write_text('{broken', encoding='utf-8')
    assert registry.list_runs() == []
    authoritative = registry.app_paths['run_registry'] / 'one.json'
    registry._write_json(authoritative, {'run_id': 'one', 'status': 'running'})
    assert registry.list_runs()[0]['status'] == 'running'
    authoritative.rename(tmp_path / 'running-registry.saved')
    registry._write_json(authoritative, {'run_id': 'one', 'status': 'completed'})
    assert registry.list_runs()[0]['status'] == 'completed'
    authoritative.rename(tmp_path / 'completed-registry.saved')
    assert registry.list_runs() == []
