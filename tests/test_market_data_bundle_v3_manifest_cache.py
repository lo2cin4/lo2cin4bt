from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from jsonschema import ValidationError

import dataloader.market_data_bundle as bundle_module
from dataloader.market_data_bundle import MarketDataBundleV3

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / 'backtester/contracts/runtime/examples/market-data-bundle-v3.example.json'
SCHEMA = ROOT / 'backtester/contracts/runtime/market-data-bundle-v3.schema.json'


def _setup(tmp_path, monkeypatch):
    manifest = tmp_path / 'manifest.json'
    manifest.write_bytes(EXAMPLE.read_bytes())
    schema = tmp_path / 'schema.json'
    schema.write_bytes(SCHEMA.read_bytes())
    monkeypatch.setattr(bundle_module, '_V3_MANIFEST_SCHEMA_PATH', schema)
    calls = []
    original = bundle_module.validate_market_data_bundle_v3_manifest
    def counted(value, **kwargs):
        calls.append(1)
        return original(value, **kwargs)
    monkeypatch.setattr(bundle_module, 'validate_market_data_bundle_v3_manifest', counted)
    return manifest, schema, calls


def test_manifest_cache_exact_content_and_mutation_isolation(tmp_path, monkeypatch):
    path, _, calls = _setup(tmp_path, monkeypatch)
    handle = MarketDataBundleV3(path)
    first = handle.read_manifest()
    first['execution_stream']['symbols'].append('MUTATED')
    second = handle.read_manifest()
    assert 'MUTATED' not in second['execution_stream']['symbols']
    assert len(calls) == 1
    assert MarketDataBundleV3(path).read_manifest() == second
    assert len(calls) == 2


def test_manifest_cache_rejects_same_size_same_mtime_change(tmp_path, monkeypatch):
    path, _, calls = _setup(tmp_path, monkeypatch)
    handle = MarketDataBundleV3(path)
    original = path.read_bytes()
    handle.read_manifest()
    stat = path.stat()
    altered = original.replace(b'market_data_bundle.v3', b'market_data_bundle.v4', 1)
    assert len(altered) == len(original) and altered != original
    path.write_bytes(altered)
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    with pytest.raises(ValueError, match='unexpected schema_version'):
        handle.read_manifest()
    assert len(calls) == 1
    path.write_bytes(original)
    assert handle.read_manifest()['schema_version'] == 'market_data_bundle.v3'
    assert len(calls) == 1
    valid_change = original.replace(b'execution_1d', b'execution_2d')
    assert len(valid_change) == len(original) and valid_change != original
    path.write_bytes(valid_change)
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert handle.read_manifest()['execution_stream']['stream_id'] == 'execution_2d'
    assert len(calls) == 2


def test_manifest_cache_revalidates_changed_schema_and_failed_content(tmp_path, monkeypatch):
    path, schema, calls = _setup(tmp_path, monkeypatch)
    handle = MarketDataBundleV3(path)
    original = path.read_bytes()
    handle.read_manifest()
    bad = json.loads(original)
    del bad['execution_stream']
    path.write_text(json.dumps(bad), encoding='utf-8')
    with pytest.raises(ValidationError):
        handle.read_manifest()
    path.write_bytes(original)
    assert handle.read_manifest()['schema_version'] == 'market_data_bundle.v3'
    strict = json.loads(schema.read_text(encoding='utf-8'))
    strict['not'] = {}
    schema.write_text(json.dumps(strict), encoding='utf-8')
    with pytest.raises(ValidationError):
        handle.read_manifest()
    assert len(calls) == 3
