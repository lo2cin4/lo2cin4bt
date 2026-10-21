"""Artifact discovery includes long names and retains canonical stored paths."""
from pathlib import Path

from app.runtime.runtime import AppRuntimeService
from runtime_contracts.windows_path_io import io_path


def test_directory_collection_keeps_long_path_metadata(tmp_path):
    root = tmp_path / ('a' * 70) / ('b' * 70) / ('c' * 70)
    source = root / 'nested' / 'metrics_metadata.json'
    Path(io_path(source.parent)).mkdir(parents=True)
    Path(io_path(source)).write_text('[]', encoding='utf-8')
    assert len(str(source)) > 260
    runtime = AppRuntimeService(tmp_path / 'app')
    assert runtime._collect_directory_artifacts(root) == [source]
