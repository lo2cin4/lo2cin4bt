"""Indexed detail keeps candidate filters and empty-table rules on long paths."""
import hashlib
from pathlib import Path

import pandas as pd

from app.runtime.detail_sources import load_indexed_detail_frames
from runtime_contracts.windows_path_io import io_path, read_bytes


def test_indexed_detail_on_long_paths_preserves_candidate_and_empty_table_rules(tmp_path):
    root = tmp_path / ('a' * 70) / ('b' * 70) / ('c' * 70)
    Path(io_path(root)).mkdir(parents=True)
    candidate = 'detail:single_backtest:fixed'
    equity = root / 'equity.parquet'
    empty = root / 'gates.parquet'
    index = root / 'index.parquet'
    pd.DataFrame({'Backtest_id': [candidate, candidate, 'other:single_backtest:fixed'],
                  'Equity_value': [100.0, 101.0, 999.0]}).to_parquet(io_path(equity), index=False)
    pd.DataFrame(columns=['Backtest_id', 'gate']).to_parquet(io_path(empty), index=False)
    pd.DataFrame([dict(schema_version='candidate_detail_index.v1', storage_run_id='storage',
                       candidate_id=candidate, candidate_count=1, candidate_index=0,
                       table_name=role, path=str(path), row_count=count)
                  for role, path, count in [('equity_curve', equity, 2), ('risk_gate_events', empty, 0)]]
                 ).to_parquet(io_path(index), index=False)
    metadata = dict(schema_version='shared_matrix_artifact_metadata.v2', storage_run_id='storage',
                    candidate_count=1, index_schema='candidate_detail_index.v1', index_path=str(index),
                    index_content_hash='sha256:' + hashlib.sha256(read_bytes(index)).hexdigest(),
                    hash_algorithm='sha256')
    assert len(str(equity)) > 260
    frames, sources = load_indexed_detail_frames(metadata, managed_root=root, candidate_id=candidate)
    assert frames['equity_curve']['Equity_value'].tolist() == [100.0, 101.0]
    assert frames['equity_curve']['Backtest_id'].eq(candidate).all()
    assert frames['risk_gate_events'].empty
    assert set(sources) == {index, equity, empty}
