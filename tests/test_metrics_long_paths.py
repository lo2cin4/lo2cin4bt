"""The ordinary metrics stage can consume and publish native long-path tables."""
import json
from pathlib import Path

import pandas as pd

from autorunner.MetricsRunner_autorunner import MetricsRunnerAutorunner
from runtime_contracts.windows_path_io import io_path, is_file, read_text


def test_real_native_metrics_stage_on_long_paths(tmp_path):
    root = tmp_path / ('a' * 70) / ('b' * 70) / ('c' * 70)
    source = root / 'backtester' / 'source.parquet'
    Path(io_path(source.parent)).mkdir(parents=True)
    candidate = 'long_paths:single_backtest:fixed'
    pd.DataFrame({'Time': pd.date_range('2024-01-02', periods=3, tz='UTC'),
                  'Session_label': ['2024-01-02', '2024-01-03', '2024-01-04'],
                  'Equity_value': [100.0, 102.0, 101.0],
                  'Backtest_id': [candidate] * 3}).to_parquet(io_path(source), index=False)
    assert len(str(source)) > 260
    contract = dict(schema_version='bar_time_contract.v1',
                    session_model={'calendar_id': 'XNYS'},
                    timestamp_model={'time_standard': 'UTC'},
                    streams=[dict(role='execution', bar_spec={'unit': 'day'},
                                  timestamp_semantics={'availability_policy': 'bar_close'})])
    result = MetricsRunnerAutorunner()._process_single_file(
        str(source), 252, 0.0, time_contract_source=contract)
    assert result.status == 'success', result.error
    assert is_file(result.output_path)
    metadata = json.loads(read_text(root / 'metricstracker' / 'source_metadata.json', encoding='utf-8'))
    assert metadata[0]['Backtest_id'] == candidate
    assert metadata[0]['Metrics_kernel'] == 'rust_metrics_parquet_v1'
    output = pd.read_parquet(io_path(result.output_path))
    assert output['Equity_value'].tolist() == [100.0, 102.0, 101.0]
