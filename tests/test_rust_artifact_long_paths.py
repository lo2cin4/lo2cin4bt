"""Real Rust table names remain readable under deeply nested managed runs."""
from pathlib import Path
import json

import pandas as pd
import pytest

from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from runtime_contracts.windows_path_io import io_path, is_file, read_text


@pytest.mark.parametrize('suffix', ['.parquet', '.csv'])
def test_native_artifact_reader_preserves_candidate_filter_on_long_paths(tmp_path, suffix):
    path = tmp_path / ('a' * 70) / ('b' * 70) / ('c' * 70) / ('candidate_equity' + suffix)
    assert len(str(path)) > 260
    Path(io_path(path.parent)).mkdir(parents=True)
    expected = pd.DataFrame({'Backtest_id': ['sample:parameter_matrix:p_1', 'sample:parameter_matrix:p_2'],
                             'Equity_value': [123.5, 200.0]})
    if suffix == '.parquet':
        expected.to_parquet(io_path(path), index=False)
    else:
        expected.to_csv(io_path(path), index=False)
    assert is_file(path)
    actual = UnifiedBacktestRunnerBacktester._artifact_bundle_frame(
        {'bundle_paths': {'equity_curve': str(path)}}, 'equity_curve',
        candidate_id='sample:parameter_matrix:p_1', predicate_filter=True)
    assert actual.to_dict('records') == [expected.iloc[0].to_dict()]


def test_native_bundle_metadata_publishes_on_long_paths(tmp_path):
    root = tmp_path / ('a' * 70) / ('b' * 70) / ('c' * 70)
    Path(io_path(root)).mkdir(parents=True)
    equity = root / 'equity_curve.parquet'
    gates = root / 'risk_gate_events.parquet'
    pd.DataFrame({'Time': pd.date_range('2024-01-01', periods=1),
                  'Equity_value': [100.0]}).to_parquet(io_path(equity), index=False)
    pd.DataFrame(columns=['Time', 'gate']).to_parquet(io_path(gates), index=False)
    candidate = 'long_paths:parameter_matrix:fixed'
    paths = UnifiedBacktestRunnerBacktester()._export_rust_direct_signal_bundle_metadata(
        artifact_bundle={'run_id': 'long_paths', 'bundle_paths': {
            'equity_curve': str(equity), 'risk_gate_events': str(gates)}},
        items=[dict(candidate_id=candidate, final_equity=100.0, total_return=0.0,
                    cagr=0.0, sharpe=0.0, max_drawdown=0.0, active_rebalances=0,
                    average_turnover=0.0, average_gross_exposure=0.0, days=1,
                    result_validation=dict(schema_version='result_validation_report.v1',
                                           status='valid', result_hash='0' * 64, errors=[]))],
        variants=[{'config': {'strategy_id': candidate}}], cost_rate=0.0)
    reports = [Path(path) for path in paths if path.endswith('.json')]
    assert len(reports) == 2
    for path in reports:
        assert len(str(path)) > 260
        payload = json.loads(read_text(path, encoding='utf-8'))
        assert payload['run_id'] == 'long_paths'
        assert payload['candidates'][0]['strategy_id'] == candidate
        assert all(not str(value).startswith('\\\\?\\') for value in payload['artifact_paths'])
