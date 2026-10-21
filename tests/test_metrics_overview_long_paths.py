"""Portfolio overview reads the registered allocation table on long paths."""
from pathlib import Path

import pandas as pd

from app.api.metrics_contract_payload import MetricsContractPayloadService
from runtime_contracts.windows_path_io import io_path


def test_portfolio_overview_preserves_long_path_allocation_rows(tmp_path, monkeypatch):
    path = tmp_path / ('a' * 70) / ('b' * 70) / ('c' * 70) / 'rebalance_trades.parquet'
    Path(io_path(path.parent)).mkdir(parents=True)
    candidate = 'portfolio:single_backtest:fixed'
    pd.DataFrame({'Backtest_id': [candidate], 'Symbol': ['AAA'],
                  'Turnover': [0.5]}).to_parquet(io_path(path), index=False)
    service = object.__new__(MetricsContractPayloadService)
    monkeypatch.setattr(service, '_artifact_path', lambda *args: path)
    monkeypatch.setattr(service, '_lineage_loaded_symbols', lambda *args: ['AAA'])
    result = service._portfolio_runs('run', [{'backtest_id': candidate}], {})
    assert result[0]['allocation_change_rows'] == [{'Backtest_id': candidate, 'Symbol': 'AAA', 'Turnover': 0.5}]
