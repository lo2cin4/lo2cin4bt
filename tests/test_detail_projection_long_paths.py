"""Portfolio projection must preserve available native rows on long paths."""
from pathlib import Path

import pandas as pd

from app.runtime.detail_projection import _DetailProjectionMixin
from runtime_contracts.windows_path_io import io_path


def test_optional_portfolio_table_on_long_path_is_not_silently_dropped(tmp_path):
    path = tmp_path / ('a' * 70) / ('b' * 70) / ('c' * 70) / 'holdings.parquet'
    Path(io_path(path.parent)).mkdir(parents=True)
    expected = pd.DataFrame({'Backtest_id': ['sample:single_backtest:fixed'],
                             'Symbol': ['AAA'], 'Weight': [0.5]})
    expected.to_parquet(io_path(path), index=False)
    assert len(str(path)) > 260
    pd.testing.assert_frame_equal(_DetailProjectionMixin._read_optional_parquet(path), expected)
