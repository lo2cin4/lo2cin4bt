import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from tests.test_perpetual_price_chart import (
    chart_reader as chart_reader,
)  # pytest fixture re-export
from app.api.cash_financial_detail_contract import CashFinancialDetailError
from app.api.perpetual_detail_contract import PerpetualDetailContractService


def test_chart_count_uses_filtered_rows_not_table_metadata(tmp_path):
    path = tmp_path / "bars.parquet"
    pq.write_table(
        pa.table(
            {
                "symbol": ["A", "B", "A", "A", "A"],
                "execution_stream_id": ["s", "s", "other", "s", "s"],
                "session_label": [
                    "2026-01-01",
                    "2026-01-01",
                    "2026-01-01",
                    "2026-01-02",
                    "2025-12-31",
                ],
            }
        ),
        path,
    )
    count = PerpetualDetailContractService._count_chart_bars(
        pq.ParquetFile(path),
        "A",
        "s",
        {"start": "2026-01-01", "end": "2026-01-02"},
        True,
        0,
        0,
    )
    assert count == 2


def test_count_pass_does_not_skip_full_ohlc_validation(chart_reader):  # noqa: F811 - pytest injects imported fixture by name
    path = chart_reader.manifest_path.parent / "execution.parquet"
    table = pq.read_table(path)
    values = table.column("close").to_pylist()
    values[1] = float("nan")
    table = table.set_column(
        table.schema.get_field_index("close"), "close", pa.array(values)
    )
    pq.write_table(table, path)
    with pytest.raises(CashFinancialDetailError, match="invalid execution OHLC"):
        chart_reader.load()
    assert not chart_reader.plot_calls
