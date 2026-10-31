import copy

import pytest

from app.api.cash_price_chart_contract import CashPriceChartContract


def test_restored_source_rejects_identity_and_bar_count_mismatches():
    expected = {"request_hash": "request", "source_content_hash": "seal", "symbol": "XLB",
                "window_start": "2020-01-01", "window_end": "2020-12-31", "original_bar_count": 2}
    source = {**expected, "bars": [{"source_row_count": 2}]}
    CashPriceChartContract._validate_restored_source(source, expected)
    for field in ("request_hash", "source_content_hash", "symbol", "window_start", "window_end"):
        bad = copy.deepcopy(source)
        bad[field] = "different"
        with pytest.raises(ValueError, match="identity differs"):
            CashPriceChartContract._validate_restored_source(bad, expected)
    bad = copy.deepcopy(source)
    bad["bars"][0]["source_row_count"] = 1
    with pytest.raises(ValueError, match="identity differs"):
        CashPriceChartContract._validate_restored_source(bad, expected)
