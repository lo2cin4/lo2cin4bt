from app.api.cash_price_chart_contract import CashPriceChartContract


def test_stock_price_chart_reasons_keep_split_support_separate_from_unknown_basis():
    reason = CashPriceChartContract._stock_basis_unavailable_reason
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': 0}) is None
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': 0.5}) == 'stock_split_price_chart_not_supported'
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': 2}) == 'stock_split_price_chart_not_supported'
    assert reason({'source_basis': 'unknown', 'stock_splits': 0}) == 'unsupported_price_basis'
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': None}) == 'unsupported_price_basis'
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': float('nan')}) == 'unsupported_price_basis'
