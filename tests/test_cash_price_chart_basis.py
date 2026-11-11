from app.api.cash_price_chart_contract import CashPriceChartContract


def test_stock_price_chart_reasons_keep_split_support_separate_from_unknown_basis():
    reason = CashPriceChartContract._stock_basis_unavailable_reason
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': 0}) is None
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': 0.5}) == 'stock_split_price_chart_not_supported'
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': 2}) == 'stock_split_price_chart_not_supported'
    assert reason({'source_basis': 'unknown', 'stock_splits': 0}) == 'unsupported_price_basis'
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': None}) == 'unsupported_price_basis'
    assert reason({'source_basis': 'provider_split_adjusted', 'stock_splits': float('nan')}) == 'unsupported_price_basis'


def test_coinbase_raw_quote_matches_exact_cash_atoms_and_rejects_price_change():
    import pytest
    # First sealed execution row from case03, preserving actual source values.
    row = dict(symbol='BTC-USD', session_label='2017-08-17', _event_timestamp_ns=1503014400000000000,
        _available_timestamp_ns=1503014400000000000, execution_stream_id='execution_daily',
        open=4370.01, high=4469.0, low=4180.0, close=4280.01)
    evidence = dict(row, instrument_id='BTC-USD', stream_id='execution_daily',
        raw_price_source_identity='coinbase_rust_v1:BTC-USD:raw_daily', price_basis='raw_tradable',
        corporate_action_status='none', price_scale=2, price_increment=1,
        open_price_atoms='437001', close_price_atoms='428001')
    stream = dict(connector_id='coinbase_rust_v1')
    quote = CashPriceChartContract._coinbase_raw_quote(row, evidence, stream)
    assert [quote['quote_' + key] for key in ('open','high','low','close')] == [4370.01,4469.0,4180.0,4280.01]
    with pytest.raises(ValueError, match='raw quote price differs'):
        CashPriceChartContract._coinbase_raw_quote(dict(row, close=4280.02), evidence, stream)

def test_arrow_price_rows_preserve_exact_nanoseconds_and_reject_null():
    import pyarrow as pa
    import pytest
    values = [1700000000000000123, 1700000000000000456]
    batch = pa.record_batch([pa.array(values, type=pa.timestamp('ns', tz='UTC')), pa.array(values, type=pa.timestamp('ns', tz='UTC')), pa.array(['A', 'B'])], names=['event_timestamp', 'available_timestamp', 'symbol'])
    rows = list(CashPriceChartContract._rows_with_exact_times(batch))
    assert [r['_event_timestamp_ns'] for r in rows] == values
    assert [r['_available_timestamp_ns'] for r in rows] == values
    assert [r['symbol'] for r in rows] == ['A', 'B']
    assert all('event_timestamp' not in r and 'available_timestamp' not in r for r in rows)
    invalid = pa.record_batch([pa.array([None], type=pa.timestamp('ns', tz='UTC'))], names=['event_timestamp'])
    with pytest.raises(ValueError, match='source time must be exact nanoseconds'):
        list(CashPriceChartContract._rows_with_exact_times(invalid))
