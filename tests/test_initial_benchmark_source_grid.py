import pytest


@pytest.mark.parametrize("increment, expected", [(1, False), (1_000_000, True)])
def test_benchmark_source_grid_must_match_primary(increment, expected):
    from backtester.InitialHoldBenchmark_backtester import cash_source_grid_matches

    capability = {"price_scale": 3, "price_increment": 1, "quantity_scale": 6,
                  "quantity_increment": 1_000_000, "money_scale": 9, "money_increment": 1}
    row = {**capability, "symbol": "SPY", "quantity_increment": increment}
    assert cash_source_grid_matches([row], {"SPY"}, capability) is expected
