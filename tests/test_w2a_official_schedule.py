import pytest

from backtester.EngineRequest_backtester import build_engine_request
from tests.support.weight_baseline_fixtures import load_weight_config, run_weight_config


@pytest.mark.parametrize("trigger", [
    {"op": "calendar.month_nth_trading_day", "ordinal": 0},
    {"op": "calendar.month_nth_trading_day", "ordinal": True},
    {"op": "calendar.weekday", "weekday": "noday"},
    {"op": "calendar.weekday", "weekday": "wednesday", "window": {"offset_days": []}},
    {"op": "calendar.weekday", "weekday": "wednesday", "window": {"offset_days": [True]}},
])
def test_invalid_official_schedule_fails_before_loading_market_data(trigger):
    config = load_weight_config("fixed_allocation")
    config["rebalance"]["trigger"] = trigger
    with pytest.raises(ValueError):
        build_engine_request(config)


@pytest.mark.parametrize("period,source", [("week", "close"), ("month", "open"), (3, "close")])
def test_period_to_date_rejects_invalid_decision_input(period, source):
    config = load_weight_config("long_short_rotation")
    config["computed_fields"] = [{
        "name": config["selection"]["rank_by"], "op": "return.period_to_date",
        "source": source, "period": period,
    }]
    with pytest.raises(ValueError):
        build_engine_request(config)


def test_rank_period_to_date_runs_on_monthly_official_ordinal(tmp_path):
    config = load_weight_config("long_short_rotation")
    config["data"].update(start_date="2021-01-04", end_date="2021-06-30")
    config["computed_fields"] = [{
        "name": config["selection"]["rank_by"], "op": "return.period_to_date",
        "source": "close", "period": "month",
    }]
    config["rebalance"]["trigger"] = {"op": "calendar.month_nth_trading_day", "ordinal": 3}
    result = run_weight_config(config, tmp_path)["portfolio_results"][0]
    trade_dates = set(result.rebalance_trades["Time"].astype(str))
    # The third official session closed on Jan 6. This contract fills at next open.
    assert "2021-01-07" in trade_dates
    assert not trade_dates.intersection({"2021-01-05", "2021-01-06"})
