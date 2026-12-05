import pytest

from backtester.EngineRequest_backtester import build_engine_request
from tests.support.weight_baseline_fixtures import load_weight_config


def percentage_config():
    config = load_weight_config("long_short_rotation")
    selection = config["selection"]
    del selection["long_top_n"], selection["short_bottom_n"]
    selection.update(long_top_pct=0.25, short_bottom_pct=0.25, rounding="floor")
    config["allocation"]["position_limit"] = 0.5
    config["risk"]["max_positions"] = len(config["universe"]["symbols"])
    return config


def test_percentage_policy_survives_request_normalization():
    request = build_engine_request(percentage_config())
    selection = request["strategy"]["decision_plan"]["selection"]
    assert selection["long_top_pct"] == selection["short_bottom_pct"] == 0.25
    assert not {"top_n", "long_top_n", "short_bottom_n"} & selection.keys()


@pytest.mark.parametrize("changes", [
    {"long_top_n": 1}, {"short_bottom_n": 1}, {"long_top_pct": 0.8},
    {"short_bottom_pct": 0}, {"long_top_pct": True}, {"rounding": "truncate"},
])
def test_invalid_percentage_policy_fails_closed(changes):
    config = percentage_config()
    config["selection"].update(changes)
    with pytest.raises(ValueError):
        build_engine_request(config)


@pytest.mark.parametrize("update", [
    {"adjustment_fraction": 0}, {"adjustment_fraction": 1.01},
    {"adjustment_fraction": True}, {"initial_entry": "automatic"},
])
def test_invalid_rebalance_policy_is_rejected(update):
    config = load_weight_config("fixed_allocation")
    config["rebalance"].update(update)
    with pytest.raises(ValueError):
        build_engine_request(config)
