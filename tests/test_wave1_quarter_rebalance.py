import json
from decimal import Decimal

from pathlib import Path

import pandas as pd
import pytest

from tests.test_engine_request_rust_runtime import _bind_fixture_provider
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle

from tests.support.weight_baseline_fixtures import load_weight_config, run_weight_config, weight_frames


@pytest.mark.parametrize("alpha,initial", [(None, "full"), (0.25, "full"), (0.25, "partial")])
def test_quarter_start_rebalances_unchanged_constituents(tmp_path, alpha, initial, record_property):
    config = load_weight_config("fixed_allocation")
    symbols = config["universe"]["symbols"]
    config["allocation"]["weights"] = {symbol: 1 / len(symbols) for symbol in symbols}
    config["rebalance"]["trigger"]["op"] = "calendar.quarter_start"
    if alpha is not None:
        config["rebalance"].update(adjustment_fraction=alpha, initial_entry=initial)
    config["fill_model"]["cost"].update(transaction_cost=0, slippage=0)
    result = run_weight_config(config, tmp_path)["portfolio_results"][0]
    closes = weight_frames(symbols, official_sessions=True)["close"].loc["2021-01-04":]
    trades = result.rebalance_trades
    assert set(trades["Time"].astype(str)) == {"2021-01-04", "2021-04-01", "2021-07-01"}
    units = {}
    cash = Decimal(100)
    expected_nav = []
    count = Decimal(len(symbols))
    for date, row in closes.iterrows():
        prices = {symbol: Decimal(str(row[symbol])) for symbol in symbols}
        nav = cash + sum(units.get(s, 0) * prices[s] for s in symbols)
        expected_nav.append(float(nav))
        if date.strftime("%Y-%m-%d") in {"2021-01-04", "2021-04-01", "2021-07-01"}:
            fraction = Decimal(1) if alpha is None or (not units and initial == "full") else Decimal(str(alpha))
            units = {s: units.get(s, 0) + fraction * (nav / count / prices[s] - units.get(s, 0)) for s in symbols}
            cash = nav - sum(units[s] * prices[s] for s in symbols)
    observed = result.equity_curve["Equity_value"].tolist()
    assert observed == pytest.approx(expected_nav, rel=1e-12)
    record_property("nav_checks", json.dumps(list(zip(closes.index.strftime("%Y-%m-%d"), expected_nav, observed))))


@pytest.mark.parametrize(
    ("trigger", "start", "end", "expected"),
    [
        ("calendar.month_start", "2024-01-30", "2024-02-02", [False, False, True, False]),
        ("calendar.quarter_start", "2024-09-27", "2024-10-02", [False, False, True, False]),
        ("calendar.quarter_end", "2024-09-27", "2024-10-02", [False, True, False, False]),
    ],
)
def test_daily_rank_engine_request_supports_period_rebalance(
    tmp_path: Path, trigger: str, start: str, end: str, expected: list[bool],
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    assert bridge.rust_core_available()

    config = load_weight_config("momentum_rotation")
    _bind_fixture_provider(
        config,
        start_date=start,
        end_date=str((pd.Timestamp(end) + pd.Timedelta(days=1)).date()),
    )
    config["universe"]["symbols"] = ["AAA", "BBB"]
    config["computed_fields"][0]["period"] = 1
    config["computed_fields"][1]["period"] = 2
    config["rebalance"]["trigger"]["op"] = trigger
    request = request_mod.build_engine_request(config)
    dates = pd.bdate_range(start, end)
    close = pd.DataFrame({"AAA": [10, 11, 12, 13], "BBB": [10, 9, 8, 7]}, index=dates)
    bundle = seal_execution_only_v3_bundle(
        market_data={"close": close},
        engine_request=request,
        output_root=tmp_path / "bundles",
    )

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )

    summary = direct["results"][0]["summary"]
    assert [event["rebalance"] for event in summary["events"]] == expected
    assert len(summary["result_tables"]["rebalance_audit"]) == sum(expected)


def test_formal_cash_quarter_start_executes_on_unchanged_constituents(tmp_path):
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from tests.support.public_example_fixtures import daily_quotes, seal_v3_bundle_for_request
    from tests.test_engine_request_rust_runtime import FIXED_ALLOCATION_CONFIG

    config = json.loads(FIXED_ALLOCATION_CONFIG.read_text(encoding="utf-8"))
    # Cover two official quarter starts, with a prior session for cash capacity.
    config["data"].update(start_date="2023-12-27", end_date="2024-04-05")
    symbols = config["universe"]["symbols"]
    config["allocation"]["weights"] = dict.fromkeys(symbols, 1 / len(symbols))
    config["rebalance"]["trigger"]["op"] = "calendar.quarter_start"
    request = build_engine_request(config)
    bundle = seal_v3_bundle_for_request(request, daily_quotes, tmp_path / "bundle")
    child = UnifiedBacktestRunnerBacktester().run(
        engine_request=request,
        market_data_bundle=bundle,
        export_config={"output_dir": str(tmp_path / "result"), "rust_direct_artifacts": True},
    )
    assert child["cash_native_validation"]["status"] == "valid"
    record = child["cash_ledger_result"].artifacts["financial_events"]
    fills = pd.read_parquet(record["path"], filters=[("event_kind", "=", "fill")])
    assert len(fills) > len(symbols)
    assert "2024-04-01" in fills.to_json(date_format="iso")


@pytest.mark.parametrize("percent", [False, True])
def test_quarter_end_decision_is_frozen_before_next_open(tmp_path, percent, record_property):
    import exchange_calendars as xcals
    from backtester.EngineRequest_backtester import build_engine_request
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    config = load_weight_config("long_short_rotation")
    _bind_fixture_provider(config, start_date="2024-01-02", end_date="2024-07-05")
    symbols = ["AAA", "BBB", "CCC", "DDD"]
    config["universe"]["symbols"] = symbols
    config["computed_fields"][0].update(start_lag=2, end_lag=1)
    config["selection"].update(long_top_n=1, short_bottom_n=1)
    if percent:
        selection = config["selection"]
        del selection["long_top_n"], selection["short_bottom_n"]
        selection.update(long_top_pct=0.25, short_bottom_pct=0.25)
        config["allocation"]["position_limit"] = 0.5
    config["risk"]["max_positions"] = 2
    config["rebalance"]["trigger"]["op"] = "calendar.quarter_end"
    dates = pd.DatetimeIndex(xcals.get_calendar("XNYS").sessions_in_range("2024-01-02", "2024-07-03")).tz_localize(None)
    close = pd.DataFrame({symbol: [100 + rate * i for i in range(len(dates))]
                          for symbol, rate in zip(symbols, [0.3, 0.1, -0.1, -0.3])}, index=dates)
    opens = close.shift(1).fillna(close.iloc[0])
    request = build_engine_request(config)
    destination = dates.get_loc("2024-07-01")
    for scenario in ("base", "changed_destination_close"):
        prices = close.copy()
        if scenario == "changed_destination_close":
            prices.loc["2024-07-01":, "AAA"] *= 0.4
            prices.loc["2024-07-01":, "DDD"] *= 2
        bundle = seal_execution_only_v3_bundle(
            market_data={"open": opens, "close": prices}, engine_request=request,
            output_root=tmp_path / scenario,
        )
        native = _ENGINE_SERVICE_CLIENT.execute_engine_request(
            request, bundle.read_manifest(), market_data_bundle_root=str(bundle.manifest_path.parent), timeout=60)
        event = native["results"][0]["summary"]["events"][destination]
        assert event["decision_row"] == destination - 1
        assert event["rebalance"]
        assert event["executed_weights"] == pytest.approx([0.5, 0, 0, -0.5])
        record_property(scenario, json.dumps({"decision": str(dates[destination - 1].date()),
                        "execution": str(dates[destination].date()), "weights": event["executed_weights"]}))
