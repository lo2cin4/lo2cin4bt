"""Native receipts for published events, locked fixings, and the shared wallet."""
import csv
import json
import os
from pathlib import Path
from unittest.mock import patch

import exchange_calendars as xc
import pandas as pd
import pytest

from autorunner.DataLoader_autorunner import DataLoaderAutorunner
from backtester.EngineRequest_backtester import build_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import (
    ExecutionCapabilityPreflightError,
    preflight_execution_capability,
)
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
from tests.support.public_example_fixtures import daily_quotes


def contract():
    source = Path("workspace/runs/strategy-run-054-event-window.json")
    if not source.is_file():
        pytest.skip(f"optional local workspace config not present: {source.name}")
    config = json.loads(source.read_text("utf8"))
    feature = config["data"]["external_features"][0]
    feature["feature_id"] = "annual_rate"
    feature["source"]["path"] = "workspace/datasets/annual-rate.csv"
    config["data"].update(start_date="2024-01-02", end_date="2024-01-22", external_features=[feature])
    config["data"]["evaluation_window"].update(history_start="2024-01-02", score_start="2024-01-05", score_end="2024-01-19")
    config["signals"] = {key: {"op": "calendar.every_session"} for key in ("entry", "exit")}
    config["computed_fields"] = []
    sim = config["simulation"]
    sim["account"].update(starting_balance=10_000, idle_cash_interest_policy={"rate_feature_id": "annual_rate", "day_count": "ACT/360"})
    sim["cash_quantity_capability"]["fee_model"]["notional_bps"] = 3
    config["fill_model"]["cost"]["transaction_cost"] = 0.0003
    config["fill_model"]["actions"][1]["offset_bars"] = 0
    config["rebalance"]["trigger"] = {"op": "calendar.every_session"}
    config["rebalance"]["event_window"].update(
        target={"weights": {config["universe"]["symbols"][0]: 1}},
        exit_anchor="announced_end",
        announcements=[
            {"event_id": "meeting", "published_at": "2024-01-03T12:00:00Z", "start": "2024-01-16", "end": "2024-01-17"},
            {"event_id": "meeting", "published_at": "2024-01-12T21:00:00.000000001Z", "start": "2024-01-18", "end": "2024-01-19"},
        ],
    )
    return config


@pytest.mark.parametrize("key,value", [("day_count", "ACT/300"), ("rate_feature_id", "absent")])
def test_invalid_rate_policy_rejected_before_download(key, value):
    request = build_engine_request(contract())
    request["simulation"]["account"]["idle_cash_interest_policy"][key] = value
    with pytest.raises(ExecutionCapabilityPreflightError, match="idle cash"):
        preflight_execution_capability(request)


def test_invalid_smoothing_rejected_before_download():
    request = build_engine_request(contract())
    plan = request["strategy"]["decision_plan"]
    plan["computed_fields"].append({"op": "indicator.rsi", "name": "strength", "period": 2, "source": "close", "smoothing": "unknown"})
    with pytest.raises(ExecutionCapabilityPreflightError, match="smoothing"):
        preflight_execution_capability(request)


def test_announced_holiday_window_cash_ledger(tmp_path, record_property):
    config = contract()
    request = build_engine_request(config)
    preflight_execution_capability(request)
    data = config["data"]
    feature = data["external_features"][0]
    source = tmp_path / feature["source"]["path"]
    source.parent.mkdir(parents=True)
    cal = xc.get_calendar("XNYS")
    with source.open("w", newline="", encoding="utf8") as out:
        writer = csv.writer(out)
        writer.writerow(["event_timestamp", "available_timestamp", "source_session_label", "close"])
        for day in cal.sessions_in_range("2024-01-02", "2024-01-22"):
            close = cal.session_close(day)
            label = day.strftime("%Y-%m-%d")
            rate = 0.036 if label < "2024-01-05" or label >= "2024-01-12" else 0
            writer.writerow([close.isoformat(), (close + pd.Timedelta(1, "ns")).isoformat(), label, rate])

    def prices(*, tickers, start, end, **kwargs):
        frame = daily_quotes(tickers, "XNYS", start, end)
        for symbol in tickers:
            for field in ("Open", "High", "Low", "Close", "Adj Close"):
                frame[field, symbol] = 1.0
        return frame

    loader = DataLoaderAutorunner()
    loader.project_root = tmp_path
    with patch("yfinance.download", prices), patch.dict(os.environ, {"LO2CIN4BT_SOURCE_CACHE_ROOT": str(tmp_path / "cache")}):
        bundle = loader.load_market_data_bundle(request, output_root=tmp_path / "bundle",
            cash_quantity_capability=request["simulation"]["cash_quantity_capability"], instrument_terms=request["simulation"]["instrument_terms"])
    responses = []
    native = _ENGINE_SERVICE_CLIENT.execute_engine_request

    def capture(*args, **kwargs):
        result = native(*args, **kwargs)
        responses.append(result)
        return result

    with patch.object(_ENGINE_SERVICE_CLIENT, "execute_engine_request", side_effect=capture):
        published = UnifiedBacktestRunnerBacktester().run(engine_request=request, market_data_bundle=bundle,
            export_config={"output_dir": str(tmp_path / "out"), "rust_direct_artifacts": True})
    assert published["cash_native_validation"]["status"] == "valid"
    ledger = responses[0]["cash_ledger_result"]
    descriptor = ledger["artifacts"]["financial_events"]
    frame = pd.read_parquet(descriptor["path"], columns=["canonical_payload"])
    events = [json.loads(p) for p in frame["canonical_payload"]]
    postings = [dict(e["idle_cash_interest"]) for e in events if e["event_kind"] == "cash_interest_accrual"]
    for a in postings:
        for key in ("principal_atoms", "interest_atoms", "available_time_ns", "fixing_cutoff_ns", "rate_nano"):
            a[key] = int(a[key])
        assert a["available_time_ns"] % 1_000_000_000 == 1
    fixes = {a["period_end"]: a for a in postings}
    assert fixes["2024-01-08"]["interest_atoms"] == 3_000_000_000
    assert fixes["2024-01-16"]["principal_atoms"] == fixes["2024-01-17"]["principal_atoms"] == 0
    assert fixes["2024-01-16"]["interest_atoms"] == fixes["2024-01-17"]["interest_atoms"] == 0
    fills = [e for e in events if e["event_kind"] == "fill"]
    assert [int(f["fee_decimal"]) for f in fills] == [3_000_000_000, 3_000_000_000]
    assert [(f["side"].lower(), int(f["effective_time_decimal"])) for f in fills] == [
        ("buy", cal.session_close("2024-01-12").value), ("sell", cal.session_close("2024-01-17").value)]
    record_property("ledger", json.dumps({"events": events, "start": ledger["starting_cash_atoms"], "cash": ledger["cash_atoms"], "nav": ledger["nav_atoms"]}))


@pytest.mark.parametrize("smoothing,expected,status", [(None, 0, "scheduled"), ("wilder", 40, "cash")])
def test_rsi_decision_at_close_next_open(tmp_path, smoothing, expected, status):
    from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle

    source = Path("workspace/runs/strategy-run-018-event-window-balanced.json")
    if not source.is_file():
        pytest.skip(f"optional local workspace config not present: {source.name}")
    config = json.loads(source.read_text("utf8"))
    config.pop("simulation")
    data = config["data"]
    del data["evaluation_window"], data["evaluation_policy"]
    data.update(start_date="2024-01-02", end_date="2024-02-01")
    field = {"name": "score", "op": "indicator.rsi", "period": 2, "source": "close"}
    if smoothing:
        field["smoothing"] = smoothing
    config["computed_fields"] = [field]
    config["rebalance"]["trigger"]["ordinal"] = 4
    symbol = config["universe"]["symbols"][0]
    config["rebalance"]["event_window"]["target"] = {
        "when": {"left": {"field": "score", "symbol": symbol}, "compare": "lt", "right": {"value": 10}},
        "weights_if_true": {symbol: 1}, "weights_if_false": {symbol: 0},
    }
    req = build_engine_request(config)
    preflight_execution_capability(req)
    dates = xc.get_calendar("XNYS").sessions_in_range("2024-01-02", "2024-01-31")
    close = pd.DataFrame({sym: [100., 102., 101., 100.] + [100.] * (len(dates) - 4)
                          for sym in config["universe"]["symbols"]}, index=dates)
    bundle = seal_execution_only_v3_bundle(market_data={"close": close, "open": close - 1},
                                            engine_request=req, output_root=tmp_path / "bundle")
    result = _ENGINE_SERVICE_CLIENT.execute_engine_request(req, bundle.read_manifest(), market_data_bundle_root=str(bundle.manifest_path.parent))
    event, = result["event_window_snapshots"]
    assert event["status"] == status and event["inputs"][0]["value"] == expected
    assert event["decision_session"] == "2024-01-05"
    assert event["entry_phase"] == "open" and event["entry_session"] == "2024-01-08"
    candidate = result["results"][0]
    counts = candidate["result_validation"]["table_row_counts"]
    days = {r["date"]: r for r in candidate["timeline"]["daily_events"]}
    assert candidate["result_validation"]["status"] == "valid"
    assert days["2024-01-05"]["active_positions"] == 0
    assert days["2024-01-08"]["active_positions"] == int(status == "scheduled")
    assert counts["asset_fill_ledger"] == (2 if status == "scheduled" else 0)
