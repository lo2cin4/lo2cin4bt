import json
from pathlib import Path

import pytest

from backtester.EngineRequest_backtester import build_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import (
    ExecutionCapabilityPreflightError,
    preflight_execution_capability,
)


def _load_local_run_config(relative: str) -> dict:
    source = Path(relative)
    if not source.is_file():
        pytest.skip(f"optional local workspace config not present: {source.name}")
    return json.loads(source.read_text(encoding="utf-8"))


def test_explicit_cash_calendar_rejects_unsupported_fill_before_dataloader():
    request = build_engine_request(_load_local_run_config("workspace/runs/strategy-run-018-balanced-control.json"))
    request["simulation"]["fill_model"]["actions"][0]["price"] = "midpoint"
    with pytest.raises(ExecutionCapabilityPreflightError, match="price"):
        preflight_execution_capability(request)

@pytest.mark.parametrize("strategy", ["018", "054"])
def test_window_config_and_recompiled_request_agree(strategy):
    request = build_engine_request(_load_local_run_config(f"workspace/runs/strategy-run-{strategy}-event-window.json"))
    assert preflight_execution_capability(request).profile_id == "calendar_event_portfolio"


@pytest.mark.parametrize(("path", "replacement", "expected"), [
    (("simulation", "fill_model", "actions", 0, "price"), "midpoint", "price"),
    (("simulation", "fill_model", "actions", 1, "signal"), "entry", "signal"),
    (("simulation", "fill_model", "actions", 1, "action"), "enter", "action"),
    (("simulation", "fill_model", "actions", 0, "offset_bars"), 0, "offset_bars"),
    (("strategy", "decision_plan", "allocation", "method"), "fixed_weights", "allocation.method"),
    (("strategy", "decision_plan", "rebalance", "event_window", "target"), {}, "target"),
    (("strategy", "decision_plan", "rebalance", "event_window", "target"),
     {"weights": {"SPY": 0.6, "TLT": 0.6}}, "exceeds"),
    (("strategy", "decision_plan", "rebalance", "event_window", "target"),
     {"weights": {"UNKNOWN": 0}}, "symbols"),
])
def test_unsupported_window_request_rejected_before_download(path, replacement, expected):
    request = build_engine_request(_load_local_run_config("workspace/runs/strategy-run-018-event-window.json"))
    node = request
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = replacement
    with pytest.raises(ExecutionCapabilityPreflightError, match=expected):
        preflight_execution_capability(request)

@pytest.mark.parametrize("missing", ["event_window", "required_operations"])
def test_event_window_and_operation_must_both_be_declared(missing):
    config = _load_local_run_config("workspace/runs/strategy-run-018-event-window.json")
    request = build_engine_request(config)
    plan = request["strategy"]["decision_plan"]
    if missing == "event_window":
        del plan["rebalance"]["event_window"]
    else:
        plan["required_operations"].remove("target.event_window")
    with pytest.raises(ExecutionCapabilityPreflightError, match=missing):
        preflight_execution_capability(request)


def verify_wallet(raw, record_property):
    import hashlib
    from decimal import Decimal
    import pandas as pd

    ledger = raw["cash_ledger_result"]
    descriptor = ledger["artifacts"]["financial_events"]
    path = Path(descriptor["path"])
    assert hashlib.sha256(path.read_bytes()).hexdigest() == descriptor["sha256"]
    frame = pd.read_parquet(path, columns=["event_kind","canonical_payload"])
    fills = [json.loads(payload) for payload in frame.loc[frame["event_kind"] == "fill", "canonical_payload"]]
    available = int(ledger["starting_cash_atoms"])
    balances = []
    for fill in fills:
        quantity = int(fill["quantity_decimal"])
        assert quantity > 0 and quantity % 1_000_000 == 0
        notional = quantity * int(fill["price_decimal"])
        fee = int(fill["fee_decimal"])
        assert fee == (Decimal(notional) * Decimal("0.0005")).to_integral_value()
        side = fill["side"].lower()
        assert side in {"buy", "sell"}
        available += (notional if side == "sell" else -notional) - fee
        balances.append({"id":fill["fill_id"], "time":fill["effective_time_decimal"],
                         "quantity":quantity,"notional":notional,"fee":fee,"cash_after":available})
    assert fills and available == int(ledger["cash_atoms"]) == int(ledger["nav_atoms"])
    record_property("hand_reconciled_fills", json.dumps(balances))
    return balances


@pytest.mark.parametrize(("entry_gap", "balanced"), [(0, False), (12, False), (0, True)])
def test_native_monthly_selection_freezes_inputs_and_uses_one_wallet(tmp_path, record_property, entry_gap, balanced):
    import pandas as pd
    from unittest.mock import patch

    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
    from tests.support.public_example_fixtures import daily_quotes, seal_v3_bundle_for_request

    config = _load_local_run_config("workspace/runs/strategy-run-018-event-window.json")
    if balanced:
        config["rebalance"]["event_window"]["target"] = {"weights": {"SPY": 0.5, "TLT": 0.5}}
    data = config["data"]
    data.update(start_date="2023-12-01", end_date="2024-04-01")
    data["evaluation_window"].update(history_start="2023-12-01", score_start="2024-01-02", score_end="2024-03-28")
    request = build_engine_request(config)
    def quotes(symbols, calendar, start, end):
        frame = daily_quotes(symbols, calendar, start, end)
        for sym in symbols:
            for dt in frame.index:
                price = 100
                if dt.year == 2024 and 10 <= dt.day <= 24:
                    price += 10 * ((dt.month == 1 and sym == "SPY") or (dt.month == 2 and sym == "TLT"))
                if dt.year == 2024 and 25 <= dt.day <= 27:
                    price += 20 * (sym == "TLT")
                opening = price-2 + (entry_gap if dt == pd.Timestamp("2024-01-24") else 0)
                for key, val in (("Open",opening),("High",max(opening,price)+1),("Low",min(opening,price)-1),("Close",price),("Adj Close",price)):
                    frame.loc[dt,(key,sym)] = val
        return frame

    bundle = seal_v3_bundle_for_request(request, quotes, tmp_path / "bundle")
    execute = _ENGINE_SERVICE_CLIENT.execute_engine_request
    responses = []
    def capture(*args, **kwargs):
        result = execute(*args, **kwargs)
        responses.append(result)
        return result

    with patch.object(_ENGINE_SERVICE_CLIENT, "execute_engine_request", side_effect=capture):
        published = UnifiedBacktestRunnerBacktester().run(engine_request=request, market_data_bundle=bundle,
            export_config={"output_dir":str(tmp_path / "out"),"rust_direct_artifacts":True})
    assert published["cash_native_validation"]["status"] == "valid"
    fills = verify_wallet(responses[0], record_property)
    rows = responses[0]["cash_runtime"]["rebalance_audit"]
    events = [r for r in rows if r.get("status") == "scheduled"]
    assert [(r["decision_session"], r["entry_session"],r["exit_session"]) for r in events] == [
        ("2024-01-23","2024-01-24","2024-01-31"), ("2024-02-22","2024-02-23","2024-02-29"),
        ("2024-03-21","2024-03-22","2024-03-28")]
    if balanced:
        assert all(r["target_weights"] == {"SPY":0.5,"TLT":0.5} for r in events)
    else:
        assert [next(s for s,v in r["target_weights"].items() if v) for r in events] == ["TLT","SPY","SPY"]
    actual_clocks = {int(fill["time"]) for fill in fills}
    planned_clocks = {pd.Timestamp(r[k]).value for r in events for k in ("entry_timestamp", "exit_timestamp")}
    assert actual_clocks == planned_clocks
    if not balanced:
        assert fills[0]["quantity"] == (9086 if entry_gap else 10000) * 1_000_000
    assert all(r["entry_phase"] == "open" and r["exit_phase"] == "close" for r in events)
    assert all(pd.Timestamp(r["entry_timestamp"]) > pd.Timestamp(int(r["decision_time_ns"]),tz="UTC") for r in events)
    assert sum(r.get("fill_count", 0) for r in rows) >= 6
    record_property("decision_snapshots", json.dumps(events))
    record_property("native_validation", json.dumps(published["cash_native_validation"]))
    record_property("transaction_audit", json.dumps([r for r in rows if r.get("fill_count")]))

def test_native_reference_window_checks_source_session_and_published_time(tmp_path, record_property):
    import csv
    import os
    from datetime import timedelta
    from unittest.mock import patch

    import pandas as pd
    import exchange_calendars as xc
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from autorunner.DataLoader_autorunner import DataLoaderAutorunner
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
    from tests.support.public_example_fixtures import daily_quotes

    config = _load_local_run_config("workspace/runs/strategy-run-054-event-window.json")
    data = config["data"]
    data.update(start_date="2022-10-03", end_date="2024-04-01")
    data["evaluation_window"].update(history_start="2022-10-03", score_start="2023-09-01", score_end="2024-03-28")
    cal = xc.get_calendar("XNYS", start="2022-09-01", end="2024-04-02")
    for feature in data["external_features"]:
        source = tmp_path / feature["source"]["path"]
        source.parent.mkdir(parents=True, exist_ok=True)
        with source.open("w", newline="", encoding="utf-8") as out:
            writer = csv.writer(out)
            writer.writerow(["event_timestamp","available_timestamp","source_session_label","close"])
            for date in cal.sessions:
                label = date.strftime("%Y-%m-%d")
                close = cal.session_close(date)
                risk = feature["feature_id"] == "risk_index"
                value = 30 if risk and label in ("2024-02-14","2024-03-06","2024-03-20","2024-03-27") else 20 if risk else 100
                if not risk and label in ("2024-03-13","2024-03-20"):
                    value = 99 if label == "2024-03-13" else 98
                available = close + timedelta(hours=9) if risk else close
                if risk and label == "2024-02-14":
                    available = close + timedelta(hours=25)
                writer.writerow([close.isoformat(),available.isoformat(),label,value])
    request = build_engine_request(config)
    loader = DataLoaderAutorunner()
    loader.project_root = tmp_path
    def download(*, tickers, start, end, **kwargs):
        return daily_quotes(tickers, "XNYS", start, end)
    with patch("yfinance.download", download), patch.dict(os.environ, {"LO2CIN4BT_SOURCE_CACHE_ROOT": str(tmp_path / "cache")}):
        bundle = loader.load_market_data_bundle(request, output_root=tmp_path / "bundle",
            cash_quantity_capability=request["simulation"]["cash_quantity_capability"], instrument_terms=request["simulation"]["instrument_terms"])
    execute = _ENGINE_SERVICE_CLIENT.execute_engine_request
    responses = []
    def capture(*args, **kwargs):
        result = execute(*args, **kwargs)
        responses.append(result)
        return result
    with patch.object(_ENGINE_SERVICE_CLIENT,"execute_engine_request",side_effect=capture):
        published = UnifiedBacktestRunnerBacktester().run(engine_request=request, market_data_bundle=bundle,
            export_config={"output_dir":str(tmp_path / "out"),"rust_direct_artifacts":True})
    assert published["cash_native_validation"]["status"] == "valid"
    fills = verify_wallet(responses[0], record_property)
    events = [r for r in responses[0]["cash_runtime"]["rebalance_audit"] if r.get("status") == "scheduled"]
    cash = [r for r in responses[0]["cash_runtime"]["rebalance_audit"] if r.get("status") == "cash"]
    assert any(r["decision_session"] == "2024-02-28" for r in cash)
    missing = [r for r in responses[0]["cash_runtime"]["rebalance_audit"] if r.get("status") == "insufficient_data"]
    assert any(r["decision_session"].startswith("2023-09") for r in missing)
    assert any(r["decision_session"] == "2024-02-14" for r in missing)
    assert [r["decision_session"] for r in events] == ["2024-03-06","2024-03-13","2024-03-20"]
    assert {int(fill["time"]) for fill in fills} == {
        pd.Timestamp(row[key]).value for row in events for key in ("entry_timestamp","exit_timestamp")
    }
    for row in events:
        assert row["entry_phase"] == row["exit_phase"] == "close"
        clock = row["inputs"][0]["clock"]
        assert clock["source_session"] == row["decision_session"] < row["entry_session"] < row["exit_session"]
        assert clock["observation_time_ns"] < clock["available_time_ns"] == int(row["decision_time_ns"])
    record_property("decision_snapshots", json.dumps(events))
    record_property("native_validation", json.dumps(published["cash_native_validation"]))

@pytest.mark.parametrize("missing", [False, True])
def test_weight_timeline_uses_actual_early_close_and_rejects_quote_gap(tmp_path, missing, record_property):
    import exchange_calendars as xc
    import pandas as pd
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
    from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle
    from runtime_transport.engine_service_client import EngineServiceError

    config = _load_local_run_config("workspace/runs/strategy-run-018-event-window-balanced.json")
    config.pop("simulation")
    data = config["data"]
    data.pop("evaluation_window")
    data.pop("evaluation_policy")
    data.update(start_date="2024-07-01", end_date="2024-08-01")
    config["rebalance"]["trigger"]["ordinal"] = 2
    config["fill_model"]["actions"][0]["price"] = "close"
    config["fill_model"]["actions"][1]["price"] = "open"
    request = build_engine_request(config)
    assert "cash_quantity_capability" not in request["simulation"]
    preflight_execution_capability(request)
    dates = xc.get_calendar("XNYS").sessions_in_range("2024-07-01","2024-07-31")
    if missing:
        dates = dates.drop(pd.Timestamp("2024-07-05"))
    close = pd.DataFrame({sym: [100 + i * j for i in range(len(dates))] for j,sym in enumerate(config["universe"]["symbols"])}, index=dates)
    bundle = seal_execution_only_v3_bundle(market_data={"close":close, "open":close - 2}, engine_request=request,output_root=tmp_path/"bundle")
    def run():
        return _ENGINE_SERVICE_CLIENT.execute_engine_request(request,bundle.read_manifest(),market_data_bundle_root=str(bundle.manifest_path.parent), timeout=120)
    if missing:
        with pytest.raises(EngineServiceError, match="missing official market session"):
            run()
        return
    direct = run()
    scheduled, = [s for s in direct["event_window_snapshots"] if s["status"] == "scheduled"]
    assert scheduled["entry_session"] == "2024-07-03" and scheduled["entry_phase"] == "close"
    assert pd.Timestamp(scheduled["entry_timestamp"]) == pd.Timestamp("2024-07-03T17:00Z")
    assert scheduled["exit_session"] == "2024-07-31" and scheduled["exit_phase"] == "open"
    assert direct["candidate_count"] == 1
    record_property("validated_timeline", json.dumps(direct["results"][0], default=str))
