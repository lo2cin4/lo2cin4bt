"""Exercise decision-input clocks against an actual early-close auction."""
import json
from pathlib import Path

import exchange_calendars as xc
import pandas as pd
import pytest

from backtester.EngineRequest_backtester import build_engine_request
from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
from tests.support import market_data_v3_fixtures as fixture


@pytest.mark.parametrize(("field", "source_day", "offset_ns"), [
    *((field, "2024-07-02", offset) for field in ("close", "month_return") for offset in (-1, 0, 1)),
    ("month_return", "2024-06-28", 1),
])
def test_weight_auction_uses_sealed_dependency_clocks(tmp_path, monkeypatch, field, source_day, offset_ns):
    config_path = Path(__file__).resolve().parents[1] / "workspace/runs/strategy-run-018-event-window.json"
    if not config_path.is_file():
        pytest.skip(f"optional local workspace config not present: {config_path.name}")
    config = json.loads(config_path.read_text(encoding="utf-8"))
    config.pop("simulation")
    data = config["data"]
    data.pop("evaluation_window")
    data.pop("evaluation_policy")
    data.update(start_date="2024-06-28", end_date="2024-08-01")
    config["rebalance"]["trigger"]["ordinal"] = 2
    config["fill_model"]["actions"][0]["price"] = "close"
    predicate = config["rebalance"]["event_window"]["target"]["when"]
    for side in ("left", "right"):
        predicate[side]["field"] = field
    request = build_engine_request(config)
    calendar = xc.get_calendar("XNYS")
    dates = calendar.sessions_in_range("2024-06-28", "2024-07-31")
    cutoff = calendar.session_close("2024-07-03")
    assert cutoff == pd.Timestamp("2024-07-03T17:00:00Z")
    prices = pd.DataFrame({
        symbol: [100 + i * trend for i in range(len(dates))]
        for trend, symbol in enumerate(config["universe"]["symbols"])
    }, index=dates)
    original = fixture._long_form_rows

    def sealed_inputs(**kwargs):
        rows = original(**kwargs)
        for i, label in enumerate(rows["session_label"]):
            if label >= source_day:
                publication = cutoff + pd.Timedelta(offset_ns, unit="ns")
                rows["available_timestamp"][i] = max(rows["available_timestamp"][i], publication)
        return rows

    monkeypatch.setattr(fixture, "_long_form_rows", sealed_inputs)
    bundle = fixture.seal_execution_only_v3_bundle(
        market_data={"open": prices - 2, "close": prices},
        engine_request=request, output_root=tmp_path,
    )
    result = _ENGINE_SERVICE_CLIENT.execute_engine_request(
        request, bundle.read_manifest(), market_data_bundle_root=str(bundle.manifest_path.parent), timeout=120,
    )
    snapshot, = result["event_window_snapshots"]
    assert pd.Timestamp(snapshot["entry_timestamp"]) == cutoff
    assert snapshot["status"] == ("scheduled" if offset_ns < 0 else "insufficient_data")
    assert all(x["clock"]["available_time_ns"] == cutoff.value + offset_ns for x in snapshot["inputs"])
    fills = result["results"][0]["timeline"]["result_tables"]["asset_fill_ledger"]
    assert bool(fills) == (offset_ns < 0)
