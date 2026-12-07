"""Reviewer-authored rational expectations against the real EngineRequest route."""

import json
import os
from pathlib import Path
import exchange_calendars
import pandas as pd
import pytest
from tests.support.allocation_checks import compare
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle
from tests.test_engine_request_rust_runtime import (
    FIXED_ALLOCATION_CONFIG,
    _bind_fixture_provider,
    _bind_historical_weight_account,
)
from backtester.EngineRequest_backtester import build_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import (
    preflight_execution_capability,
)
from runtime_transport import rust_core_bridge as bridge

CASES = json.loads(
    (Path(__file__).parent / "fixtures/allocation_oracle_cases.json").read_text()
)["cases"]


@pytest.mark.parametrize("case", CASES, ids=[x["id"] for x in CASES])
def test_allocation_reviewer_rational_oracle(case, tmp_path):
    config = json.loads(FIXED_ALLOCATION_CONFIG.read_text())
    _bind_historical_weight_account(config)
    calendar = exchange_calendars.get_calendar("XNYS")
    dates = []
    year = 2023
    session_index = 0
    for i, rebalance in enumerate(case["rebalance_flags"]):
        if i and rebalance:
            year += 1
            session_index = 0
        sessions = calendar.sessions_in_range(f"{year}-01-01", f"{year}-01-31")
        dates.append(sessions[session_index].date().isoformat())
        session_index += 1
    _bind_fixture_provider(config, start_date=dates[0], end_date=dates[-1])
    symbols = [f"ASSET{i}" for i in range(len(case["weights"]))]
    config["universe"]["symbols"] = symbols
    config["allocation"]["weights"] = {
        s: float(w) for s, w in zip(symbols, case["weights"])
    }
    config["risk"]["max_positions"] = len(symbols)
    config["fill_model"]["cost"] = {
        "transaction_cost": float(case["cost_rate"]),
        "slippage": 0.0,
    }
    config["fill_model"]["liquidity"] = {
        "max_fill_fraction": float(case["max_fill_fraction"])
    }
    config["metadata"]["strategy_id"] = "oracle_" + case["id"]
    request = build_engine_request(config)
    preflight_execution_capability(request)
    bundle = seal_execution_only_v3_bundle(
        market_data={
            "close": pd.DataFrame(
                case["prices"], index=pd.to_datetime(dates), columns=symbols
            )
        },
        engine_request=request,
        output_root=tmp_path / "b",
    )
    result = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )
    checks = []
    assert len(result["events"]) == len(case["rows"])
    for index, (event, expected) in enumerate(zip(result["events"], case["rows"])):
        assert event["time"] == dates[index]
        values = expected["values"]
        for field in (
            "equity_before_trade",
            "equity_after_trade",
            "portfolio_return",
            "turnover",
            "cost_drag",
            "cash_weight",
        ):
            compare(
                checks,
                f"{index}/{field}",
                values[field]["approx"],
                event[field],
                field.startswith("equity"),
            )
        for field, ef in [
            ("target_weights", "post_weights"),
            ("drift_weights", "drift_weights"),
            ("contribution", "contribution"),
        ]:
            assert set(event[field]).issubset(symbols), (index, field, event[field])
            for asset, value in zip(symbols, values[ef]):
                compare(
                    checks,
                    f"{index}/{field}/{asset}",
                    value["approx"],
                    event[field].get(asset, 0.0),
                )
        if not case["rebalance_flags"][index]:
            assert event.get("orders", []) == []
    if case["id"] == "partial_fill_50pct":
        assert {o["status"] for o in result["events"][0]["orders"]} == {
            "partially_filled"
        }
    if case["id"] == "flat_initial_cost":
        assert result["active_rebalances"] == 1
    evidence = os.environ.get("LO2CIN4BT_ALLOCATION_EVIDENCE")
    if evidence:
        with (Path(evidence) / (case["id"] + ".json")).open("x", encoding="utf-8") as f:
            json.dump(dict(case=case, checks=checks, actual=result), f, indent=2)
