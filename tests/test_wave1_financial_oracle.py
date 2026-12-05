import json
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pytest

from backtester.EngineRequest_backtester import build_engine_request
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
from tests.support.public_example_fixtures import daily_quotes, seal_v3_bundle_for_request
from tests.test_engine_request_rust_runtime import FIXED_ALLOCATION_CONFIG, LONG_SHORT_ROTATION_CONFIG


@pytest.mark.parametrize("margin", [False, True], ids=["cash_spot", "stock_margin"])
def test_actual_quantity_and_nav_reconcile_with_partial_target(margin, record_property):
    path = LONG_SHORT_ROTATION_CONFIG if margin else FIXED_ALLOCATION_CONFIG
    config = json.loads(path.read_text(encoding="utf-8"))
    config["data"].update(start_date="2023-12-01", end_date="2024-07-10")
    config["rebalance"].update(trigger={"op": "calendar.quarter_start"}, adjustment_fraction=0.25, initial_entry="partial")
    if margin:
        config["computed_fields"][0].update(start_lag=2, end_lag=1)
        selection = config["selection"]
        del selection["long_top_n"], selection["short_bottom_n"]
        selection.update(long_top_pct=0.2, short_bottom_pct=0.2)
        config["allocation"]["position_limit"] = 0.5
    request = build_engine_request(config)
    cap = request["simulation"]["cash_quantity_capability"]
    symbols = config["universe"]["symbols"]
    with TemporaryDirectory(prefix="wf1-") as scratch:
        root = Path(scratch)
        bundle = seal_v3_bundle_for_request(request, daily_quotes, root / "bundle")
        execute = _ENGINE_SERVICE_CLIENT.execute_engine_request
        responses = []

        def observe(*args, **kwargs):
            response = execute(*args, **kwargs)
            responses.append(response)
            return response

        with patch.object(_ENGINE_SERVICE_CLIENT, "execute_engine_request", side_effect=observe):
            published = UnifiedBacktestRunnerBacktester().run(
                engine_request=request, market_data_bundle=bundle,
                export_config={"output_dir": str(root / "out"), "rust_direct_artifacts": True},
            )
        raw, = responses
        assert published["cash_native_validation"] == raw["cash_native_validation"]
        assert raw["cash_native_validation"]["status"] == "valid"
        rows = raw["cash_runtime"]["rebalance_audit"]
        quotes = daily_quotes(symbols, "XNYS", "2023-10-01T00:00:00Z", "2024-07-11T00:00:00Z")
        checked = []
        for row in rows:
            if "target_quantity_atoms" not in row:
                continue
            reference = row["reference_session"]
            assert reference < row["session"]
            symbol = row["instrument"]
            weight = Decimal(str(row["target_weights"].get(symbol, 0)))
            nav = Decimal(row["planning_nav_atoms"]) / 10 ** cap["money_scale"]
            price = Decimal(str(quotes.loc[reference, ("Close", symbol)]))
            held = int(row["held_quantity_atoms"])
            ideal = nav * weight / price * 10 ** cap["quantity_scale"]
            desired = held + Decimal("0.25") * (ideal - held)
            increment = cap["quantity_increment"]
            expected = int(desired / increment) * increment
            actual = int(row["target_quantity_atoms"])
            assert actual == expected
            assert int(row["delta_quantity_atoms"]) == actual - held
            checked.append([row["session"], symbol, held, expected, actual])
        assert any(held != target for _, _, held, target, _ in checked)
        assert any(held != 0 for _, _, held, _, _ in checked)
        if margin:
            assert any(target < 0 for _, _, _, target, _ in checked)
        orders = [row for row in rows if "cancel_count" in row]
        assert orders and all(row["fill_count"] > 0 and row["cancel_count"] == 0 for row in orders)
        record_property("quantity_checks", json.dumps(checked))
        record_property("validation", raw["cash_native_validation"]["status"])
