"""Independent input binding and fixture-specific complete asset-ledger checks."""

import hashlib
import json
import math
from pathlib import Path
import pandas as pd
from tests.support.allocation_fixture import DATES, SYMBOLS, WEIGHTS


def bind_inputs(root, run_id):
    snapshot = root / f"outputs/app/run_snapshots/{run_id}"
    raw_path = root / "workspace/runs/allocation-22a.json"
    raw = json.loads(raw_path.read_text())
    saved = json.loads((snapshot / "run_config.json").read_text())
    normalized = json.loads((snapshot / "strategy_run.json").read_text())
    assert raw == saved, "input/config_snapshot"
    for config in [saved, normalized]:
        assert config["allocation"] == {
            "method": "fixed_weights",
            "weights": dict(zip(SYMBOLS, WEIGHTS)),
            "cash_policy": "keep_unallocated_cash",
        }, "input/allocation"
        assert config["rebalance"] == {"trigger": {"op": "calendar.year_start"}}, (
            "input/schedule"
        )
        assert config["fill_model"]["cost"]["transaction_cost"] == 0.001, "input/fee"
        assert config["fill_model"]["cost"]["slippage"] == 0.0005, "input/slippage"
        assert config["fill_model"]["actions"] == [
            {
                "signal": "rebalance",
                "offset_bars": 0,
                "price": "close",
                "action": "set_target_weights",
            }
        ], "input/timing"
        assert config["universe"]["symbols"] == SYMBOLS
        assert (
            config["data"]["start_date"] == DATES[0]
            and config["data"]["end_date"] == "2025-01-04"
        )
    assert normalized["simulation"]["account"]["starting_balance"] == 100, (
        "input/capital"
    )
    assert normalized["fill_model"]["liquidity"] == {"max_fill_fraction": 1.0}, (
        "input/fill"
    )
    assert normalized["fill_model"]["cost"]["short_borrow_rate_annual"] == 0
    ref = json.loads((snapshot / "market_data_bundle_ref.json").read_text())
    manifest_path = Path(ref["manifest_path"])
    manifest = json.loads(manifest_path.read_text())
    assert manifest["seal"]["state"] == "sealed"
    assert manifest["seal"]["content_hash"] == ref["content_hash"]
    assert manifest["execution_stream"]["provider_id"] == "csv"
    assert manifest["execution_stream"]["connector_id"] == "csv_rust_v1"
    execution_path = manifest_path.parent / "execution_rows.parquet"
    execution = pd.read_parquet(execution_path)
    assert len(execution) == len(DATES) * len(SYMBOLS)
    assert not execution.duplicated(["session_label", "symbol"]).any()
    hashes = {}
    for field in ["open", "high", "low", "close", "volume"]:
        path = Path(saved["data"][field]["path"])
        assert path.resolve() == (root / f"workspace/datasets/{field}.csv").resolve()
        raw_table = pd.read_csv(path)
        assert raw_table.Time.tolist() == DATES and raw_table.columns.tolist() == [
            "Time",
            *SYMBOLS,
        ]
        sealed = execution.pivot(
            index="session_label", columns="symbol", values=field
        ).reindex(index=DATES, columns=SYMBOLS)
        assert sealed.to_numpy().tolist() == raw_table[SYMBOLS].to_numpy().tolist(), (
            "input/sealed_" + field
        )
        hashes[str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
    consumed = pd.read_parquet(snapshot / "consumed_market_data.parquet")
    close = pd.read_csv(saved["data"]["close"]["path"])
    assert (
        consumed[SYMBOLS].to_numpy().tolist() == close[SYMBOLS].to_numpy().tolist()
    ), "input/consumed_close"
    authority = saved["data"]["session_window_authority"]
    assert (
        manifest["calendars"]["XNYS"]["logical_rows_hash"]
        == authority["logical_rows_hash"]
    )
    for path in [
        raw_path,
        snapshot / "run_config.json",
        snapshot / "strategy_run.json",
        snapshot / "consumed_market_data.parquet",
        snapshot / "market_data_bundle_ref.json",
        manifest_path,
        execution_path,
        Path(authority["table_path"]),
    ]:
        hashes[str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
    return {
        "sha256": hashes,
        "sealed_content_hash": ref["content_hash"],
        "oracle_assumptions": {
            "capital": 100,
            "weights": dict(zip(SYMBOLS, WEIGHTS)),
            "fee": 0.001,
            "slippage": 0.0005,
            "schedule": "calendar.year_start",
            "fill_fraction": 1.0,
        },
    }


def validate_ledgers(pnl, fills, trades, summary, expected, checks, compare):
    candidate = "allocation_22a:single_backtest:fixed"
    for role, df in [
        ("pnl", pnl),
        ("fills", fills),
        ("trades", trades),
        ("summary", summary),
    ]:
        assert set(df.Backtest_id) == {candidate}, "ledger/" + role + "/candidate"
        for column in df.select_dtypes(include="number").columns:
            assert all(math.isfinite(float(x)) for x in df[column]), (
                "ledger/" + role + "/finite/" + column
            )
        if "Asset" in df:
            assert set(df.Asset) == set(SYMBOLS), "ledger/" + role + "/assets"
    assert len(summary) == 1, "ledger/summary/cardinality"
    assert len(trades) == 5 and not trades.Asset.duplicated().any(), (
        "ledger/trades/cardinality"
    )
    assert set(trades.Status) == {"open"} and set(trades.Entry_time) == {DATES[0]}
    assert trades.Exit_time.isna().all()
    ids = dict(zip(trades.Asset, trades.Trade_id))
    assert pnl.Sequence.tolist() == list(range(len(pnl))), "ledger/pnl/sequence"
    expected_pnl = {
        (int(x["index"]), x["asset"])
        for x in expected
        if float(x["pnl"]) != 0 or float(x["fee"]) != 0
    }
    assert not pnl.duplicated(["Observation_index", "Asset"]).any(), (
        "ledger/pnl/duplicates"
    )
    assert set(zip(pnl.Observation_index, pnl.Asset)) == expected_pnl, "ledger/pnl/rows"
    for row in pnl.itertuples():
        assert row.Observation_index == int(
            row.Observation_index
        ) and 0 <= row.Observation_index < len(DATES), "ledger/pnl/index"
        assert row.Time == DATES[int(row.Observation_index)], "ledger/pnl/time"
        assert row.Trade_id == ids[row.Asset], "ledger/pnl/trade_identity"
        compare(
            checks,
            f"ledger/pnl/{row.Sequence}/net",
            row.Gross_pnl - row.Trade_cost,
            row.Net_pnl,
            True,
        )
        assert row.Borrow_cost == 0
    expected_fills = {
        (x["date"], x["asset"]): x for x in expected if float(x["fee"]) > 0
    }
    assert not fills.duplicated(["Time", "Asset"]).any(), "ledger/fills/duplicates"
    assert set(zip(fills.Time, fills.Asset)) == set(expected_fills), "ledger/fills/rows"
    assert fills.Order_id.is_unique and set(fills.Phase) == {"rebalance"}
    for row in fills.itertuples():
        exp = expected_fills[(row.Time, row.Asset)]
        target = WEIGHTS[SYMBOLS.index(row.Asset)]
        for field, value in [
            ("Before_weight", float(exp["drift"])),
            ("Target_weight", target),
            ("Filled_delta", target - float(exp["drift"])),
            (
                "Filled_notional",
                abs(target - float(exp["drift"])) * float(exp["pre_nav"]),
            ),
            ("Allocated_cost", float(exp["fee"])),
        ]:
            compare(
                checks,
                f"ledger/fills/{row.Time}/{row.Asset}/{field}",
                value,
                getattr(row, field),
                field in {"Filled_notional", "Allocated_cost"},
            )
    for row in trades.itertuples():
        items = [x for x in expected if x["asset"] == row.Asset]
        gross = sum(float(x["pnl"]) for x in items)
        fee = sum(float(x["fee"]) for x in items)
        target = WEIGHTS[SYMBOLS.index(row.Asset)]
        basis = sum(
            max(0, target - float(x["drift"])) * float(x["pre_nav"])
            for x in items
            if float(x["fee"]) > 0
        )
        for field, value in [
            ("Entry_notional", basis),
            ("Gross_pnl", gross),
            ("Trade_cost", fee),
            ("Net_pnl", gross - fee),
            ("Net_return", (gross - fee) / basis),
        ]:
            compare(
                checks,
                "ledger/trades/" + row.Asset + "/" + field,
                value,
                getattr(row, field),
                field != "Net_return",
            )
        assert row.Borrow_cost == 0 and row.Fill_count == 3
    for field, value in [
        ("Start_equity", 100),
        ("End_equity", float(expected[-1]["nav"])),
        ("Gross_pnl", sum(float(x["pnl"]) for x in expected)),
        ("Trade_cost", sum(float(x["fee"]) for x in expected)),
        ("Open_cycle_net_pnl", float(expected[-1]["nav"]) - 100),
    ]:
        compare(
            checks,
            "ledger/summary/" + field,
            value,
            float(summary.iloc[0][field]),
            True,
        )
    assert summary.iloc[0].Valuation_count == len(DATES)
    assert summary.iloc[0].Pnl_row_count == len(pnl)
    assert summary.iloc[0].Fill_count == len(fills)
    assert summary.iloc[0].Open_count == 5 and summary.iloc[0].Closed_count == 0
