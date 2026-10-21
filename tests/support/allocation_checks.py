"""Read-only independent allocation assertions; never supplies production results."""

import csv
import hashlib
import io
import json
import math
import subprocess
from pathlib import Path
import pandas as pd
from tests.support.allocation_fixture import SYMBOLS, WEIGHTS, DATES


def compare(checks, label, expected, actual, money=False):
    tolerance = 1e-10 + 1e-12 * abs(expected) if money else 1e-12
    ok = math.isfinite(actual) and abs(actual - expected) <= tolerance
    checks.append(
        dict(
            field=label, expected=expected, actual=actual, tolerance=tolerance, pass_=ok
        )
    )
    assert ok, checks[-1]


def verify_saved(root, run_id, oracle_exe, evidence=None, api_payloads=None):
    from tests.support.allocation_integrity import bind_inputs, validate_ledgers

    input_binding = bind_inputs(root, run_id)
    config_path = root / "workspace/runs/allocation-22a.json"
    raw = subprocess.check_output(
        [
            str(oracle_exe),
            str(root / "workspace/datasets/close.csv"),
            ",".join(map(str, WEIGHTS)),
            ".0015",
        ],
        text=True,
    )
    expected = list(csv.DictReader(io.StringIO(raw)))
    manifest = json.loads(
        (root / f"outputs/app/artifact_manifests/{run_id}.json").read_text()
    )

    def table(role):
        matches = [
            Path(x["path"]) for x in manifest["artifacts"] if x["artifact_type"] == role
        ]
        assert len(matches) == 1, (role, matches)
        return pd.read_parquet(matches[0])

    equity = table("portfolio_equity_curve_parquet")
    execution = table("portfolio_execution_equity_curve_parquet")
    pd.testing.assert_frame_equal(equity, execution)
    # Ledger roles are in the committed manifest, independent of filenames.
    metadata_path = next(
        Path(x["path"])
        for x in manifest["artifacts"]
        if x["artifact_type"] == "portfolio_metadata_json"
    )
    metadata = json.loads(metadata_path.read_text())
    from app.runtime.registry import AppRegistry

    registry = AppRegistry(root)

    def ledger(role):
        path = Path(metadata["bundle_paths"][role])
        registry.result_packages.verify_artifact_path(run_id, path)
        return pd.read_parquet(path)

    pnl = ledger("asset_pnl_ledger")
    summary = ledger("asset_ledger_summary")
    fills = ledger("asset_fill_ledger")
    assert equity["Time"].tolist() == DATES
    assert len(equity) == len(expected) // 5
    assert equity["Backtest_id"].unique().tolist() == [
        "allocation_22a:single_backtest:fixed"
    ]
    assert set(pnl.Asset) == set(SYMBOLS)
    assert summary.iloc[0]["Valuation_count"] == len(DATES)
    checks = []
    validate_ledgers(
        pnl, fills, ledger("asset_trade_ledger"), summary, expected, checks, compare
    )
    for item in expected:
        idx = int(item["index"])
        asset = item["asset"]
        actual = equity.iloc[idx]
        for ef, af in [
            ("nav", "Equity_value"),
            ("cash_weight", "Cash_weight"),
            ("turnover", "Turnover"),
            ("cost_drag", "Cost_drag"),
            ("portfolio_return", "Portfolio_return"),
            ("weight", "Weight_" + asset),
            ("contribution", "Contribution_" + asset),
        ]:
            compare(
                checks,
                f"{idx}/{asset}/{af}",
                float(item[ef]),
                float(actual[af]),
                ef == "nav",
            )
        compare(
            checks,
            f"{idx}/{asset}/cash_value_derived",
            float(item["cash"]),
            float(actual.Equity_value * actual.Cash_weight),
            True,
        )
        compare(
            checks,
            f"{idx}/{asset}/asset_value_derived",
            float(item["asset_value"]),
            float(actual.Equity_value * actual["Weight_" + asset]),
            True,
        )
        rows = pnl[(pnl.Observation_index == idx) & (pnl.Asset == asset)]
        # Missing delta rows are valid only for zero change, certified by the
        # ledger summary's full valuation count, not a missing asset ledger.
        for ef, af in [("pnl", "Gross_pnl"), ("fee", "Trade_cost")]:
            compare(
                checks,
                f"{idx}/{asset}/ledger_{af}",
                float(item[ef]),
                float(rows[af].sum()),
                True,
            )
    for idx in range(len(equity)):
        expected_fee = sum(float(x["fee"]) for x in expected[idx * 5 : (idx + 1) * 5])
        compare(
            checks,
            f"{idx}/Trade_cost",
            expected_fee,
            float(equity.iloc[idx].Trade_cost),
            True,
        )
    assert all(Path(path).is_file() for path in metadata["bundle_paths"].values())
    # Every scheduled boundary and no other date has fills; zero-change intervals
    # retain NAV and cash amounts. Candidate rows cannot be silently omitted.
    assert set(fills.Time) == {"2023-12-28", "2024-01-02", "2025-01-02"}
    # Expected bridge comes only from the standalone oracle's raw-price ledger.
    first = float(expected[0]["nav"])
    last = float(expected[-1]["nav"])
    arithmetic = sum(float(item["contribution"]) for item in expected)
    bridge = dict(
        starting_capital=100.0,
        first_nav=first,
        last_nav=last,
        capital_return=last / 100 - 1,
        saved_curve_return=last / first - 1,
        arithmetic_contribution=arithmetic,
        residual_and_compounding=last / first - 1 - arithmetic,
        total_trade_cost=sum(float(item["fee"]) for item in expected),
    )
    compare(
        checks,
        "bridge/capital_return",
        bridge["capital_return"],
        float(equity.iloc[-1].Equity_value / 100 - 1),
    )
    compare(
        checks,
        "bridge/first_saved_nav_return",
        bridge["saved_curve_return"],
        float(equity.iloc[-1].Equity_value / equity.iloc[0].Equity_value - 1),
    )
    compare(
        checks,
        "bridge/arithmetic_contribution",
        arithmetic,
        float(equity[[f"Contribution_{a}" for a in SYMBOLS]].sum().sum()),
    )
    if api_payloads is None:
        from app.api.service import AppAPIService

        api = AppAPIService(root)
        candidate = "allocation_22a:single_backtest:fixed"
        detail = api.backtest_detail_initial(run_id, candidate)
        overview = api.metrics_overview(run_id)
    else:
        detail, overview = api_payloads
    compare(
        checks,
        "api/metrics_matrix.total_return",
        bridge["saved_curve_return"],
        detail["metrics_matrix"]["total_return"],
    )
    assert len(overview["rows"]) == 1
    compare(
        checks,
        "api/overview.total_return",
        bridge["saved_curve_return"],
        overview["rows"][0]["total_return"],
    )
    for field, key in [
        ("portfolio_total_return", "saved_curve_return"),
        ("total_asset_contribution", "arithmetic_contribution"),
        ("residual_and_compounding", "residual_and_compounding"),
    ]:
        compare(
            checks,
            "api/asset_contribution_summary." + field,
            bridge[key],
            detail["asset_contribution_summary"][field],
        )
    compare(
        checks,
        "api/turnover_summary.total_trade_cost",
        bridge["total_trade_cost"],
        detail["turnover_summary"]["total_trade_cost"],
        True,
    )
    compare(
        checks,
        "api/capital_vs_saved_bridge",
        bridge["capital_return"],
        (1 + detail["metrics_matrix"]["total_return"]) * (first / 100) - 1,
    )
    assert len(detail["equity_series"]) == len(DATES)
    for idx, point in enumerate(detail["equity_series"]):
        assert point["time"] == DATES[idx]
        compare(
            checks,
            f"api/equity/{idx}",
            float(expected[idx * 5]["nav"]),
            point["value"],
            True,
        )
    assets = {row["asset"]: row for row in detail["asset_contribution_rows"]}
    assert set(assets) == set(SYMBOLS)
    for asset in SYMBOLS:
        contribution = sum(
            float(item["contribution"]) for item in expected if item["asset"] == asset
        )
        compare(
            checks,
            "api/asset/" + asset,
            contribution,
            assets[asset]["return_contribution"],
        )
    for row in detail["rebalance_rows"]:
        items = [item for item in expected if item["date"] == row["time"]]
        assert len(items) == 5
        compare(
            checks,
            "api/rebalance_fee/" + row["time"],
            sum(float(item["fee"]) for item in items),
            row["trade_cost"],
            True,
        )
    result = dict(
        input_binding=input_binding,
        config_sha256=hashlib.sha256(config_path.read_bytes()).hexdigest(),
        run_id=run_id,
        root=str(root),
        rows=len(equity),
        checks=checks,
        bridge=bridge,
        oracle_source_sha256=hashlib.sha256(
            (Path(__file__).with_name("allocation_oracle.rs")).read_bytes()
        ).hexdigest(),
    )
    if evidence:
        with Path(evidence).open("x", encoding="utf-8") as f:
            json.dump(result, f, indent=2)
    return result


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--detail", type=Path, required=True)
    parser.add_argument("--overview", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    result = verify_saved(
        args.root,
        args.run_id,
        args.oracle,
        args.evidence,
        (json.loads(args.detail.read_text()), json.loads(args.overview.read_text())),
    )
    print(json.dumps(dict(checks=len(result["checks"]), bridge=result["bridge"])))
