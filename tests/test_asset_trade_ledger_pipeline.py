"""Synthetic public entry -> Rust -> shared Parquet -> exact candidate proof."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from runtime_contracts.candidate_detail_locator import (
    ALL_ASSET_LEDGER_TABLES as ASSET_LEDGER_TABLES,
    load_candidate_detail_index,
    validate_asset_ledger_roles,
)
from tests.support.weight_baseline_fixtures import GOLDEN as _GOLDEN, run_weight_baseline_case


@pytest.mark.parametrize("strategy_key", tuple(_GOLDEN["public_strategies"]))
def test_all_public_shapes_publish_readable_shared_asset_ledgers(
    strategy_key: str, tmp_path: Path
) -> None:
    case = _GOLDEN["public_strategies"][strategy_key]
    managed = tmp_path / "managed_artifacts"
    result = run_weight_baseline_case(strategy_key, tmp_path, export_config={"output_dir": str(managed)})
    matrix = result["portfolio_matrix_summary"]
    metadata = matrix.get("shared_artifact_metadata")
    bundles = []
    if metadata is None:
        # Full-result exports use the other existing canonical manifest, not
        # the lazy matrix index. Dispatch on its contract, never on a strategy.
        for exported in result["exported_files"]:
            path = Path(exported)
            if path.suffix == ".json":
                value = json.loads(path.read_text(encoding="utf-8"))
                if value.get("schema_version") == "canonical_result_bundle.v1":
                    bundles.append(value)
        assert len(bundles) == 1
        assert bundles[0]["candidate_count"] == len(case["rows"])
        assert set(bundles[0]["result_hashes"]) == {
            row["result_hash"] for row in case["rows"]
        }
    else:
        assert metadata["candidate_count"] == len(case["rows"])
    encoded = json.dumps(matrix, ensure_ascii=False, default=str).encode("utf-8")
    assert len(encoded) < 150_000
    # Added evidence is stored once per shared table, not repeated inline per row.
    assert b'"Ledger_contract"' not in encoded
    paths_by_role = {name: set() for name in ASSET_LEDGER_TABLES}
    for expected in case["rows"]:
        candidate_id = expected["strategy_id"]
        if metadata is not None:
            indexed = load_candidate_detail_index(
                metadata, managed_root=managed, candidate_id=candidate_id
            )
            assert next(row for row in matrix["rows"] if row["strategy_id"] == candidate_id)["result_validation"]["result_hash"] == expected["result_hash"]
            refs = indexed["tables"]
        else:
            bundle = bundles[0]
            candidates = [
                c for c in bundle["candidates"] if c["strategy_id"] == candidate_id
            ]
            assert len(candidates) == 1
            assert candidates[0]["run_validation"]["result_validation"]["result_hash"] == expected["result_hash"]
            counts = candidates[0]["run_validation"]["result_validation"][
                "table_row_counts"
            ]
            refs = {
                role: {"path": bundle["bundle_paths"][role], "row_count": counts[role]}
                for role in ASSET_LEDGER_TABLES
            }
        assert validate_asset_ledger_roles(refs)
        if metadata is not None:
            nav_ref = (
                indexed["tables"].get("execution_equity_curve")
                or indexed["tables"]["equity_curve"]
            )
            nav_path = nav_ref["path"]
        else:
            nav_path = (
                bundle["bundle_paths"].get("execution_equity_curve")
                or bundle["bundle_paths"]["equity_curve"]
            )
        nav = pd.read_parquet(nav_path, filters=[("Backtest_id", "==", candidate_id)])
        assert set(nav["Observation_basis"]) == {"post_execution_drifted_weights.v1"}
        actual_columns = [
            column for column in nav if column.startswith("Actual_weight_")
        ]
        assert actual_columns
        assert nav[actual_columns + ["Actual_cash_weight"]].notna().all().all()
        assert (
            nav[actual_columns].sum(axis=1) + nav["Actual_cash_weight"]
        ).to_list() == pytest.approx([1.0] * len(nav))
        tables = {}
        for name in ASSET_LEDGER_TABLES:
            ref = refs[name]
            Path(ref["path"]).resolve().relative_to(managed.resolve())
            paths_by_role[name].add(ref["path"])
            frame = pd.read_parquet(
                ref["path"], filters=[("Backtest_id", "==", candidate_id)]
            )
            assert len(frame) == ref["row_count"]
            assert set(frame["Backtest_id"]) <= {candidate_id}
            assert set(frame["Ledger_contract"]) <= {"asset_position_ledger.v1"}
            tables[name] = frame
        summary = tables["asset_ledger_summary"]
        assert len(summary) == 1
        proof = summary.iloc[0]
        assert proof["Status"] == "validated"
        assert proof["Start_equity"] == 100.0
        assert proof["End_equity"] == pytest.approx(expected["final_equity"], rel=1e-12)
        cycles = tables["asset_trade_ledger"]
        fills = tables["asset_fill_ledger"]
        assert proof["Fill_notional_basis"] == "pre_fill_equity"
        equity = fills["Pre_fill_equity"]
        assert equity.notna().all() and equity.ge(0).all()
        notionals = equity * fills["Filled_delta"].abs()
        assert notionals.tolist() == pytest.approx(fills["Filled_notional"].tolist(), rel=1e-10, abs=1e-10)
        closed = fills["Closed_trade_id"].notna()
        assert closed.sum() == proof["Closed_count"]
        if strategy_key == "qqq_sma_cross":
            assert closed.any()
        assert notionals[closed].tolist() == pytest.approx(fills.loc[closed, "Filled_notional"].tolist(), rel=1e-10, abs=1e-10)
        assert len(fills) == proof["Fill_count"]
        assert len(cycles) == proof["Closed_count"] + proof["Open_count"]
        assert cycles["Net_pnl"].sum() + proof["Start_equity"] == pytest.approx(
            proof["End_equity"], rel=1e-10, abs=1e-10
        )
        assert fills["Allocated_cost"].sum() == pytest.approx(proof["Trade_cost"])
        assert cycles["Trade_cost"].sum() == pytest.approx(proof["Trade_cost"])
        assert cycles["Borrow_cost"].sum() == pytest.approx(proof["Borrow_cost"])
        pnl = tables["asset_pnl_ledger"]
        assert proof["Pnl_contract"] == "asset_valuation_pnl.v1"
        assert len(pnl) == proof["Pnl_row_count"]
        assert len(nav) == proof["Valuation_count"]
        # Independent, full-history arithmetic; not sampled charts or Rust totals.
        changes = pnl.groupby("Observation_index")["Net_pnl"].sum()
        reconstructed = (
            proof["Start_equity"]
            + changes.reindex(range(len(nav)), fill_value=0).cumsum()
        )
        assert reconstructed.to_list() == pytest.approx(
            nav["Equity_value"].to_list(), rel=1e-9, abs=1e-9
        )
        for field in ["Gross_pnl", "Trade_cost", "Borrow_cost", "Entry_notional"]:
            grouped = pnl.groupby("Trade_id")[field].sum()
            assert grouped.reindex(cycles["Trade_id"]).to_list() == pytest.approx(
                cycles[field].to_list(), rel=1e-9, abs=1e-9
            )
    assert all(len(paths) == 1 for paths in paths_by_role.values())
    assert not list(managed.glob("candidate_artifacts/*.json"))
