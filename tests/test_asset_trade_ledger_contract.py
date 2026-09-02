from __future__ import annotations

import hashlib
from pathlib import Path

import pandas as pd
import pytest

from backtester.RuntimeContracts_backtester import build_canonical_result_bundle
from runtime_contracts.asset_ledger import load_asset_ledger_frames

from runtime_contracts.candidate_detail_locator import (
    ASSET_LEDGER_TABLES,
    CandidateDetailLocatorError,
    load_candidate_detail_index,
    validate_asset_ledger_roles,
    write_candidate_detail_index,
)


def refs():
    return {
        role: {"row_count": 1 if role == "asset_ledger_summary" else 0}
        for role in ASSET_LEDGER_TABLES
    }


def test_old_absent_ledger_is_not_a_verified_empty_ledger():
    assert validate_asset_ledger_roles({"equity_curve": {}}) is False
    assert validate_asset_ledger_roles(refs()) is True


@pytest.mark.parametrize("damage", [None, "missing", "count", "capability"])
def test_valuation_capability_cannot_lose_its_declared_table(damage):
    candidate = "test:single_backtest:fixed"
    counts = {role: ref["row_count"] for role, ref in refs().items()}
    if damage != "missing":
        counts["asset_pnl_ledger"] = 0
    frames = {
        role: pd.DataFrame(
            {
                "Backtest_id": [candidate] * count,
                "Ledger_contract": ["asset_position_ledger.v1"] * count,
            }
        )
        for role, count in counts.items()
    }
    frames["asset_ledger_summary"]["Pnl_contract"] = "asset_valuation_pnl.v1"
    if damage == "capability":
        frames["asset_ledger_summary"]["Pnl_contract"] = None
    frames["asset_ledger_summary"]["Pnl_row_count"] = 5 if damage == "count" else 0
    if damage:
        with pytest.raises(ValueError, match="valuation P&L ledger"):
            load_asset_ledger_frames(
                candidate_id=candidate, row_counts=counts, read_table=frames.__getitem__
            )
    else:
        result = load_asset_ledger_frames(
            candidate_id=candidate, row_counts=counts, read_table=frames.__getitem__
        )
        assert "asset_pnl_ledger" in result


@pytest.mark.parametrize("damage", [None, "candidate", "contract", "null", "count"])
def test_hydrated_ledger_preserves_identity_counts_and_empty_tables(damage):
    candidate = "test:single_backtest:fixed"
    frames = {
        role: pd.DataFrame(
            {
                "Backtest_id": [candidate] * ref["row_count"],
                "Ledger_contract": ["asset_position_ledger.v1"] * ref["row_count"],
            }
        )
        for role, ref in refs().items()
    }
    if damage == "candidate":
        frames["asset_ledger_summary"].loc[
            0, "Backtest_id"
        ] = "other:single_backtest:fixed"
    elif damage == "contract":
        frames["asset_ledger_summary"].loc[0, "Ledger_contract"] = "unknown"
    elif damage == "null":
        frames["asset_ledger_summary"].loc[0, "Ledger_contract"] = None
    elif damage == "count":
        frames["asset_ledger_summary"] = frames["asset_ledger_summary"].iloc[:0]
    kwargs = {
        "candidate_id": candidate,
        "row_counts": {role: ref["row_count"] for role, ref in refs().items()},
        "read_table": frames.__getitem__,
    }
    if damage is None:
        result = load_asset_ledger_frames(**kwargs)
        assert set(result) == ASSET_LEDGER_TABLES
        assert result["asset_fill_ledger"].empty
    else:
        with pytest.raises(ValueError):
            load_asset_ledger_frames(**kwargs)


@pytest.mark.parametrize("include_pnl", [False, True])
@pytest.mark.parametrize(
    "missing", [None, *sorted(ASSET_LEDGER_TABLES), "all", "asset_pnl_ledger"]
)
def test_full_canonical_export_cannot_drop_declared_ledger_roles(missing, include_pnl):
    paths = {role: f"{role}.parquet" for role in ASSET_LEDGER_TABLES}
    counts = {role: ref["row_count"] for role, ref in refs().items()}
    if include_pnl:
        paths["asset_pnl_ledger"] = "pnl.parquet"
        counts["asset_pnl_ledger"] = 0
    paths["equity_curve"] = "equity.parquet"
    if missing == "all":
        paths = {"equity_curve": "equity.parquet"}
    elif missing is not None:
        paths.pop(missing, None)
    kwargs = {
        "run_id": "run",
        "candidates": [
            {
                "run_validation": {
                    "result_validation": {
                        "schema_version": "result_validation_report.v1",
                        "status": "valid",
                        "result_hash": "a" * 64,
                        "table_row_counts": counts,
                    }
                }
            }
        ],
        "table_paths": paths,
        "artifact_paths": list(paths.values()),
    }
    if missing is None or (missing == "asset_pnl_ledger" and not include_pnl):
        assert build_canonical_result_bundle(**kwargs)["candidate_count"] == 1
    else:
        with pytest.raises(ValueError, match="missing declared asset ledger"):
            build_canonical_result_bundle(**kwargs)


@pytest.mark.parametrize("missing", sorted(ASSET_LEDGER_TABLES))
def test_partial_ledger_is_rejected(missing):
    tables = refs()
    del tables[missing]
    with pytest.raises(CandidateDetailLocatorError, match="incomplete"):
        validate_asset_ledger_roles(tables)


@pytest.mark.parametrize("count", [0, 2, -1, True, None, 1.5, "1"])
def test_invalid_summary_cardinality_is_rejected(count):
    tables = refs()
    tables["asset_ledger_summary"]["row_count"] = count
    with pytest.raises(CandidateDetailLocatorError):
        validate_asset_ledger_roles(tables)


def test_shared_candidate_index_roundtrip_retains_all_ledger_roles(tmp_path: Path):
    tables = refs()
    tables["equity_curve"] = {"row_count": 1}
    for name, ref in tables.items():
        path = tmp_path / f"{name}.parquet"
        pd.DataFrame(
            {"Backtest_id": ["test:single_backtest:fixed"] * ref["row_count"]}
        ).to_parquet(path)
        ref["path"] = str(path)
    locator = tmp_path / "sample_candidate_detail_locator.json"
    locator.write_text("{}", encoding="utf-8")
    metadata = write_candidate_detail_index(
        {
            "locator_path": str(locator),
            "storage_run_id": "run",
            "candidate_count": 1,
            "candidate_refs": {
                "test:single_backtest:fixed": {"candidate_index": 0, "tables": tables}
            },
        },
        managed_root=tmp_path,
    )
    loaded = load_candidate_detail_index(
        metadata, managed_root=tmp_path, candidate_id="test:single_backtest:fixed"
    )
    assert ASSET_LEDGER_TABLES <= loaded["tables"].keys()
    assert loaded["tables"]["asset_ledger_summary"]["row_count"] == 1
    index = Path(metadata["index_path"])
    frame = pd.read_parquet(index)
    frame = frame.loc[frame["table_name"] != "asset_fill_ledger"]
    frame.to_parquet(index, index=False)
    metadata["index_content_hash"] = (
        "sha256:" + hashlib.sha256(index.read_bytes()).hexdigest()
    )
    with pytest.raises(CandidateDetailLocatorError, match="incomplete"):
        load_candidate_detail_index(
            metadata, managed_root=tmp_path, candidate_id="test:single_backtest:fixed"
        )
