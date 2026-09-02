"""I/O handoff of Rust-validated asset ledgers; no financial calculations."""

from collections.abc import Callable, Mapping
from typing import Any

import pandas as pd

from .candidate_detail_locator import (
    ALL_ASSET_LEDGER_TABLES,
    validate_asset_ledger_roles,
)


def load_asset_ledger_frames(
    *,
    candidate_id: str,
    row_counts: Mapping[str, Any],
    read_table: Callable[[str], pd.DataFrame],
) -> dict[str, pd.DataFrame]:
    if not isinstance(row_counts, Mapping):
        raise ValueError("asset ledger row counts must be a mapping")
    refs = {
        name: {"row_count": row_counts[name]}
        for name in ALL_ASSET_LEDGER_TABLES.intersection(row_counts)
    }
    if not validate_asset_ledger_roles(refs):
        return {}
    frames = {}
    for name, ref in sorted(refs.items()):
        frame = read_table(name)
        if not isinstance(frame, pd.DataFrame) or len(frame) != ref["row_count"]:
            raise ValueError(f"asset ledger row count mismatch: {name}")
        if "Backtest_id" not in frame or "Ledger_contract" not in frame:
            raise ValueError(f"asset ledger identity columns are missing: {name}")
        if frame[["Backtest_id", "Ledger_contract"]].isna().any().any():
            raise ValueError(f"asset ledger identity values are missing: {name}")
        if not frame["Backtest_id"].eq(candidate_id).all():
            raise ValueError(f"asset ledger candidate mismatch: {name}")
        if not frame["Ledger_contract"].eq("asset_position_ledger.v1").all():
            raise ValueError(f"asset ledger contract mismatch: {name}")
        frames[name] = frame
    summary = frames["asset_ledger_summary"]
    advertised = "Pnl_contract" in summary and summary["Pnl_contract"].notna().any()
    if "asset_pnl_ledger" in frames and not advertised:
        raise ValueError("valuation P&L ledger has no capability declaration")
    if advertised:
        if (
            not summary["Pnl_contract"].eq("asset_valuation_pnl.v1").all()
            or "asset_pnl_ledger" not in frames
        ):
            raise ValueError("declared valuation P&L ledger is missing or unsupported")
        if "Pnl_row_count" not in summary or summary["Pnl_row_count"].iloc[0] != len(
            frames["asset_pnl_ledger"]
        ):
            raise ValueError("valuation P&L ledger row count mismatch")
    return frames
