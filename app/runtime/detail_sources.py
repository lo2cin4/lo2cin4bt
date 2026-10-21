"""I/O-only boundary between indexed results and the Rust detail projector.

Table roles come from the canonical candidate index, never file basenames or
strategy profiles. Session attribution and execution observations stay distinct.
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any, Callable

import pandas as pd
import pyarrow.parquet as pq

from runtime_contracts.candidate_detail_locator import load_candidate_detail_index
from runtime_contracts.windows_path_io import io_path

DETAIL_PROJECTION_REVISION = "indexed_detail.v3"
DETAIL_TABLES = frozenset(
    {
        "equity_curve",
        "execution_equity_curve",
        "holdings",
        "rebalance_audit",
        "rebalance_trades",
        "risk_gate_events",
    }
)


def load_indexed_detail_frames(
    metadata: dict[str, Any],
    *,
    managed_root: Path,
    candidate_id: str,
    verify_path: Callable[[Path], Any] | None = None,
) -> tuple[dict[str, pd.DataFrame], list[Path]]:
    indexed = load_candidate_detail_index(
        metadata,
        managed_root=managed_root,
        candidate_id=candidate_id,
    )
    index_path = Path(indexed["index_path"])
    if verify_path:
        verify_path(index_path)
    frames: dict[str, pd.DataFrame] = {}
    sources = [index_path]
    for name, ref in indexed["tables"].items():
        if name not in DETAIL_TABLES:
            continue
        path = Path(ref["path"])
        if verify_path:
            verify_path(path)
        # Empty tables can have Arrow null identity columns. Only that case
        # permits an unfiltered read; an invalid nonempty table fails closed.
        if pq.read_metadata(io_path(path)).num_rows == 0:
            frame = pd.read_parquet(io_path(path))
        else:
            frame = pd.read_parquet(io_path(path), filters=[("Backtest_id", "==", candidate_id)])
        if "Backtest_id" not in frame.columns or (
            not frame.empty and not frame["Backtest_id"].eq(candidate_id).all()
        ):
            raise ValueError(f"detail table candidate identity mismatch: {name}")
        if len(frame) != ref["row_count"]:
            raise ValueError(f"detail table row count mismatch: {name}")
        frames[name] = frame
        sources.append(path)
    if "equity_curve" not in frames or frames["equity_curve"].empty:
        raise ValueError("indexed detail is missing session equity_curve")
    return frames, sources


def finite_column(frame: pd.DataFrame, name: str) -> list[float]:
    if name not in frame.columns:
        raise ValueError(f"detail source column is missing: {name}")
    values = [float(value) for value in frame[name]]
    if any(not math.isfinite(value) for value in values):
        raise ValueError(f"detail source column is non-finite: {name}")
    return values


def session_asset_input(frame: pd.DataFrame) -> dict[str, Any]:
    if "Session_label" not in frame.columns:
        raise ValueError("session attribution is missing Session_label")
    return {
        "asset_session_labels": [str(value) for value in frame["Session_label"]],
        "contribution_series": {
            str(key).removeprefix("Contribution_"): finite_column(frame, key)
            for key in frame
            if str(key).startswith("Contribution_")
        },
        "weight_series": {
            str(key).removeprefix("Weight_"): finite_column(frame, key)
            for key in frame
            if str(key).startswith("Weight_")
        },
    }


def complete_projection(
    payload: dict[str, Any],
    *,
    table_counts: dict[str, int],
    attribution_assets: set[str] | None = None,
) -> dict[str, Any]:
    """Reject silent table loss before publication; prepare a bounded chart view.

    Sampling selects complete existing timestamp groups. It never calculates
    returns/weights or alters the full, pageable holdings/event tables.
    """
    for source, output in {
        "holdings": "holding_rows",
        "rebalance_audit": "rebalance_rows",
        "rebalance_trades": "allocation_change_rows",
        "risk_gate_events": "risk_gate_rows",
    }.items():
        if (
            source in table_counts
            and len(payload.get(output) or []) != table_counts[source]
        ):
            raise ValueError(f"detail projection lost persisted rows: {source}")
    curve_source = (
        "execution_equity_curve"
        if table_counts.get("execution_equity_curve")
        else "equity_curve"
    )
    if (
        curve_source in table_counts
        and len(payload.get("equity_series") or []) != table_counts[curve_source]
    ):
        raise ValueError(f"detail projection lost persisted rows: {curve_source}")
    if attribution_assets is not None:
        actual_assets = [
            str(row.get("asset")) for row in payload.get("asset_contribution_rows", [])
        ]
        if (
            len(actual_assets) != len(attribution_assets)
            or set(actual_assets) != attribution_assets
        ):
            raise ValueError("detail projection lost persisted asset attribution")
    rows = payload.get("holding_rows") or []
    groups: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        time = str(row.get("time") or row.get("Time") or "")
        if not time:
            raise ValueError("holdings chart source is missing event time")
        groups.setdefault(time, []).append(row)
    ordered = sorted(groups)
    largest_group = max((len(value) for value in groups.values()), default=1)
    max_groups = min(2000, 5000 // largest_group)
    if max_groups < 1 or (max_groups < 2 and len(ordered) > 1):
        raise ValueError("allocation chart exceeds asset-group response budget")
    if len(ordered) > max_groups:
        ordered = [
            ordered[round(i * (len(ordered) - 1) / (max_groups - 1))]
            for i in range(max_groups)
        ]
    sampled = [row for time in ordered for row in groups[time]]
    payload["allocation_timeline"] = {
        "rows": sampled,
        "source_row_count": len(rows),
        "sampled": len(sampled) != len(rows),
        "source_start": min(groups, default=None),
        "source_end": max(groups, default=None),
    }
    payload.setdefault("data_quality", {})["source_table_counts"] = table_counts
    payload["data_quality"]["trade_outcome_basis"] = (
        "portfolio_value_intervals"
        if any(
            row.get("side") == "portfolio_episode"
            for row in payload.get("trade_rows", [])
        )
        else "closed_asset_trades"
    )
    return payload
