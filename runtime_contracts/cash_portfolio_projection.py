"""Validate native plural cash projections; never produce financial values."""
from __future__ import annotations

import json
import math
from collections.abc import Mapping
from typing import Any


def exact_atom(value: Any, name: str) -> int:
    if not isinstance(value, str) or not value.removeprefix("-").isdigit() or str(int(value)) != value:
        raise ValueError(f"native portfolio {name} must be a canonical integer string")
    return int(value)


def validate_positions(positions: Any, *, signed: bool = False) -> dict[str, dict[str, Any]]:
    if not isinstance(positions, Mapping) or not positions:
        raise ValueError("native portfolio positions must be a nonempty instrument map")
    for symbol, position in positions.items():
        if not isinstance(symbol, str) or not symbol or not isinstance(position, Mapping):
            raise ValueError("native portfolio instrument identity differs")
        for name in ("quantity_atoms", "basis_atoms", "entry_fee_pool_atoms", "realized_pnl_atoms", "market_value_atoms", "unrealized_atoms", "receivable_atoms", "mark_price_atoms"):
            number = exact_atom(position.get(name), name)
            allowed_signed={"realized_pnl_atoms", "unrealized_atoms"} | ({"quantity_atoms","market_value_atoms","receivable_atoms"} if signed else set())
            if name not in allowed_signed and number < 0:
                raise ValueError("native portfolio position has negative atoms")
        if signed and position.get("position_scope")!="signed_netting":
            raise ValueError("stock margin native position scope differs")
        if not signed and position.get("position_scope") is not None:
            raise ValueError("old cash position cannot opt into signed scope")
        if not isinstance(position.get("source_row_id"), str) or not position["source_row_id"]:
            raise ValueError("native portfolio position source missing")
    return dict(positions)


def validate_portfolio_row(row: Mapping[str, Any], currency: str, *, signed: bool = False) -> dict[str, Any]:
    if row.get("account_scope") != "shared_candidate_wallet" or row.get("currency") != currency:
        raise ValueError("native portfolio row account/currency differs")
    for name in ("stable_mark_event_id", "source_row_id", "source_identity", "currency_source_identity", "price_basis", "corporate_action_status"):
        if not isinstance(row.get(name), str) or not row[name]:
            raise ValueError("native portfolio row source identity is missing")
    event = exact_atom(row.get("event_time_ns"), "event_time_ns")
    available = exact_atom(row.get("available_time_ns"), "available_time_ns")
    sequence = exact_atom(row.get("sequence_decimal"), "sequence_decimal")
    if event < 0 or available < event or sequence < 0 or row["price_basis"] != "raw_tradable":
        raise ValueError("native portfolio row source time/basis differs")
    positions = validate_positions(json.loads(str(row.get("positions_json") or "")),signed=signed)
    for name in ("mark_price_atoms", "position_quantity_atoms", "position_basis_atoms", "entry_fee_pool_atoms", "price_scale"):
        scalar = row.get(name)
        # pandas represents Arrow null string cells as float NaN.
        if scalar is not None and not (isinstance(scalar, float) and math.isnan(scalar)):
            raise ValueError("native portfolio row contains a single-instrument scalar")
    cash = exact_atom(row.get("cash_atoms"), "cash_atoms")
    nav = exact_atom(row.get("nav_atoms"), "nav_atoms")
    receivable = exact_atom(row.get("receivable_atoms"), "receivable_atoms")
    value = exact_atom(row.get("market_value_atoms"), "market_value_atoms")
    if cash < 0 or (receivable < 0 and not signed) or cash + value + receivable != nav:
        raise ValueError("native portfolio global accounting identity differs")
    if sum(exact_atom(position["market_value_atoms"], "market_value_atoms") for position in positions.values()) != value or sum(exact_atom(position["receivable_atoms"], "receivable_atoms") for position in positions.values()) != receivable:
        raise ValueError("native portfolio positions/global totals differ")
    return {**row, "positions": positions}
