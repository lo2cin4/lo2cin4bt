"""Retire certification tests for deleted Python provider execution routes."""

from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "tests" / "test_provider_certification.py"
RETIRED = {
    "test_provider_quality_gate_rejects_missing_duplicate_and_unordered_rows",
    "test_provider_quality_gate_rejects_null_values_with_ai_readable_payload",
    "test_yfinance_daily_quality_gate_rejects_missing_requested_edge_session",
    "test_ibkr_single_request_history_span_is_rejected_upfront",
    "test_broker_capability_is_fail_closed_before_optional_runtime",
    "test_broker_native_options_cannot_bypass_typed_capability",
    "test_xnys_bar_close_reconstructs_session_anchored_final_partial_hour",
    "test_xnys_normal_session_final_partial_90m_uses_session_open_anchor",
    "test_xnys_nonfinal_bar_close_rejects_misaligned_reconstruction",
    "test_broker_load_bundle_materializes_authoritative_timeline",
    "test_binance_direct_daily_preserves_utc_session_label",
    "test_binance_default_route_uses_market_data_only_endpoint",
    "test_coinbase_history_pagination_queries_every_300_bar_window",
    "test_coinbase_pagination_filters_provider_boundary_overlap",
    "test_binance_explicit_end_keeps_paging_after_short_batch",
    "test_binance_explicit_end_is_exclusive",
    "test_coinbase_duplicate_candles_fail_instead_of_being_deduplicated",
}


source = TARGET.read_text(encoding="utf-8")
lines = source.splitlines(keepends=True)
tree = ast.parse(source)
removals: list[tuple[int, int]] = []
for node in tree.body:
    if (
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name in RETIRED
    ):
        start = min([node.lineno, *(item.lineno for item in node.decorator_list)])
        removals.append((start - 1, node.end_lineno or node.lineno))
for start, end in sorted(removals, reverse=True):
    del lines[start:end]

lines.append(
    "\n\ndef test_retired_python_provider_execution_routes_remain_absent() -> None:\n"
    "    retired = {\n"
    "        '_validate_provider_capability',\n"
    "        '_validate_provider_frames',\n"
    "        '_event_session_lifecycle',\n"
    "        '_materialize_provider_time_domain',\n"
    "        '_download_binance_symbol',\n"
    "        '_download_coinbase_symbol',\n"
    "    }\n"
    "    assert retired.isdisjoint(vars(MultiAssetMarketDataLoader))\n"
)
TARGET.write_text("".join(lines), encoding="utf-8")
