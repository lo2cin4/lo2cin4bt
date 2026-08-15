"""Retire tests whose only subject was the removed frame-returning loader route.

The replacement acceptance lives in the atomic-ingress, connector, replay and
Phase 17 boundary suites.  This migration removes only top-level ``test_*``
functions that directly or transitively call a retired loader symbol.
"""

from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TARGETS = (
    "test_canonical_pipeline_golden.py",
    "test_dataloader_market_data_loader.py",
    "test_v230_phase2_csv_rust_connector.py",
    "test_v230_phase2_provider_authority.py",
    "test_v230_phase2_provider_dispatch_activation.py",
    "test_v230_phase2_volume_float64_golden.py",
)
RETIRED = {
    "load",
    "_download_yfinance",
    "_download_binance",
    "_download_binance_symbol",
    "_download_coinbase",
    "_download_coinbase_symbol",
    "_download_futu",
    "_download_ibkr",
    "_download_yfinance_symbols_individually",
    "_load_arrow_provider_connector",
    "_load_native_rust_provider_connector",
    "_load_python_sealed_provider_connector",
    "_load_target_file_connector",
    "_load_wide_frames",
    "_load_csv_wide_ingress",
    "_load_rust_file_wide_ingress",
    "_ingress_to_active_bundle_projection",
    "_project_sealed_provider_artifact",
    "_validate_provider_frames",
    "_validate_provider_bar_continuity",
    "_validate_requested_history",
    "_materialize_provider_time_domain",
    "_read_wide_market_frame",
    "_with_external_features",
    "_load_external_feature_frame",
    "_load_provider_reference_feature",
    "_project_reference_feature_artifact",
    "_read_tabular_frame",
    "_read_file_connector_frame",
    "_resolve_column",
}


def migrate(path: Path) -> None:
    source = path.read_text(encoding="utf-8")
    lines = source.splitlines(keepends=True)
    tree = ast.parse(source)
    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    calls: dict[str, set[str]] = {}
    retired: set[str] = set()
    for name, node in functions.items():
        calls[name] = {
            child.func.id
            for child in ast.walk(node)
            if isinstance(child, ast.Call)
            and isinstance(child.func, ast.Name)
            and child.func.id in functions
        }
        attrs = {
            child.attr for child in ast.walk(node) if isinstance(child, ast.Attribute)
        }
        strings = {
            child.value
            for child in ast.walk(node)
            if isinstance(child, ast.Constant) and isinstance(child.value, str)
        }
        if attrs & RETIRED or any(
            any(symbol in value for symbol in RETIRED) for value in strings
        ):
            retired.add(name)
    changed = True
    while changed:
        changed = False
        for name, dependencies in calls.items():
            if name not in retired and dependencies & retired:
                retired.add(name)
                changed = True
    removals: list[tuple[int, int]] = []
    for name in sorted(retired):
        if not name.startswith("test_"):
            continue
        node = functions[name]
        start = min([node.lineno, *(item.lineno for item in node.decorator_list)])
        removals.append((start - 1, node.end_lineno or node.lineno))
    for start, end in sorted(removals, reverse=True):
        del lines[start:end]
    path.write_text("".join(lines), encoding="utf-8")


for filename in TARGETS:
    migrate(ROOT / "tests" / filename)
