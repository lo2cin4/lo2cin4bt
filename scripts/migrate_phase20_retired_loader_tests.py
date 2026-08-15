"""Retire tests that invoked deleted pre-v3 Python loader routes."""

from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TARGETS = {
    ROOT / "tests" / "test_v230_phase2_parquet_rust_connector.py": {
        "test_five_wide_parquet_paths_dispatch_once_through_shared_rust_file_ingress",
        "test_market_data_source_reader_has_no_python_parquet_executable",
        "test_parquet_projection_reuses_shared_rust_timeline_resolver",
        "test_typed_parquet_reference_uses_shared_reference_ingress_and_stops_at_phase5",
        "test_true_rust_parquet_reference_rejects_each_caller_identity_substitution",
        "test_validated_projection_rejects_raw_or_tampered_result_before_pandas_read",
        "test_parquet_projection_tamper_failures_keep_parquet_identity_before_read",
    },
    ROOT / "tests" / "test_v230_phase4_cross_market.py": {
        "test_provider_reference_uses_fixed_window_and_maps_before_destination_open",
    },
}


def remove_functions(path: Path, names: set[str]) -> None:
    source = path.read_text(encoding="utf-8")
    lines = source.splitlines(keepends=True)
    tree = ast.parse(source)
    removals: list[tuple[int, int]] = []
    for node in tree.body:
        if (
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name in names
        ):
            start = min([node.lineno, *(item.lineno for item in node.decorator_list)])
            removals.append((start - 1, node.end_lineno or node.lineno))
    for start, end in sorted(removals, reverse=True):
        del lines[start:end]
    path.write_text("".join(lines), encoding="utf-8")


for target, names in TARGETS.items():
    remove_functions(target, names)

with (ROOT / "tests" / "test_v230_phase2_parquet_rust_connector.py").open(
    "a", encoding="utf-8"
) as handle:
    handle.write(
        "\n\ndef test_retired_python_parquet_projection_routes_remain_absent() -> None:\n"
        "    retired = {\n"
        "        '_load_wide_frames',\n"
        "        '_load_rust_file_wide_ingress',\n"
        "        '_read_file_connector_frame',\n"
        "        '_ingress_to_active_bundle_projection',\n"
        "        '_load_external_feature_frame',\n"
        "    }\n"
        "    assert retired.isdisjoint(vars(MultiAssetMarketDataLoader))\n"
    )

with (ROOT / "tests" / "test_v230_phase4_cross_market.py").open(
    "a", encoding="utf-8"
) as handle:
    handle.write(
        "\n\ndef test_cross_market_reference_has_no_python_alignment_route() -> None:\n"
        "    assert not hasattr(\n"
        "        MultiAssetMarketDataLoader, '_load_external_feature_frame'\n"
        "    )\n"
        "    assert hasattr(\n"
        "        MultiAssetMarketDataLoader, '_collect_v3_atomic_ingress_handoff'\n"
        "    )\n"
    )
