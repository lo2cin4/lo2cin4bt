"""Remove unreachable loader methods after the v3 single-route cutover.

This is a one-shot, syntax-aware migration helper.  It deliberately keeps only
methods reachable from ``load_bundle`` after the execution-only path was moved
to the same atomic ingress handoff used by reference data.
"""

from __future__ import annotations

import ast
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TARGETS = (
    "bundle_loader.py",
    "ingress_descriptors.py",
    "provider_ingress.py",
    "execution_ingress.py",
    "reference_ingress.py",
)
KEEP = {
    "_cleanup_v3_ingress_roots",
    "_collect_v3_atomic_ingress_handoff",
    "_collect_v3_file_execution_descriptor",
    "_collect_v3_file_reference_descriptor",
    "_collect_v3_provider_descriptor",
    "_connector_window",
    "_file_execution_window",
    "_issue_v3_ingress_capability",
    "_materialize_v3_session_metadata",
    "_provider_reference_request",
    "_provider_reference_transport_availability",
    "_python_provider_ingress_request",
    "_reserve_v3_descriptor_metadata",
    "_result_descriptor",
    "_result_time_window",
    "_validate_issued_artifact_capability",
    "load_bundle",
}


def retire(path: Path) -> None:
    source = path.read_text(encoding="utf-8")
    lines = source.splitlines(keepends=True)
    tree = ast.parse(source)
    removals: list[tuple[int, int]] = []
    for class_node in (node for node in tree.body if isinstance(node, ast.ClassDef)):
        for node in class_node.body:
            if (
                isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name not in KEEP
            ):
                start = min(
                    [node.lineno, *(item.lineno for item in node.decorator_list)]
                )
                removals.append((start - 1, node.end_lineno or node.lineno))
    for start, end in sorted(removals, reverse=True):
        del lines[start:end]
    path.write_text("".join(lines), encoding="utf-8")


for filename in TARGETS:
    retire(ROOT / "dataloader" / filename)

# The public module is a facade, not a second copy of the support functions.
facade = ROOT / "dataloader" / "market_data_loader.py"
source = facade.read_text(encoding="utf-8")
marker = "\n\ndef _validate_external_feature_contracts("
prefix, separator, _ = source.partition(marker)
if separator:
    facade.write_text(prefix.rstrip() + "\n", encoding="utf-8")
