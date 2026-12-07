from __future__ import annotations

import ast
import inspect
import json
from pathlib import Path
from typing import Any

from app.api.payloads import AppPayloadService
from app.runtime.runtime import AppJobManager, AppRuntimeService
from dataloader.market_data_loader import MultiAssetMarketDataLoader


REPO_ROOT = Path(__file__).resolve().parents[1]
BOUNDARY_CONTRACT = (
    REPO_ROOT / "docs" / "architecture" / "v2.3.0-core-module-boundaries.json"
)
RETIREMENT_AUDIT = (
    REPO_ROOT / "docs" / "architecture" / "v2.3.0-core-consumer-retirement-audit.json"
)


def _callable_shape(callable_obj: Any) -> list[dict[str, Any]]:
    shape: list[dict[str, Any]] = []
    for parameter in inspect.signature(callable_obj).parameters.values():
        default = None
        if parameter.default is not inspect.Parameter.empty:
            default = repr(parameter.default)
        shape.append(
            {
                "name": parameter.name,
                "kind": parameter.kind.name,
                "default": default,
            }
        )
    return shape


def _load_json(path: Path) -> dict[str, Any]:
    assert path.is_file(), f"missing Phase 14 authority: {path}"
    value = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(value, dict)
    return value


def test_phase14_public_python_facades_match_the_frozen_contract() -> None:
    contract = _load_json(BOUNDARY_CONTRACT)
    objects = {
        "app.runtime.runtime.AppJobManager": AppJobManager,
        "app.runtime.runtime.AppRuntimeService": AppRuntimeService,
        "app.api.payloads.AppPayloadService": AppPayloadService,
        "dataloader.market_data_loader.MultiAssetMarketDataLoader": (
            MultiAssetMarketDataLoader
        ),
    }

    observed: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for qualified_name, class_obj in objects.items():
        expected_methods = contract["python_facades"][qualified_name]
        observed[qualified_name] = {
            method_name: _callable_shape(
                class_obj
                if method_name == "__init__"
                else getattr(class_obj, method_name)
            )
            for method_name in expected_methods
        }

    assert observed == contract["python_facades"]


def test_phase14_rust_facade_and_behavior_gates_are_frozen() -> None:
    contract = _load_json(BOUNDARY_CONTRACT)
    lib_source = (REPO_ROOT / "rust" / "lo2cin4bt_core" / "src" / "lib.rs").read_text(
        encoding="utf-8"
    )
    for symbol in contract["rust_facades"]["lo2cin4bt_core.engine_runtime"]:
        assert symbol in lib_source
    for symbol in contract["rust_facades"]["lo2cin4bt_core.market_data_kernel"]:
        assert symbol in lib_source

    for relative_path in contract["behavior_gates"]:
        assert (REPO_ROOT / relative_path).is_file(), relative_path


def test_phase14_consumer_audit_has_an_evidence_backed_disposition() -> None:
    audit = _load_json(RETIREMENT_AUDIT)
    records = audit["records"]
    assert records
    assert {record["disposition"] for record in records} <= {"keep", "move", "delete"}
    for record in records:
        assert record["symbols"]
        assert record["consumer_evidence"]
        assert record["target_phase"] in {14, 15, 16, 17, 18, 19}
        assert record["reason"]

    by_id = {record["id"]: record for record in records}
    assert by_id["loader-public-load"]["disposition"] == "delete"
    assert by_id["loader-retired-provider-frame-dispatch"]["disposition"] == "delete"
    assert by_id["app-runtime-private-responsibilities"]["disposition"] == "move"
    assert by_id["app-payload-private-responsibilities"]["disposition"] == "move"
    assert (
        by_id["rust-engine-runtime-private-responsibilities"]["disposition"] == "move"
    )
    assert by_id["rust-market-kernel-private-responsibilities"]["disposition"] == "move"


def _python_package_edges() -> dict[str, set[str]]:
    package_roots = {
        path.name
        for path in REPO_ROOT.iterdir()
        if path.is_dir() and (path / "__init__.py").is_file()
    }
    edges = {package: set() for package in package_roots}
    for path in REPO_ROOT.rglob("*.py"):
        if any(
            part in {"tests", ".venv", "target", "node_modules"} for part in path.parts
        ):
            continue
        source = path.relative_to(REPO_ROOT).parts[0]
        if source not in package_roots:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8-sig"))
        # A module-level __main__ block is a separate CLI process entry.
        # All imports reachable when the package is imported remain edges.
        library_nodes = []
        for node in tree.body:
            if isinstance(node, ast.If) and ast.unparse(node.test) == "__name__ == '__main__'":
                library_nodes.extend(node.orelse)
            else:
                library_nodes.append(node)
        for statement in library_nodes:
            for node in ast.walk(statement):
                modules: list[str] = []
                if isinstance(node, ast.ImportFrom) and node.module:
                    modules = [node.module]
                elif isinstance(node, ast.Import):
                    modules = [alias.name for alias in node.names]
                for module in modules:
                    target = module.split(".", 1)[0]
                    if target in package_roots and target != source:
                        edges[source].add(target)
    return edges


def _strongly_connected_components(
    edges: dict[str, set[str]],
) -> list[tuple[str, ...]]:
    index = 0
    indices: dict[str, int] = {}
    lowlinks: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    cycles: list[tuple[str, ...]] = []

    def visit(node: str) -> None:
        nonlocal index
        indices[node] = index
        lowlinks[node] = index
        index += 1
        stack.append(node)
        on_stack.add(node)
        for target in edges[node]:
            if target not in indices:
                visit(target)
                lowlinks[node] = min(lowlinks[node], lowlinks[target])
            elif target in on_stack:
                lowlinks[node] = min(lowlinks[node], indices[target])
        if lowlinks[node] != indices[node]:
            return
        component: list[str] = []
        while True:
            target = stack.pop()
            on_stack.remove(target)
            component.append(target)
            if target == node:
                break
        if len(component) > 1:
            cycles.append(tuple(sorted(component)))

    for node in sorted(edges):
        if node not in indices:
            visit(node)
    return sorted(cycles)


def test_phase14_dependency_direction_and_cycle_gate() -> None:
    contract = _load_json(BOUNDARY_CONTRACT)
    violations: list[str] = []
    for rule in contract["forbidden_python_imports"]:
        root = REPO_ROOT / rule["root"]
        for path in root.rglob("*.py"):
            if path.name in set(rule.get("exclude_files", [])):
                continue
            source = path.read_text(encoding="utf-8-sig")
            if rule["module"] in source:
                violations.append(f"{path.relative_to(REPO_ROOT)} -> {rule['module']}")
    assert violations == []
    assert _strongly_connected_components(_python_package_edges()) == []
