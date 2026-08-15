from __future__ import annotations

import ast
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ROOT = REPO_ROOT / "app" / "runtime"


def test_runtime_facade_is_small_and_delegates_to_cohesive_internal_modules() -> None:
    facade = RUNTIME_ROOT / "runtime.py"
    source = facade.read_text(encoding="utf-8")
    assert len(source.splitlines()) <= 1_200
    for module_name in (
        "run_orchestration.py",
        "artifact_store.py",
        "data_lineage.py",
        "detail_projection.py",
        "registry_state.py",
        "runtime_support.py",
    ):
        assert (RUNTIME_ROOT / module_name).is_file(), module_name


def test_runtime_internal_modules_do_not_import_the_public_facade() -> None:
    violations: list[str] = []
    for path in RUNTIME_ROOT.glob("*.py"):
        if path.name in {"runtime.py", "__init__.py"}:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8-sig"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module in {
                "app.runtime.runtime",
                ".runtime",
            }:
                violations.append(path.name)
            elif isinstance(node, ast.Import):
                if any(alias.name == "app.runtime.runtime" for alias in node.names):
                    violations.append(path.name)
    assert violations == []
