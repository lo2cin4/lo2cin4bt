from __future__ import annotations

import ast
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
API_ROOT = REPO_ROOT / "app" / "api"
BUILDER_ROOT = API_ROOT / "payload_builders"


def test_payload_facade_is_small_and_uses_cohesive_builders() -> None:
    facade = API_ROOT / "payloads.py"
    assert len(facade.read_text(encoding="utf-8").splitlines()) <= 700
    for module_name in (
        "strategy_display.py",
        "tabular.py",
        "parameter_matrix.py",
        "wfa.py",
        "ai_readable.py",
        "payload_support.py",
    ):
        assert (BUILDER_ROOT / module_name).is_file(), module_name


def test_payload_builders_do_not_import_the_public_facade() -> None:
    violations: list[str] = []
    for path in BUILDER_ROOT.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8-sig"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "app.api.payloads":
                violations.append(path.name)
            elif isinstance(node, ast.Import) and any(
                alias.name == "app.api.payloads" for alias in node.names
            ):
                violations.append(path.name)
    assert violations == []
