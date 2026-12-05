"""Canonical Run Center examples shared by catalog and execution admission."""
from pathlib import Path

from app.runtime.runtime_support import INCLUDED_STRATEGY_EXAMPLE_FILENAMES


def builtin_configs(product_root: Path, module: str) -> dict[str, Path]:
    root = product_root / "backtester" / "contracts" / "strategy" / "examples"
    if module == "autorunner":
        examples = (root / name for name in sorted(INCLUDED_STRATEGY_EXAMPLE_FILENAMES))
    elif module == "wfa":
        examples = sorted(root.glob("wfa-run-*.json"))
    else:
        return {}
    return {
        path.name: path for path in examples
        if path.is_file() and path.resolve() == path
    }
