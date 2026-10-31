from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path


RUNTIME_ENVIRONMENT_ERROR_CODE = "runtime_environment_invalid"

REQUIRED_RUNTIME_MODULES = {
    "fastapi": "fastapi",
    "exchange-calendars": "exchange_calendars",
    "numpy": "numpy",
    "orjson": "orjson",
    "pandas": "pandas",
    "plotly": "plotly",
    "pyarrow": "pyarrow",
    "rich": "rich",
    "scikit-learn": "sklearn",
    "uvicorn": "uvicorn",
    "yfinance": "yfinance",
}


class RuntimeEnvironmentError(RuntimeError):
    """Raised before app startup when the locked project environment is absent."""


def configure_app_cargo_target(root: Path) -> None:
    """Match the launcher cache while respecting an explicit Cargo target."""
    if not os.environ.get("CARGO_TARGET_DIR", "").strip():
        os.environ["CARGO_TARGET_DIR"] = str(root.resolve().parent / ".cache" / "rust-target")


def _normalized_path(path: Path) -> str:
    return os.path.normcase(str(path.resolve()))


def runtime_environment_issues(
    root: Path,
    *,
    prefix: Path | None = None,
) -> tuple[str, ...]:
    project_root = root.resolve()
    expected_prefix = project_root / ".venv"
    active_prefix = Path(prefix) if prefix is not None else Path(sys.prefix)
    issues: list[str] = []

    if _normalized_path(active_prefix) != _normalized_path(expected_prefix):
        issues.append(
            "active Python environment does not match the project environment "
            f"(active={active_prefix.resolve()}, expected={expected_prefix.resolve()})"
        )

    missing_packages = [
        distribution_name
        for distribution_name, module_name in REQUIRED_RUNTIME_MODULES.items()
        if importlib.util.find_spec(module_name) is None
    ]
    if missing_packages:
        issues.append(
            "missing required Python package(s): " + ", ".join(missing_packages)
        )

    return tuple(issues)


def assert_runtime_environment(
    root: Path,
    *,
    prefix: Path | None = None,
) -> None:
    issues = runtime_environment_issues(root, prefix=prefix)
    if not issues:
        return

    detail = "\n".join(f"- {issue}" for issue in issues)
    raise RuntimeEnvironmentError(
        f"{RUNTIME_ENVIRONMENT_ERROR_CODE}: lo2cin4bt must run from its locked "
        "project environment.\n"
        f"{detail}\n"
        "Start with: uv run --locked --exact python main.py"
    )
