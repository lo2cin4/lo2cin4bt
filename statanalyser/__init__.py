"""Statanalyser package.

Package-level re-exports have been retired. Import concrete modules directly.
"""

from importlib.util import find_spec

__all__: list[str] = []


def require_statanalyser_dependencies() -> None:
    missing = [name for name in ("plotly", "scipy", "statsmodels") if find_spec(name) is None]
    if missing:
        raise RuntimeError(
            f"StatAnalyser requires the optional statanalyser extra (missing: {', '.join(missing)}). "
            "Install it with: uv sync --locked --extra statanalyser"
        )
