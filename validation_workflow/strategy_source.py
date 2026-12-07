"""Resolve references rooted in the authoritative built-in WFA catalog."""
from pathlib import Path

from runtime_contracts.builtin_configs import builtin_configs

REPO_ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = Path("backtester/contracts/strategy/examples")


def resolve_wfa_wrapper_path(raw_path: str | Path, *, repo_root: Path | None = None) -> Path:
    """Resolve relative WFA paths against the explicit or installed project root."""
    path = Path(raw_path)
    if path.is_absolute():
        return path.resolve()
    if path.anchor:
        raise ValueError("WFA wrapper path must be absolute or repo-relative")
    root = REPO_ROOT if repo_root is None else resolve_wfa_wrapper_path(repo_root)
    return (root / path).resolve()


def builtin_strategy_source(config_file: Path, reference: str) -> Path | None:
    wrapper = config_file.resolve()
    if len(wrapper.parents) < 5:
        return None
    product = wrapper.parents[4]
    if builtin_configs(product, "wfa").get(wrapper.name) != wrapper:
        return None
    relative = Path(reference.replace("\\", "/"))
    parts = relative.parts
    ordinary = builtin_configs(product, "autorunner")
    if len(parts) == 3 and parts[:2] == ("workspace", "runs"):
        source = ordinary.get(parts[2])
    elif relative.parent == EXAMPLES:
        source = ordinary.get(relative.name)
    elif relative.parent == EXAMPLES / "wfa-support":
        candidate = product / relative
        source = candidate if candidate.is_file() and candidate.resolve() == candidate else None
    else:
        source = None
    if source is None:
        raise ValueError("Builtin WFA references a non-authoritative strategy")
    return source


def resolve_wfa_strategy_source(
    config_file: Path, reference: str, *, repo_root: Path | None = None,
) -> Path:
    """Resolve the same source for admission, loading, and immutable snapshots."""
    from errno import ENOENT
    from backtester.StrategyRunConfig_backtester import validate_repo_relative_json_path

    reference = validate_repo_relative_json_path(reference, field_name="strategy_run_path")
    authoritative = builtin_strategy_source(config_file, reference)
    if authoritative is not None:
        return authoritative
    relative = Path(reference.replace("\\", "/"))
    root = REPO_ROOT if repo_root is None else repo_root
    parent = config_file.resolve().parent if len(relative.parts) == 1 else root
    candidate = parent / relative
    if candidate.is_file():
        return candidate.resolve()
    raise FileNotFoundError(ENOENT, "Referenced strategy_run does not exist", reference)
