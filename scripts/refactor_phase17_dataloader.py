from __future__ import annotations

import ast
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
LOADER_ROOT = (REPO_ROOT / "dataloader").resolve()
SOURCE_PATH = (LOADER_ROOT / "market_data_loader.py").resolve()


def _start_line(node: ast.FunctionDef | ast.AsyncFunctionDef) -> int:
    return min([node.lineno, *(item.lineno for item in node.decorator_list)])


def _method_text(lines: list[str], node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    return "\n".join(lines[_start_line(node) - 1 : node.end_lineno])


def _group(name: str) -> str:
    descriptor = {
        "_issue_v3_ingress_capability",
        "_cleanup_v3_ingress_roots",
        "_validate_issued_artifact_capability",
        "_result_descriptor",
        "_materialize_v3_session_metadata",
        "_result_time_window",
        "_reserve_v3_descriptor_metadata",
    }
    reference_tokens = ("reference", "external_feature", "tabular")
    provider_tokens = (
        "provider",
        "connector",
        "_native_interval",
        "_download_",
        "_normalize_yfinance",
        "_coinbase_granularity",
        "_timestamp_convention",
    )
    execution_tokens = (
        "execution",
        "time_domain",
        "session",
        "bar_duration",
        "benchmark",
        "_load_wide",
        "_load_csv",
        "_load_rust_file",
        "_ingress_to_active_bundle_projection",
        "_read_wide_market_frame",
    )
    if name in descriptor:
        return "ingress_descriptors"
    if any(token in name for token in reference_tokens):
        return "reference_ingress"
    if any(token in name for token in provider_tokens):
        return "provider_ingress"
    if any(token in name for token in execution_tokens):
        return "execution_ingress"
    return "bundle_loader"


def main() -> None:
    if SOURCE_PATH.parent != LOADER_ROOT or not SOURCE_PATH.is_file():
        raise SystemExit("refusing to rewrite outside dataloader/market_data_loader.py")
    source = SOURCE_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    lines = source.splitlines()
    service = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "MultiAssetMarketDataLoader"
    )
    methods = {
        node.name: node
        for node in service.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    if len(methods) < 60:
        raise SystemExit("unexpected MultiAssetMarketDataLoader structure")

    support_prefix = "\n".join(lines[: service.lineno - 1]).rstrip()
    support_suffix = "\n".join(lines[service.end_lineno :]).strip()
    (LOADER_ROOT / "market_data_loader_support.py").write_text(
        support_prefix
        + "\n\n"
        + support_suffix
        + "\n\n__all__ = [name for name in globals() if not name.startswith('__')]\n",
        encoding="utf-8",
        newline="\n",
    )
    imports = support_prefix.split("_PROVIDER_ALIASES", 1)[0].rstrip()
    shared_import = "from .market_data_loader_support import *  # noqa: F403"

    grouped = {
        "ingress_descriptors": [],
        "provider_ingress": [],
        "execution_ingress": [],
        "reference_ingress": [],
        "bundle_loader": [],
    }
    for name, node in methods.items():
        if name == "__init__":
            continue
        grouped[_group(name)].append(_method_text(lines, node))

    classes = {
        "ingress_descriptors": "_IngressDescriptorMixin",
        "provider_ingress": "_ProviderIngressMixin",
        "execution_ingress": "_ExecutionIngressMixin",
        "reference_ingress": "_ReferenceIngressMixin",
        "bundle_loader": "_BundleLoaderMixin",
    }
    for module_name, class_name in classes.items():
        body = "\n\n".join(grouped[module_name])
        module_source = (
            imports
            + "\n"
            + shared_import
            + "\n\n# ruff: noqa: F405\n"
            + "# Mixin attributes are supplied by MultiAssetMarketDataLoader.\n"
            + '# mypy: disable-error-code="attr-defined"\n\n'
            + f"class {class_name}:\n{body}\n"
        )
        (LOADER_ROOT / f"{module_name}.py").write_text(
            module_source, encoding="utf-8", newline="\n"
        )

    init_text = _method_text(lines, methods["__init__"])
    public_functions = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            public_functions.append("\n".join(lines[node.lineno - 1 : node.end_lineno]))
    facade_source = f'''"""Public facade for the one MarketDataBundle v3 loading route."""

from __future__ import annotations

from .bundle_loader import _BundleLoaderMixin
from .execution_ingress import _ExecutionIngressMixin
from .ingress_descriptors import _IngressDescriptorMixin
from .market_data_loader_support import *  # noqa: F403
from .provider_ingress import _ProviderIngressMixin
from .reference_ingress import _ReferenceIngressMixin

# ruff: noqa: F405

class MultiAssetMarketDataLoader(
    _BundleLoaderMixin,
    _IngressDescriptorMixin,
    _ProviderIngressMixin,
    _ExecutionIngressMixin,
    _ReferenceIngressMixin,
):
{init_text}


{chr(10).join(public_functions)}
'''
    SOURCE_PATH.write_text(facade_source, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
