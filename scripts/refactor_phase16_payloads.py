from __future__ import annotations

import ast
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
API_ROOT = (REPO_ROOT / "app" / "api").resolve()
BUILDER_ROOT = (API_ROOT / "payload_builders").resolve()
SOURCE_PATH = (API_ROOT / "payloads.py").resolve()


def _start_line(node: ast.FunctionDef | ast.AsyncFunctionDef) -> int:
    return min([node.lineno, *(item.lineno for item in node.decorator_list)])


def _method_text(lines: list[str], node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    return "\n".join(lines[_start_line(node) - 1 : node.end_lineno])


def _group(name: str) -> str:
    parameter_tokens = (
        "parameter",
        "matrix",
        "portfolio",
        "allocation",
        "rebalance",
        "category_map",
        "param_axes",
        "event_phase",
        "event_local_time",
        "event_timestamp",
        "truth_source",
        "trade_style",
    )
    strategy_tokens = (
        "label",
        "render_",
        "strategy_summary",
        "strategy_rule",
        "semantic_combo",
        "workflow_id",
        "mode_registry",
        "normalized_strategy",
        "position_side",
    )
    ai_tokens = (
        "ai_",
        "artifact_profile",
        "profile_",
        "numeric_field",
        "json_payload_index",
        "materialize_chart_storage",
        "pcp_dimensions",
    )
    if "wfa" in name or name in {"_deep_merge", "_load_future_live_search_config"}:
        return "wfa"
    if any(token in name for token in ai_tokens):
        return "ai_readable"
    if any(token in name for token in parameter_tokens):
        return "parameter_matrix"
    if any(token in name for token in strategy_tokens):
        return "strategy_display"
    return "tabular"


def main() -> None:
    if SOURCE_PATH.parent != API_ROOT or not SOURCE_PATH.is_file():
        raise SystemExit("refusing to rewrite outside app/api/payloads.py")
    source = SOURCE_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    lines = source.splitlines()
    service = next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == "AppPayloadService"
    )
    methods = {
        node.name: node
        for node in service.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    if len(methods) < 100:
        raise SystemExit("unexpected AppPayloadService structure")
    retained = ("__init__", "heatmap_builder", "robust_selector", "ensure_run_payloads")

    BUILDER_ROOT.mkdir(parents=False, exist_ok=False)
    (BUILDER_ROOT / "__init__.py").write_text(
        '"""Cohesive internal builders behind AppPayloadService."""\n',
        encoding="utf-8",
        newline="\n",
    )
    support_prefix = "\n".join(lines[: service.lineno - 1]).rstrip()
    (BUILDER_ROOT / "payload_support.py").write_text(
        support_prefix
        + "\n\n__all__ = [name for name in globals() if not name.startswith('__')]\n",
        encoding="utf-8",
        newline="\n",
    )

    grouped = {
        "strategy_display": [],
        "tabular": [],
        "parameter_matrix": [],
        "wfa": [],
        "ai_readable": [],
    }
    for name, node in methods.items():
        if name in retained:
            continue
        grouped[_group(name)].append(_method_text(lines, node))

    classes = {
        "strategy_display": "_StrategyDisplayMixin",
        "tabular": "_TabularMixin",
        "parameter_matrix": "_ParameterMatrixMixin",
        "wfa": "_WfaPayloadMixin",
        "ai_readable": "_AiReadableMixin",
    }
    import_prefix = support_prefix.split("CATEGORY_MAP", 1)[0].rstrip()
    shared_import = """from .payload_support import (
    AI_READABLE_OUTPUT_SCHEMA_VERSION,
    AI_REVIEW_ARTIFACT_PROFILE_LIMIT_PER_TYPE,
    AI_REVIEW_LIST_SAMPLE_LIMIT,
    AI_REVIEW_NUMERIC_FIELD_LIMIT,
    BACKTEST_DETAIL_SCHEMA_VERSION,
    CATEGORY_MAP,
    METRIC_KEY_MAP,
    METRICS_OVERVIEW_MAX_POINTS,
    PARAMETER_HEATMAP_SCHEMA_VERSION,
    WFA_DASHBOARD_SCHEMA_VERSION,
)"""
    for module_name, class_name in classes.items():
        body = "\n\n".join(grouped[module_name])
        module_source = (
            import_prefix
            + "\n"
            + shared_import
            + "\n\n# Mixin attributes are supplied by AppPayloadService composition.\n"
            + '# mypy: disable-error-code="attr-defined"\n\n'
            + f"class {class_name}:\n{body}\n"
        )
        module_source = module_source.replace(
            "AppPayloadService._as_float", "_TabularMixin._as_float"
        ).replace("AppPayloadService._deep_merge", "_WfaPayloadMixin._deep_merge")
        if module_name != "tabular" and "_TabularMixin." in module_source:
            module_source = module_source.replace(
                shared_import,
                shared_import + "\nfrom .tabular import _TabularMixin",
            )
        if module_name != "wfa" and "_WfaPayloadMixin." in module_source:
            module_source = module_source.replace(
                shared_import,
                shared_import + "\nfrom .wfa import _WfaPayloadMixin",
            )
        (BUILDER_ROOT / f"{module_name}.py").write_text(
            module_source, encoding="utf-8", newline="\n"
        )

    retained_text = "\n\n".join(_method_text(lines, methods[name]) for name in retained)
    facade_source = f"""from __future__ import annotations

from pathlib import Path

from app.runtime.registry import AppRegistry

from .payload_builders.ai_readable import _AiReadableMixin
from .payload_builders.parameter_matrix import _ParameterMatrixMixin
from .payload_builders.payload_support import *  # noqa: F403
from .payload_builders.strategy_display import _StrategyDisplayMixin
from .payload_builders.tabular import _TabularMixin
from .payload_builders.wfa import _WfaPayloadMixin

# ruff: noqa: F405

class AppPayloadService(
    _ParameterMatrixMixin,
    _WfaPayloadMixin,
    _AiReadableMixin,
    _StrategyDisplayMixin,
    _TabularMixin,
):
{retained_text}
"""
    SOURCE_PATH.write_text(facade_source, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
