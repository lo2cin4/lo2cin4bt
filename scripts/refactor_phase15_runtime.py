from __future__ import annotations

import ast
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ROOT = (REPO_ROOT / "app" / "runtime").resolve()
SOURCE_PATH = (RUNTIME_ROOT / "runtime.py").resolve()


def _class(tree: ast.Module, name: str) -> ast.ClassDef:
    return next(
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name == name
    )


def _start_line(node: ast.FunctionDef | ast.AsyncFunctionDef) -> int:
    decorated = [decorator.lineno for decorator in node.decorator_list]
    return min([node.lineno, *decorated])


def _method_text(lines: list[str], node: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    return "\n".join(lines[_start_line(node) - 1 : node.end_lineno])


def _group(name: str) -> str:
    lineage_exact = {
        "_build_dataloader_health",
        "_write_consumed_data_snapshot",
        "_empty_consumed_data_snapshot",
        "_registry_time_contract",
        "_hash_text",
        "_hash_payload",
        "_json_scalar",
        "_source_list_from_config",
        "_write_unknown_data_lineage_manifest",
    }
    artifact_exact = {
        "_prepare_managed_autorunner_outputs",
        "_prepare_managed_statanalyser_outputs",
        "_existing_paths",
        "_write_portfolio_matrix_summary",
        "_identity_for_config_data",
        "_normalize_managed_artifact_names",
        "_dedupe_target_path",
        "_write_run_snapshot",
        "_write_normalized_contract_snapshot",
        "_write_backtest_result_index",
        "_resolve_optional_config_path",
        "_snapshot_output_files",
        "_discover_new_artifacts",
        "_freeze_artifacts",
        "_select_primary_artifact",
    }
    detail_exact = {
        "_read_optional_parquet",
        "_candidate_rows",
        "_finite_series",
        "_json_records",
        "materialize_backtest_detail",
    }
    registry_exact = {
        "list_run_configs",
        "list_wfa_configs",
        "list_statanalyser_configs",
        "_list_configs",
        "_is_hidden_config_item",
        "_config_sort_date",
        "_base_registry",
        "_new_stage_status",
        "_mark_stage",
        "_fail_run",
        "_semantic_label_from_config",
        "_load_app_config_metadata",
        "_extract_symbol",
        "_hash_file",
        "_now_iso",
        "_new_run_id",
    }
    if "lineage" in name or name in lineage_exact:
        return "data_lineage"
    if "artifact" in name or name.startswith("_collect_") or name in artifact_exact:
        return "artifact_store"
    if (
        "detail" in name
        or "chart" in name
        or name.startswith("_portfolio_detail")
        or name in detail_exact
    ):
        return "detail_projection"
    if name in registry_exact:
        return "registry_state"
    return "run_orchestration"


def _mixin_source(class_name: str, methods: list[str]) -> str:
    body = "\n\n".join(methods)
    return (
        "from __future__ import annotations\n\n"
        "# These names are the neutral dependency surface shared by the extracted\n"
        "# runtime responsibilities. The public runtime facade is intentionally not\n"
        "# imported here.\n"
        "from .runtime_support import *  # noqa: F403\n\n"
        "# ruff: noqa: F405\n\n"
        f"class {class_name}:\n"
        f"{body}\n"
    )


def main() -> None:
    if SOURCE_PATH.parent != RUNTIME_ROOT or not SOURCE_PATH.is_file():
        raise SystemExit("refusing to rewrite outside app/runtime/runtime.py")
    source = SOURCE_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source)
    lines = source.splitlines()
    job_manager = _class(tree, "AppJobManager")
    runtime_service = _class(tree, "AppRuntimeService")
    methods = {
        node.name: node
        for node in runtime_service.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    if "__init__" not in methods or len(methods) < 100:
        raise SystemExit("unexpected AppRuntimeService structure")

    support_prefix = "\n".join(lines[: job_manager.lineno - 1]).rstrip()
    support_source = (
        support_prefix
        + "\n\n__all__ = [name for name in globals() if not name.startswith('__')]\n"
    )
    (RUNTIME_ROOT / "runtime_support.py").write_text(
        support_source, encoding="utf-8", newline="\n"
    )

    grouped: dict[str, list[str]] = {
        "data_lineage": [],
        "artifact_store": [],
        "detail_projection": [],
        "registry_state": [],
        "run_orchestration": [],
    }
    for name, node in methods.items():
        if name == "__init__":
            continue
        grouped[_group(name)].append(_method_text(lines, node))

    job_text = "\n".join(lines[job_manager.lineno - 1 : job_manager.end_lineno])
    module_classes = {
        "data_lineage": "_DataLineageMixin",
        "artifact_store": "_ArtifactStoreMixin",
        "detail_projection": "_DetailProjectionMixin",
        "registry_state": "_RegistryStateMixin",
        "run_orchestration": "_RunOrchestrationMixin",
    }
    for module_name, class_name in module_classes.items():
        module_source = _mixin_source(class_name, grouped[module_name])
        if module_name == "registry_state":
            insertion = module_source.index(f"class {class_name}:")
            module_source = (
                module_source[:insertion]
                + job_text
                + "\n\n\n"
                + module_source[insertion:]
            )
        (RUNTIME_ROOT / f"{module_name}.py").write_text(
            module_source, encoding="utf-8", newline="\n"
        )

    init_text = _method_text(lines, methods["__init__"])
    facade_source = f'''from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

from .artifact_store import _ArtifactStoreMixin
from .data_lineage import _DataLineageMixin
from .detail_projection import _DetailProjectionMixin
from .registry_state import AppJobManager, _RegistryStateMixin
from .run_orchestration import _RunOrchestrationMixin
from .runtime_support import (
    INCLUDED_STRATEGY_EXAMPLE_FILENAMES,
    _audit_reader_cls,
    _autorunner_backtest_runner_cls,
    _autorunner_config_loader_cls,
    _autorunner_config_validator_cls,
    _autorunner_data_loader_cls,
    _autorunner_metrics_runner_cls,
    _autorunner_statanalyser_runner_cls,
    _constituents_validator_api,
    ensure_workspace_structure,
)
from .registry import AppRegistry


class AppRuntimeService(
    _RunOrchestrationMixin,
    _DataLineageMixin,
    _ArtifactStoreMixin,
    _DetailProjectionMixin,
    _RegistryStateMixin,
):
    """Run managed app jobs and write registry/snapshot/manifests."""

{init_text}
'''
    SOURCE_PATH.write_text(facade_source, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
