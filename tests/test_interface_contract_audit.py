import ast
import json
import re
from pathlib import Path

from backtester.EngineRequest_backtester import build_engine_request
from backtester.StrategyRunConfig_backtester import (
    normalize_strategy_run_config,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
PYTHON_INTERFACE_ROOTS = (
    "app",
    "backtester",
    "dataloader",
    "metricstracker",
    "validation_workflow",
)


def _normalized_route(prefix: str, route: str) -> str:
    joined = f"{prefix.rstrip('/')}/{route.lstrip('/')}"
    if route == "":
        joined = prefix
    return re.sub(r"\{[^}]+\}", "{}", joined)


def _literal_route_paths(tree: ast.AST, receiver: str) -> set[str]:
    return {
        decorator.args[0].value
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        for decorator in node.decorator_list
        if isinstance(decorator, ast.Call)
        and isinstance(decorator.func, ast.Attribute)
        and isinstance(decorator.func.value, ast.Name)
        and decorator.func.value.id == receiver
        and decorator.func.attr in {"get", "post", "put", "delete"}
        and decorator.args
        and isinstance(decorator.args[0], ast.Constant)
        and isinstance(decorator.args[0].value, str)
    }


def _mounted_backend_routes() -> set[str]:
    """Collect direct app routes and routes from factories mounted by app.py."""

    api_root = REPO_ROOT / "app" / "api"
    app_source = (api_root / "app.py").read_text(encoding="utf-8")
    tree = ast.parse(app_source)
    routes = {_normalized_route("", route) for route in _literal_route_paths(tree, "app")}
    imported_factories: dict[str, str] = {}
    for node in tree.body:
        if not isinstance(node, ast.ImportFrom) or not node.module:
            continue
        for alias in node.names:
            imported_factories[alias.asname or alias.name] = node.module
    mounted_factories = {
        node.args[0].func.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "include_router"
        and node.args
        and isinstance(node.args[0], ast.Call)
        and isinstance(node.args[0].func, ast.Name)
    }
    for factory in mounted_factories:
        module = imported_factories.get(factory)
        if not module:
            continue
        module_path = api_root / f"{module.rsplit('.', 1)[-1]}.py"
        source = module_path.read_text(encoding="utf-8")
        prefix_match = re.search(
            r'APIRouter\(\s*prefix="([^"]*)"',
            source,
        )
        prefix = prefix_match.group(1) if prefix_match else ""
        routes.update(
            _normalized_route(prefix, route)
            for route in _literal_route_paths(ast.parse(source), "router")
        )
    return routes


def test_interface_classes_do_not_call_undefined_self_methods() -> None:
    missing: list[str] = []
    parsed: dict[Path, ast.Module] = {}
    class_catalog: dict[str, ast.ClassDef] = {}
    for relative_root in PYTHON_INTERFACE_ROOTS:
        for path in (REPO_ROOT / relative_root).rglob("*.py"):
            tree = ast.parse(path.read_text(encoding="utf-8-sig"))
            parsed[path] = tree
            for node in ast.walk(tree):
                if isinstance(node, ast.ClassDef):
                    class_catalog[node.name] = node

    direct_catalog = {
        name: {
            node.name
            for node in class_node.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }
        for name, class_node in class_catalog.items()
    }
    mixin_composition_methods = set().union(
        *(
            methods
            for name, methods in direct_catalog.items()
            if name.startswith("_") and name.endswith("Mixin")
        )
    )

    def inherited_methods(name: str, seen: set[str] | None = None) -> set[str]:
        visited = set(seen or ())
        if name in visited or name not in class_catalog:
            return set()
        visited.add(name)
        class_node = class_catalog[name]
        methods = set(direct_catalog[name])
        if name.startswith("_") and name.endswith("Mixin"):
            methods.update(mixin_composition_methods)
        for base in class_node.bases:
            if isinstance(base, ast.Name):
                methods.update(inherited_methods(base.id, visited))
        return methods

    for relative_root in PYTHON_INTERFACE_ROOTS:
        for path in (REPO_ROOT / relative_root).rglob("*.py"):
            tree = parsed[path]
            class_nodes = {
                node.name: node
                for node in ast.walk(tree)
                if isinstance(node, ast.ClassDef)
            }
            for class_node in class_nodes.values():
                methods = inherited_methods(class_node.name)
                assigned: set[str] = set()
                for node in ast.walk(class_node):
                    if isinstance(node, ast.Assign):
                        targets = node.targets
                    elif isinstance(node, ast.AnnAssign):
                        targets = [node.target]
                    else:
                        continue
                    for target in targets:
                        if (
                            isinstance(target, ast.Attribute)
                            and isinstance(target.value, ast.Name)
                            and target.value.id == "self"
                        ):
                            assigned.add(target.attr)
                calls = {
                    node.func.attr
                    for node in ast.walk(class_node)
                    if isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "self"
                }
                for name in sorted(calls - methods - assigned):
                    missing.append(
                        f"{path.relative_to(REPO_ROOT)}:{class_node.name}.{name}"
                    )

    assert missing == []


def test_every_run_center_strategy_config_compiles_to_engine_request() -> None:
    from runtime_contracts.builtin_configs import (
        INCLUDED_STRATEGY_EXAMPLE_FILENAMES,
        builtin_configs,
    )

    configs = builtin_configs(REPO_ROOT, "autorunner")
    assert configs.keys() == INCLUDED_STRATEGY_EXAMPLE_FILENAMES
    for path in configs.values():
        raw = json.loads(path.read_text(encoding="utf-8-sig"))
        normalized = normalize_strategy_run_config(raw, source_path=path)
        request = build_engine_request(normalized)
        assert request["schema_version"] == "engine_request.v2", path.name
        assert request["outputs"]["result_contract"] == (
            "canonical_result_bundle.v1"
        ), path.name


def test_frontend_api_paths_have_backend_routes() -> None:
    frontend = (REPO_ROOT / "plotter" / "web" / "src" / "api.ts").read_text(
        encoding="utf-8"
    )
    backend_routes = _mounted_backend_routes()
    api_methods = frontend.split("export const api = {", 1)[1]
    frontend_paths = set(
        re.findall(r"(?:getJson|postJson|requestJson)<[^>]+>\(`([^`]+)`", frontend)
    )
    frontend_paths.update(
        re.findall(r"(?:getJson|postJson|requestJson)<[^>]+>\('([^']+)'", frontend)
    )
    constants = dict(re.findall(r"^const (\w+) = '(/[^']*)'$", frontend, re.MULTILINE))
    frontend_paths.update(
        constants[name] for name in re.findall(
            r"(?:getJson|postJson|requestJson)<[^>]+>\(\s*(\w+)(?=[,)])", api_methods
        )
    )
    frontend_paths.add("/backtests/${runId}/${backtestId}/export.csv")

    missing = []
    for path in sorted(frontend_paths):
        path_without_query = path.split("?", 1)[0]
        resolved = re.sub(
            r"\$\{([^}]+)\}", lambda match: constants.get(match[1], "{}"), path_without_query
        )
        assert resolved.startswith("/"), f"unresolved route prefix: {path}"
        normalized = constants["API_BASE"] + resolved
        if normalized not in backend_routes:
            missing.append(normalized)
    assert missing == []


def test_frontend_requested_artifacts_are_never_silently_substituted() -> None:
    pages_root = REPO_ROOT / "plotter" / "web" / "src" / "pages"
    page_sources = {
        name: (pages_root / name).read_text(encoding="utf-8")
        for name in (
            "BacktestsPage.tsx",
            "MetricsOverviewPage.tsx",
            "ParameterMatrixPage.tsx",
            "WFAPage.tsx",
        )
    }

    for source in page_sources.values():
        assert "(!hasResolvedRun &&" not in source

    assert "fallbackRunId" not in page_sources["MetricsOverviewPage.tsx"]
    assert "fallbackRunId" not in page_sources["WFAPage.tsx"]
    backtests = page_sources["BacktestsPage.tsx"]
    assert "const runId = requestedRunId" in backtests
    assert "const backtestId = searchBacktestId" in backtests
    assert "if (!backtestId) return <MissingState" in backtests
    overview = page_sources["MetricsOverviewPage.tsx"]
    assert "const runId = search.runId || ''" in overview
    assert "selectedDetail.data?.run_id === runId && selectedDetail.data?.backtest_id === item.backtest_id" in overview
    matrix = page_sources["ParameterMatrixPage.tsx"]
    assert "const runId = requestedRunId" in matrix
    assert "if (query.error || fullQuery.error || !identitiesMatch)" in matrix
    wfa = page_sources["WFAPage.tsx"]
    assert "const runId = search.runId || ''" in wfa
    assert "if (query.error || !query.data)" in wfa


def test_payload_contract_docs_name_the_generated_parameter_payload() -> None:
    canonical_map = (
        REPO_ROOT / "skills" / "lo2cin4bt" / "references" / "payload-contract-map.md"
    )
    text = canonical_map.read_text(encoding="utf-8")
    assert "parameter_heatmap_payload.json" in text
    assert "parameter_matrix_payload.json" not in text

    for skill_name in ("lo2cin4bt-backtesting", "lo2cin4bt-performance-analysis"):
        skill = REPO_ROOT / "skills" / skill_name / "SKILL.md"
        assert "skills/lo2cin4bt/references/payload-contract-map.md" in skill.read_text(
            encoding="utf-8"
        )
