from __future__ import annotations

import ast
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
LOADER_ROOT = REPO_ROOT / "dataloader"


def test_dataloader_facade_is_small_and_uses_one_v3_bundle_coordinator() -> None:
    facade = LOADER_ROOT / "market_data_loader.py"
    assert len(facade.read_text(encoding="utf-8").splitlines()) <= 900
    for module_name in (
        "ingress_descriptors.py",
        "provider_ingress.py",
        "execution_ingress.py",
        "reference_ingress.py",
        "bundle_loader.py",
        "market_data_loader_support.py",
    ):
        assert (LOADER_ROOT / module_name).is_file(), module_name

    coordinator = (LOADER_ROOT / "bundle_loader.py").read_text(encoding="utf-8")
    assert (
        coordinator.count("run_market_data_bundle_v3_atomic_ingress_seal_via_cli") == 1
    )


def test_dataloader_internal_modules_do_not_import_the_public_facade() -> None:
    violations: list[str] = []
    for path in LOADER_ROOT.glob("*.py"):
        if path.name in {"market_data_loader.py", "__init__.py"}:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8-sig"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == (
                "dataloader.market_data_loader"
            ):
                violations.append(path.name)
            elif isinstance(node, ast.Import) and any(
                alias.name == "dataloader.market_data_loader" for alias in node.names
            ):
                violations.append(path.name)
    assert violations == []


def test_active_loader_source_has_no_retired_provider_frame_dispatch() -> None:
    source = "\n".join(
        path.read_text(encoding="utf-8") for path in LOADER_ROOT.glob("*.py")
    )
    for retired in (
        "load",
        "_download_yfinance",
        "_download_binance",
        "_download_binance_symbol",
        "_download_coinbase",
        "_download_coinbase_symbol",
        "_download_futu",
        "_download_ibkr",
        "_download_yfinance_symbols_individually",
        "_load_wide_frames",
        "_load_csv_wide_ingress",
        "_load_rust_file_wide_ingress",
        "_ingress_to_active_bundle_projection",
        "_project_sealed_provider_artifact",
        "_validate_provider_frames",
        "_validate_provider_bar_continuity",
        "_read_wide_market_frame",
        "_with_external_features",
        "_load_external_feature_frame",
        "_load_provider_reference_feature",
        "_project_reference_feature_artifact",
        "_read_tabular_frame",
        "_read_file_connector_frame",
        "_resolve_column",
    ):
        assert f"def {retired}(" not in source
