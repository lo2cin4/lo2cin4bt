from __future__ import annotations

from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]


def test_binance_golden_capture_uses_the_current_rust_ingress_route() -> None:
    source = (
        REPO_ROOT
        / "verification"
        / "scripts"
        / "capture_binance_1m_sma_golden_fixture.py"
    ).read_text(encoding="utf-8")

    assert "run_binance_market_data_ingress_via_cli" in source
    assert "_download_binance_symbol" not in source
    assert "MultiAssetMarketDataLoader" not in source


def test_deleted_runtime_bridge_modules_are_not_imported_by_active_python_code() -> None:
    deleted_names = (
        "EngineServiceClient_backtester",
        "RustCoreBridge_backtester",
        "MultiAssetPortfolioEngine_backtester",
        "FeatureContractMaterializer_backtester",
    )
    active_roots = (
        REPO_ROOT / "app",
        REPO_ROOT / "autorunner",
        REPO_ROOT / "backtester",
        REPO_ROOT / "dataloader",
        REPO_ROOT / "metricstracker",
        REPO_ROOT / "validation_workflow",
    )

    for root in active_roots:
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            for deleted_name in deleted_names:
                assert deleted_name not in source, f"retired import remains: {path}"
