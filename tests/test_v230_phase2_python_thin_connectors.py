"""Slice 2.4 RED contract for bounded Python-to-Rust market-data ingress."""

from __future__ import annotations

import importlib
import inspect
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]
AUTHORITY_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "provider-connector-authority-v1.json"
)
TARGET_AUTHORITY_PATH = (
    AUTHORITY_PATH.parent / "examples" / "provider-connector-authority-v1.example.json"
)

PYTHON_CONNECTORS = {
    "yfinance": ("yfinance_python_v1", "dataloader.connectors.yfinance_connector"),
    "futu": ("futu_python_v1", "dataloader.connectors.futu_connector"),
    "ibkr": ("ibkr_python_v1", "dataloader.connectors.ibkr_connector"),
    "xlsx": ("xlsx_python_v1", "dataloader.connectors.xlsx_connector"),
}


def _authority() -> dict:
    return json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))


@pytest.mark.parametrize("source_id", PYTHON_CONNECTORS)
def test_python_arrow_connector_is_active_after_atomic_v3_cutover(
    source_id: str,
) -> None:
    connector_id, _module_name = PYTHON_CONNECTORS[source_id]
    connector = _authority()["connectors"][source_id]
    target = json.loads(TARGET_AUTHORITY_PATH.read_text(encoding="utf-8"))[
        "connectors"
    ][source_id]

    assert connector["connector_id"] == connector_id
    assert connector["language"] == "python"
    assert connector["activation_state"] == "active"
    assert connector["output_contract"] == "market_data_ingress_batch.v1"
    assert connector["transport_shape"] == "arrow_record_batch"
    assert connector["supported_scopes"] == ["execution", "reference"]
    assert connector["executable_authority_count"] == 1
    assert target["connector_id"] == connector_id
    assert target["output_contract"] == "market_data_ingress_batch.v1"
    assert target["transport_shape"] == "arrow_record_batch"
    assert target["activation_state"] == "target"


def test_target_spreadsheet_capability_keeps_legacy_xls_on_same_connector() -> None:
    active = _authority()
    target = json.loads(TARGET_AUTHORITY_PATH.read_text(encoding="utf-8"))

    assert ".xls" in active["aliases"]
    assert ".xls" in target["aliases"]
    assert target["connectors"]["xlsx"]["certified_source_selectors"] == [
        ".xls",
        ".xlsx",
    ]
    prerequisite = next(
        item
        for item in target["activation_prerequisites"]
        if item["prerequisite_id"] == "legacy_xls_public_contract_resolution"
    )
    assert prerequisite["status"] == "pass"
    assert "xlrd" in prerequisite["required_resolution"]


@pytest.mark.parametrize(
    ("source_id", "connector_id", "module_name"),
    [
        (source_id, connector_id, module_name)
        for source_id, (connector_id, module_name) in PYTHON_CONNECTORS.items()
    ],
)
def test_each_python_source_has_one_thin_connector_module(
    source_id: str,
    connector_id: str,
    module_name: str,
) -> None:
    module = importlib.import_module(module_name)

    assert module.PROVIDER_ID == source_id
    assert module.CONNECTOR_ID == connector_id
    assert callable(module.run_ingress)


def test_shared_python_arrow_ingress_has_fixed_private_limits() -> None:
    module = importlib.import_module("dataloader.connectors.arrow_ingress")

    assert module.PRODUCTION_BATCH_ROWS == 8_192
    assert module.PRODUCTION_MAX_LIVE_BYTES == 64 * 1024 * 1024
    signature = inspect.signature(module.run_python_arrow_ingress)
    assert "batch_rows" not in signature.parameters
    assert "max_live_bytes" not in signature.parameters


def test_runtime_dispatch_has_no_python_frame_connector_or_whole_history_file_reader() -> (
    None
):
    sources = "\n".join(
        (REPO_ROOT / "dataloader" / "connectors" / filename).read_text(encoding="utf-8")
        for filename in (
            "yfinance_connector.py",
            "futu_connector.py",
            "ibkr_connector.py",
            "xlsx_connector.py",
        )
    )

    assert "pd.read_excel" not in sources
    assert "util.df" not in sources
    assert "pages.append" not in sources
    assert "pd.concat" not in sources
    assert "python_dict_of_wide_dataframes" not in sources


def test_certification_runtime_returns_rust_result_without_mdbv2_projection() -> None:
    module = importlib.import_module("dataloader.connectors.arrow_ingress")
    source = inspect.getsource(module.run_python_arrow_ingress)

    assert "run_python_connector_ingress_via_cli" in source
    assert "project_validated_ingress_to_mdbv2" not in source
    assert "build_market_data_bundle" not in source
    assert "pd.DataFrame" not in source


def test_yfinance_common_available_drops_pre_listing_nan_rows_before_rust_ingress() -> (
    None
):
    """Regression: common_available must trim an ETF's pre-listing empty rows."""

    module = importlib.import_module("dataloader.connectors.yfinance_connector")
    index = pd.date_range("2010-02-01", periods=3, freq="D")
    values = {
        (field, symbol): [
            np.nan if symbol == "TQQQ" else float(base),
            float(base + 1),
            float(base + 2),
        ]
        for field, base in {
            "Open": 10,
            "High": 11,
            "Low": 9,
            "Close": 10.5,
            "Volume": 100,
        }.items()
        for symbol in ("QQQ", "TQQQ")
    }
    frame = pd.DataFrame(values, index=index)
    frame.columns = pd.MultiIndex.from_tuples(frame.columns)
    request = {
        "stream_role": "execution",
        "start_policy": "common_available",
        "bar_spec": {"step": 1, "unit": "day"},
        "window": {
            "start": "2010-02-01T00:00:00Z",
            "end_exclusive": "2010-02-04T00:00:00Z",
        },
    }

    rows = module._rows_from_frame(
        frame,
        symbols=["QQQ", "TQQQ"],
        request=request,
        source_unit_id="test",
        source_unit_ordinal=1,
    )

    assert len(rows) == 4
    assert {row["symbol"] for row in rows} == {"QQQ", "TQQQ"}
    assert {row["native_event_key"] for row in rows} == {"2010-02-02", "2010-02-03"}


def test_phase3_retires_generic_post_rust_mdbv2_projection() -> None:
    production_sources = "\n".join(
        path.read_text(encoding="utf-8")
        for path in (
            REPO_ROOT / "backtester" / "EngineRequest_backtester.py",
            REPO_ROOT / "autorunner" / "DataLoader_autorunner.py",
            REPO_ROOT / "dataloader" / "market_data_loader.py",
            REPO_ROOT / "dataloader" / "market_data_bundle.py",
            REPO_ROOT
            / "validation_workflow"
            / "UnifiedPortfolioWFARunner_validation_workflow.py",
        )
    )

    forbidden = (
        "market_data_bundle.v2",
        "build_market_data_bundle(",
        "project_validated_ingress_to_mdbv2",
        "python_dict_of_wide_dataframes",
    )
    assert not any(marker in production_sources for marker in forbidden)


def test_phase3_rust_mdbv2_compatibility_types_are_test_only() -> None:
    rust_root = REPO_ROOT / "rust" / "lo2cin4bt_core" / "src"
    lib_source = (rust_root / "lib.rs").read_text(encoding="utf-8")
    request_source = (rust_root / "engine_request.rs").read_text(encoding="utf-8")
    runtime_source = (rust_root / "runtime_market_data_view.rs").read_text(
        encoding="utf-8"
    )

    assert "FinalPartialBarPolicyV1, MarketDataBundleV2," not in lib_source
    assert (
        "#[cfg(test)]\npub(crate) const MARKET_DATA_BUNDLE_V2_SCHEMA_VERSION"
        in request_source
    )
    assert (
        "#[cfg(test)]\npub(crate) const MARKET_DATA_BUNDLE_V2_CONTRACT_ID"
        in request_source
    )
    assert "#[cfg(test)]\npub(crate) struct MarketDataBundleV2" in request_source
    assert (
        "#[cfg(test)]\n    pub(crate) fn from_v2(bundle: &MarketDataBundleV2)"
        in runtime_source
    )
