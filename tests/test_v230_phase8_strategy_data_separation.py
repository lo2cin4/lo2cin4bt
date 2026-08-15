from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

import pytest
import pandas as pd

from backtester.EngineRequest_backtester import build_engine_request
from backtester.StrategyRunConfig_backtester import (
    StrategyRunConfigError,
    normalize_strategy_run_config,
)
from dataloader.market_data_loader import MultiAssetMarketDataLoader
from dataloader.connectors.yfinance_connector import _rows_from_frame


ROOT = Path(__file__).resolve().parents[1]
KOSPI_SNDK_CONFIG = (
    ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
)
HEDGE_OVERLAY_CONFIG = (
    ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json"
)


def _config() -> dict:
    return json.loads(KOSPI_SNDK_CONFIG.read_text(encoding="utf-8"))


RETIRED_ACTION = "apply_" + "target_" + "weight"
RETIRED_FIELD = "_".join(("target", "weight", "field"))


def test_kospi_data_stays_data_and_backtester_owns_position_decision() -> None:
    config = _config()

    assert [field["name"] for field in config["computed_fields"]] == ["kospi_return"]
    assert RETIRED_FIELD not in config["signals"]
    assert config["signals"]["position_decision"] == {
        "kind": "long_short_flat",
        "field": "kospi_return",
        "positive": "long",
        "negative": "short",
        "zero": "flat",
        "missing": "no_action",
    }
    assert config["allocation"] == {
        "method": "position_state",
        "long_weight": 1.0,
        "short_weight": -1.0,
        "flat_weight": 0.0,
        "cash_policy": "keep_unallocated_cash",
    }
    assert config["fill_model"]["actions"] == [
        {
            "signal": "position_decision",
            "offset_bars": 0,
            "price": "open",
            "action": "apply_position_decision",
        },
        {
            "signal": "position_decision",
            "offset_bars": 0,
            "price": "close",
            "action": "flatten",
        },
    ]


def test_engine_request_carries_strategy_decision_not_external_target_weight() -> None:
    request = build_engine_request(_config())
    plan = request["strategy"]["decision_plan"]

    assert plan["signals"]["position_decision"]["field"] == "kospi_return"
    assert RETIRED_FIELD not in plan["signals"]
    assert plan["required_actions"] == ["apply_position_decision", "flatten"]
    assert [field["name"] for field in plan["computed_fields"]] == ["kospi_return"]


def test_position_decision_cannot_be_mixed_with_legacy_direct_target_route() -> None:
    config = _config()
    legacy = deepcopy(config)
    legacy["signals"]["entry"] = {
        "field": "kospi_return",
        "op": "ne",
        "right_value": 0,
    }
    legacy["signals"][RETIRED_FIELD] = "kospi_return"
    legacy["fill_model"]["actions"][0] = {
        "signal": "entry",
        "offset_bars": 0,
        "price": "open",
        "action": RETIRED_ACTION,
        RETIRED_FIELD: "kospi_return",
    }

    with pytest.raises(
        StrategyRunConfigError,
        match="position_decision.*cannot be combined",
    ):
        normalize_strategy_run_config(legacy)


def test_calendar_overlay_is_not_mislabelled_as_fixed_allocation() -> None:
    config = json.loads(HEDGE_OVERLAY_CONFIG.read_text(encoding="utf-8"))

    assert config["allocation"]["method"] == "calendar_event_overlay"
    normalized = normalize_strategy_run_config(config)
    assert normalized["allocation"]["method"] == "calendar_event_overlay"


def test_public_sndk_example_does_not_request_pre_listing_execution_bars() -> None:
    config = _config()

    assert config["data"]["start_date"] >= "2025-02-24"
    assert config["data"]["external_features"][0]["source"]["window"]["start"] >= (
        "2025-02-24T00:00:00Z"
    )


def test_loader_translates_public_availability_identity_for_the_rust_ingress() -> None:
    feature = _config()["data"]["external_features"][0]
    request = MultiAssetMarketDataLoader(repo_root=ROOT)._provider_reference_request(
        feature
    )

    assert request["availability_assumption"] == {
        "model": "source_session_close_plus_lag",
        "lag": {"value": 1, "unit": "second"},
        "lag_semantics": "elapsed_after_source_session_close",
        "identity_component": "assumed_lag_pt1s",
    }


def test_provider_transport_row_uses_semantic_availability_evidence() -> None:
    request = MultiAssetMarketDataLoader(repo_root=ROOT)._provider_reference_request(
        _config()["data"]["external_features"][0]
    )
    frame = pd.DataFrame(
        {
            "Open": [100.0],
            "High": [101.0],
            "Low": [99.0],
            "Close": [100.5],
            "Volume": [10.0],
        },
        index=pd.DatetimeIndex(["2025-02-24"]),
    )

    rows = _rows_from_frame(
        frame,
        symbols=["^KS11"],
        request=request,
        source_unit_id="fixture",
        source_unit_ordinal=1,
    )

    assert rows[0]["availability_evidence"] == "source_session_close"
