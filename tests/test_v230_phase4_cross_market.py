from __future__ import annotations

import json
from pathlib import Path

from jsonschema import Draft202012Validator

from dataloader.market_data_loader import MultiAssetMarketDataLoader


ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / "backtester" / "contracts" / "runtime" / "examples"
STRATEGY_SCHEMA = json.loads(
    (
        ROOT / "backtester" / "contracts" / "strategy" / "strategy-run.schema.json"
    ).read_text(encoding="utf-8")
)


def test_kospi_sndk_template_separates_data_from_position_decision() -> None:
    config = json.loads(
        (
            ROOT
            / "backtester"
            / "contracts"
            / "strategy"
            / "examples"
            / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
        ).read_text(encoding="utf-8")
    )
    Draft202012Validator(STRATEGY_SCHEMA).validate(config)
    feature = config["data"]["external_features"][0]
    assert feature["source"]["window"] == {
        "start": "2025-02-24T00:00:00Z",
        "end_exclusive": "2025-03-15T00:00:00Z",
    }
    assert feature["feature_id"] == "kospi_close"
    assert feature["field"] == "close"
    momentum = config["computed_fields"][0]
    assert momentum == {
        "name": "kospi_return",
        "op": "indicator.momentum",
        "source": "kospi_close",
        "period": 1,
        "evaluation_domain": {
            "kind": "reference_stream",
            "feature_id": "kospi_close",
        },
    }
    assert len(config["computed_fields"]) == 1
    assert config["signals"]["position_decision"] == {
        "kind": "long_short_flat",
        "field": "kospi_return",
        "positive": "long",
        "negative": "short",
        "zero": "flat",
        "missing": "no_action",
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
    assert config["risk"]["allow_short"] is True


def test_kospi_sndk_template_builds_engine_request_with_typed_reference_timezone() -> (
    None
):
    request_builder = __import__(
        "backtester.EngineRequest_backtester", fromlist=["dummy"]
    )
    config = json.loads(
        (
            ROOT
            / "backtester"
            / "contracts"
            / "strategy"
            / "examples"
            / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
        ).read_text(encoding="utf-8")
    )

    request = request_builder.build_engine_request(config)
    feature = request["data_requirements"]["external_features"][0]

    assert feature["timezone"] == "Asia/Seoul"
    assert feature["calendar_id"] == "XKRX"
    assert (
        request["strategy"]["decision_plan"]["signals"]["position_decision"]["field"]
        == "kospi_return"
    )


def test_cross_market_reference_has_no_python_alignment_route() -> None:
    assert not hasattr(MultiAssetMarketDataLoader, "_load_external_feature_frame")
    assert hasattr(MultiAssetMarketDataLoader, "_collect_v3_atomic_ingress_handoff")
