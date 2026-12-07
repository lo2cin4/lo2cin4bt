from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any, Callable

import pytest
from jsonschema import Draft202012Validator

from backtester.StrategyRunConfig_backtester import (
    StrategyRunConfigError,
    normalize_strategy_run_config,
)


ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = (
    ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
)
SCHEMA_PATH = (
    ROOT / "backtester" / "contracts" / "strategy" / "strategy-run.schema.json"
)


def _config() -> dict[str, Any]:
    return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))


def _runtime_safe_config() -> dict[str, Any]:
    """Keep source-domain checks independent of the separate same-session action RED."""

    config = _config()
    config["signals"] = {
        "entry": {"field": "kospi_return", "op": "gt", "right_value": 0},
        "exit": {"field": "kospi_return", "op": "le", "right_value": 0},
    }
    config["fill_model"]["actions"] = [
        {"signal": "entry", "offset_bars": 1, "price": "open", "action": "enter"},
        {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"},
    ]
    return config


def _reference_domain(feature_id: str = "kospi_close") -> dict[str, str]:
    return {"kind": "reference_stream", "feature_id": feature_id}


def _reference_chain_config() -> dict[str, Any]:
    """Exercise every computed-field operand without leaving one source domain."""

    config = _runtime_safe_config()
    config["computed_fields"] = [
        {
            "name": "kospi_return",
            "op": "indicator.momentum",
            "source": "kospi_close",
            "period": 1,
            "evaluation_domain": _reference_domain(),
        },
        {
            "name": "kospi_absolute_return",
            "op": "math.abs",
            "source": "kospi_return",
            "evaluation_domain": _reference_domain(),
        },
        {
            "name": "kospi_return_plus_absolute",
            "op": "math.add",
            "source": "kospi_return",
            "right_source": "kospi_absolute_return",
            "evaluation_domain": _reference_domain(),
        },
        {
            "name": "reference_target_weight",
            "op": "transform.where",
            "source": "kospi_return_plus_absolute",
            "condition": "gt",
            "value": 0,
            "true_source": "kospi_absolute_return",
            "false_source": "kospi_return",
            "evaluation_domain": _reference_domain(),
        },
    ]
    return config


def _declare_reference_feature(config: dict[str, Any], feature_id: str) -> None:
    feature = copy.deepcopy(config["data"]["external_features"][0])
    feature["feature_id"] = feature_id
    feature["source"]["symbol"] = "^OTHER"
    config["data"]["external_features"].append(feature)


def _add_operand_source(config: dict[str, Any], *, source_kind: str) -> str:
    if source_kind == "execution-domain":
        source_name = "execution_return"
        config["computed_fields"].insert(
            1,
            {
                "name": source_name,
                "op": "indicator.momentum",
                "source": "close",
                "period": 1,
            },
        )
        return source_name

    source_name = "other_return"
    _declare_reference_feature(config, "other_close")
    config["computed_fields"].insert(
        1,
        {
            "name": source_name,
            "op": "indicator.momentum",
            "source": "other_close",
            "period": 1,
            "evaluation_domain": _reference_domain("other_close"),
        },
    )
    return source_name


def test_reference_stream_evaluation_domain_is_a_typed_public_contract() -> None:
    config = _config()
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))

    Draft202012Validator(schema).validate(config)

    feature = config["data"]["external_features"][0]
    assert feature["feature_id"] == "kospi_close"
    assert feature["alignment"]["carry_policy"] == "forbidden"
    assert [field["evaluation_domain"] for field in config["computed_fields"]] == [
        {"kind": "reference_stream", "feature_id": "kospi_close"},
    ]


@pytest.mark.parametrize(
    "mutate",
    [
        lambda domain: domain.update({"kind": "execution_stream"}),
        lambda domain: domain.pop("feature_id"),
        lambda domain: domain.update({"fallback": "execution_stream"}),
    ],
    ids=["wrong-kind", "missing-feature-id", "unknown-fallback"],
)
def test_reference_stream_evaluation_domain_schema_fails_closed(
    mutate: Callable[[dict[str, Any]], Any],
) -> None:
    config = _config()
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    mutate(config["computed_fields"][0]["evaluation_domain"])

    errors = list(Draft202012Validator(schema).iter_errors(config))

    assert any(
        "evaluation_domain" in ".".join(map(str, error.absolute_path))
        for error in errors
    )


def test_source_domain_oracle_computes_raw_source_rows_before_projection() -> None:
    source_rows = [
        {
            "source_row_id": "ks11-20240703",
            "source_session_label": "2024-07-03",
            "close": 100.0,
        },
        {
            "source_row_id": "ks11-20240704",
            "source_session_label": "2024-07-04",
            "close": 90.0,
        },
        {
            "source_row_id": "ks11-20240705",
            "source_session_label": "2024-07-05",
            "close": 99.0,
        },
    ]
    eligibility = {
        "ks11-20240703": {"eligible": True, "destination_session_label": "2024-07-03"},
        "ks11-20240704": {"eligible": False, "destination_session_label": None},
        "ks11-20240705": {"eligible": True, "destination_session_label": "2024-07-05"},
    }

    derived_rows: list[dict[str, Any]] = []
    for index, row in enumerate(source_rows):
        previous = source_rows[index - 1]["close"] if index else None
        derived_rows.append(
            {
                "source_row_id": row["source_row_id"],
                "source_session_label": row["source_session_label"],
                "kospi_return": None
                if previous is None
                else row["close"] / previous - 1.0,
            }
        )

    projected = {
        str(evidence["destination_session_label"]): row["kospi_return"]
        for row in derived_rows
        if (evidence := eligibility[row["source_row_id"]])["eligible"]
    }

    assert [row["source_row_id"] for row in derived_rows] == [
        row["source_row_id"] for row in source_rows
    ]
    assert "2024-07-04" not in projected
    assert projected["2024-07-05"] == pytest.approx(0.10)
    assert projected["2024-07-05"] != pytest.approx(99.0 / 100.0 - 1.0)


def test_reference_stream_binding_is_preserved_for_the_full_engine_request_chain() -> (
    None
):
    request_builder = __import__(
        "backtester.EngineRequest_backtester", fromlist=["dummy"]
    )
    config = _reference_chain_config()
    renamed = copy.deepcopy(config)
    renamed["data"]["external_features"][0]["feature_id"] = "market_close"
    for field in renamed["computed_fields"]:
        field["evaluation_domain"]["feature_id"] = "market_close"
    renamed["computed_fields"][0]["source"] = "market_close"

    request = request_builder.build_engine_request(config)
    renamed_request = request_builder.build_engine_request(renamed)

    decision_fields = request["strategy"]["decision_plan"]["computed_fields"]
    assert [field["name"] for field in decision_fields] == [
        "kospi_return",
        "kospi_absolute_return",
        "kospi_return_plus_absolute",
        "reference_target_weight",
    ]
    assert [field["evaluation_domain"] for field in decision_fields] == [
        _reference_domain(),
        _reference_domain(),
        _reference_domain(),
        _reference_domain(),
    ]
    assert (
        request["lineage"]["source_config_hash"]
        != renamed_request["lineage"]["source_config_hash"]
    )
    assert request["request_hash"] != renamed_request["request_hash"]

    for index in range(len(decision_fields)):
        tampered = copy.deepcopy(request)
        tampered["strategy"]["decision_plan"]["computed_fields"][index][
            "evaluation_domain"
        ]["feature_id"] = "tampered_reference"
        assert request_builder.engine_request_hash(tampered) != request["request_hash"]
        with pytest.raises(ValueError, match=r"invalid_computed_field_domain: .* evaluation domain refers to an undeclared external feature"):
            request_builder.validate_engine_request(tampered)


@pytest.mark.parametrize(
    "mutation",
    [
        "undeclared",
        "root-missing",
        "intermediate-missing",
        "downstream-missing",
        "downstream-conflict",
    ],
)
def test_every_reference_derived_chain_field_requires_the_same_domain(
    mutation: str,
) -> None:
    config = _reference_chain_config()
    if mutation == "undeclared":
        for field in config["computed_fields"]:
            field["evaluation_domain"]["feature_id"] = "undeclared_reference"
    elif mutation == "root-missing":
        config["computed_fields"][0].pop("evaluation_domain")
    elif mutation == "intermediate-missing":
        config["computed_fields"][1].pop("evaluation_domain")
    elif mutation == "downstream-missing":
        config["computed_fields"][-1].pop("evaluation_domain")
    else:
        _declare_reference_feature(config, "other_close")
        config["computed_fields"][-1]["evaluation_domain"]["feature_id"] = "other_close"

    with pytest.raises(
        StrategyRunConfigError,
        match="evaluation_domain|reference_stream|external feature|computed_fields",
    ):
        normalize_strategy_run_config(config)


@pytest.mark.parametrize(
    ("operand", "source_kind"),
    [
        ("right_source", "execution-domain"),
        ("right_source", "different-reference-feature"),
        ("true_source", "execution-domain"),
        ("true_source", "different-reference-feature"),
        ("false_source", "execution-domain"),
        ("false_source", "different-reference-feature"),
    ],
)
def test_reference_chain_operands_cannot_cross_domain_or_feature(
    operand: str,
    source_kind: str,
) -> None:
    config = _reference_chain_config()
    cross_domain_source = _add_operand_source(config, source_kind=source_kind)
    target_name = (
        "kospi_return_plus_absolute"
        if operand == "right_source"
        else "reference_target_weight"
    )
    target = next(
        field for field in config["computed_fields"] if field["name"] == target_name
    )
    target[operand] = cross_domain_source

    Draft202012Validator(json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))).validate(
        config
    )
    with pytest.raises(
        StrategyRunConfigError,
        match="evaluation_domain|reference_stream|external feature|computed_fields",
    ):
        normalize_strategy_run_config(config)
