import copy, json
from pathlib import Path
import pytest
from backtester.EngineRequest_backtester import build_engine_request

BASE = Path(
    Path(__file__).parents[1]
    / "backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
)


def config():
    result = json.loads(BASE.read_text(encoding="utf-8"))
    result["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"] = {
        "schema_version": "stock_price_basis_authoring.v1",
        "provider_quote_basis": "provider_split_adjusted",
        "decision_basis": "provider_split_dividend_adjusted",
        "execution_transform": "identity_if_no_splits",
        "basis_asof_policy": "retrieval_time",
    }
    return result


def test_authoring_intent_survives_preparation_without_bound_paths():
    request = build_engine_request(config())
    policy = request["simulation"]["cash_quantity_capability"][
        "stock_price_basis_policy"
    ]
    assert policy["schema_version"] == "stock_price_basis_authoring.v1"
    assert set(policy) == {
        "schema_version",
        "provider_quote_basis",
        "decision_basis",
        "execution_transform",
        "basis_asof_policy",
    }


@pytest.mark.parametrize(
    "changes",
    [
        {"basis_tail": {}},
        {"basis_asof_policy": "fixed"},
        {"execution_transform": "identity"},
    ],
)
def test_authoring_invalid_shape_rejected(changes):
    selected = config()
    selected["simulation"]["cash_quantity_capability"][
        "stock_price_basis_policy"
    ].update(changes)
    with pytest.raises(ValueError):
        build_engine_request(selected)


def test_yahoo_cannot_label_its_split_adjusted_quotes_raw_tradable(tmp_path):
    from dataloader.connectors.yfinance_connector import _StockBasisActionTee

    request = {
        "cash_quantity_capability": {
            "stock_price_basis_policy": {
                "schema_version": "stock_price_basis_authoring.v1",
                "provider_quote_basis": "raw_tradable",
                "decision_basis": "raw",
                "execution_transform": "identity",
                "basis_asof_policy": "retrieval_time",
            }
        }
    }
    with pytest.raises(
        ValueError,
        match="yfinance_provider_quote_basis_requires_provider_split_adjusted",
    ):
        _StockBasisActionTee(request, tmp_path, None)
