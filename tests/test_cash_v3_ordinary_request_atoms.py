from __future__ import annotations

import json
from pathlib import Path

import pytest

from backtester.EngineRequest_backtester import (
    build_engine_request,
    strategy_run_from_engine_request,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = (
    REPO_ROOT
    / "backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
)


def _cash_v3_config(*, starting_balance: float = 10_000.0) -> dict:
    config = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    config.pop("combo_limits", None)  # The probe below has no parameter domains.
    config["platform"]["workflow_id"] = "single_backtest"
    config["data"]["start_date"] = "2026-09-17"
    config["data"]["end_date"] = "2026-09-24"
    config["data"].pop("benchmark", None)
    config["data"].pop("tradable_benchmark", None)  # This probe models one ordinary account.
    config["data"]["price_adjustment"] = "raw"
    config["data"]["bar_time"]["price_model"] = {
        "price_basis": "raw",
        "corporate_action_policy": "not_available",
    }
    config["universe"]["symbols"] = ["SPY"]
    config["computed_fields"] = []
    config["signals"] = {
        "entry": {"field": "close", "op": "gt", "right": 0},
        "exit": {"field": "close", "op": "lt", "right": 0},
        "target_weight": 1,
    }
    config["allocation"] = {
        "method": "position_state",
        "target_weight": 1,
        "cash_policy": "keep_unallocated_cash",
    }
    config["parameter_domains"] = {}
    config["metadata"]["strategy_id"] = "cash_v3_ordinary_request_atoms_probe"
    config["simulation"] = {
        "account": {
            "starting_balance": starting_balance,
            "account_type": "cash",
            "leverage_limit": 1.0,
        },
        "cash_quantity_capability": {
            "schema_version": "cash_quantity_execution.v3",
            "model": "cash_spot_quantity",
            "account_scope": "cash",
            "position_scope": "long_only_netting",
            "settlement_scope": "single_currency",
            "base_currency": "USD",
            "order_type": "market",
            "time_in_force": "ioc",
            "price_basis": "raw_tradable",
            "price_scale": 2,
            "quantity_scale": 0,
            "money_scale": 2,
            "price_increment": 1,
            "quantity_increment": 1,
            "money_increment": 1,
            "rounding": "round_half_even",
            "sizing_rounding": "floor_to_quantity_increment",
            "fee_model": {
                "kind": "fixed_plus_notional_bps",
                "fixed_fee_atoms": "0",
                "notional_bps": 0,
                "fee_currency": "USD",
            },
            "slippage_model": {"kind": "basis_points", "bps": 0},
            "settlement_currency_source": {
                "provider": "yfinance",
                "connector": "yfinance_python_v1",
                "canonical_source_id": "settlement_currency",
                "instrument": "SPY",
                "currency_field": "currency",
                "source_identity": "yfinance:SPY:USD",
            },
            "raw_price_source": {
                "basis": "raw_tradable",
                "instrument_price_field": "close",
                "execution_price_field": "open",
                "provider": "yfinance",
                "connector": "yfinance_python_v1",
                "canonical_source_id": "execution_daily",
                "source_identity": "yfinance:execution_daily:ohlcv",
                "corporate_action_policy": "reject_if_unresolved",
            },
            "capacity_policy": {
                "kind": "prior_completed_bar",
                "quantity_field": "volume",
                "completed_at_field": "close_timestamp",
                "source_id_field": "source_id",
                "identity_field": "source_identity",
                "max_fills_per_order": 1,
            },
            "execution_timing": {"mode": "next_bar_open_proxy"},
        },
        "instrument_terms": [
            {
                "symbol": "SPY",
                "instrument_id": "SPY",
                "settlement_currency": "USD",
                "corporate_action_status": "none",
            }
        ],
    }
    config["fill_model"]["cost"] = {"transaction_cost": 0.0, "slippage": 0.0}
    config["fill_model"]["actions"] = [
        {"signal": "entry", "offset_bars": 1, "price": "open", "action": "enter"},
        {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"},
    ]
    return config


def test_cash_v3_public_engine_request_compiles_exact_starting_balance_atoms() -> None:
    request = build_engine_request(_cash_v3_config())

    assert request["simulation"]["account"]["starting_balance_atoms"] == "1000000"
    assert request["simulation"]["cash_quantity_capability"]["schema_version"] == (
        "cash_quantity_execution.v3"
    )
    assert request["simulation"]["instrument_terms"] == [
        {
            "symbol": "SPY",
            "instrument_id": "SPY",
            "settlement_currency": "USD",
            "corporate_action_status": "none",
        }
    ]
    strategy_run = strategy_run_from_engine_request(request)
    assert "starting_balance_atoms" not in strategy_run["simulation"]["account"]
    assert strategy_run["simulation"]["cash_quantity_capability"] == request[
        "simulation"
    ]["cash_quantity_capability"]


def test_cash_v3_request_rejects_starting_balance_beyond_money_scale() -> None:
    with pytest.raises(ValueError, match="starting_balance is not exactly representable"):
        build_engine_request(_cash_v3_config(starting_balance=10_000.001))
