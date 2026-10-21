from __future__ import annotations

import json
from pathlib import Path

from jsonschema import Draft202012Validator


REPO_ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "engine-request-v2.schema.json"
)


def _capability_schema() -> Draft202012Validator:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema["$defs"]["cashQuantityExecutionCapability"])


def _capability(version: str, mode: str | None = None) -> dict[str, object]:
    capability: dict[str, object] = {
        "schema_version": version,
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
            "provider": "fixture",
            "connector": "fixture",
            "canonical_source_id": "settlement_currency",
            "instrument": "ABC",
            "currency_field": "currency",
            "source_identity": "fixture:ABC:USD",
        },
        "raw_price_source": {
            "basis": "raw_tradable",
            "instrument_price_field": "close",
            "execution_price_field": "open",
            "provider": "fixture",
            "connector": "fixture",
            "canonical_source_id": "ohlc_bars",
            "source_identity": "fixture:ABC:bars",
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
    }
    if mode is not None:
        capability["execution_timing"] = {"mode": mode}
    return capability


def test_cash_capability_schema_accepts_v3_bar_open_proxy_and_preserves_v1_v2() -> None:
    validator = _capability_schema()

    v1 = _capability("cash_quantity_execution.v1")
    assert list(validator.iter_errors(v1)) == []
    assert list(
        validator.iter_errors(
            _capability("cash_quantity_execution.v1", "next_bar_open_proxy")
        )
    )

    v2 = _capability(
        "cash_quantity_execution.v2", "strict_next_execution_open_quote"
    )
    assert list(validator.iter_errors(v2)) == []
    assert list(validator.iter_errors(_capability("cash_quantity_execution.v2")))
    assert list(
        validator.iter_errors(
            _capability("cash_quantity_execution.v2", "next_bar_open_proxy")
        )
    )

    v3 = _capability("cash_quantity_execution.v3", "next_bar_open_proxy")
    assert list(validator.iter_errors(v3)) == []
    assert list(
        validator.iter_errors(
            _capability("cash_quantity_execution.v3", "strict_next_execution_open_quote")
        )
    )


def test_cash_v3_requires_known_non_null_execution_timing_mode() -> None:
    validator = _capability_schema()
    missing = _capability("cash_quantity_execution.v3")
    null = _capability("cash_quantity_execution.v3")
    null["execution_timing"] = None

    for invalid in (
        missing,
        null,
        _capability("cash_quantity_execution.v3", "unknown"),
        {
            **_capability("cash_quantity_execution.v3", "next_bar_open_proxy"),
            "execution_timing": {"mode": "next_bar_open_proxy", "fallback": "open"},
        },
    ):
        assert list(validator.iter_errors(invalid)), invalid
