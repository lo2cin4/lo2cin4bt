from __future__ import annotations

from dataclasses import replace

import pandas as pd
import pytest

from dataloader.cash_execution_evidence import (
    CashInstrumentTerms,
    materialize_cash_execution_evidence_v2,
)
from dataloader.market_data_bundle import _v3_table_fields


def _bars() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "source_row_id": "r0",
                "execution_stream_id": "bars-1d",
                "symbol": "ABC",
                "session_label": "2024-01-01",
                "event_timestamp": "2024-01-01T16:00:00Z",
                "available_timestamp": "2024-01-01T16:00:01Z",
                "bar_open_timestamp": "2024-01-01T09:30:00Z",
                "open": 99.0,
                "high": 101.0,
                "low": 98.0,
                "close": 100.0,
                "volume": 10.0,
            },
            {
                "source_row_id": "r1",
                "execution_stream_id": "bars-1d",
                "symbol": "ABC",
                "session_label": "2024-01-02",
                "event_timestamp": "2024-01-02T16:00:00Z",
                "available_timestamp": "2024-01-02T16:00:01Z",
                "bar_open_timestamp": "2024-01-02T09:30:00Z",
                "open": 100.0,
                "high": 121.0,
                "low": 99.0,
                "close": 120.0,
                "volume": 20.0,
            },
            {
                "source_row_id": "r2",
                "execution_stream_id": "bars-1d",
                "symbol": "ABC",
                "session_label": "2024-01-03",
                "event_timestamp": "2024-01-03T16:00:00Z",
                "available_timestamp": "2024-01-03T16:00:01Z",
                "bar_open_timestamp": "2024-01-03T09:30:00Z",
                "open": 120.0,
                "high": 126.0,
                "low": 119.0,
                "close": 125.0,
                "volume": 30.0,
            },
        ]
    )


def _terms() -> CashInstrumentTerms:
    return CashInstrumentTerms(
        symbol="ABC",
        instrument_id="US:XNAS:ABC:COMMON",
        settlement_currency="USD",
        price_scale=2,
        price_increment=1,
        quantity_scale=0,
        quantity_increment=1,
        money_scale=2,
        money_increment=1,
        price_basis="raw_tradable",
        corporate_action_status="none",
        raw_price_source_identity="fixture:ABC:canonical_ohlc",
        capacity_source_identity="fixture:ABC:prior_volume",
        currency_source_identity="instrument_master:ABC:USD",
    )


def test_v2_role_has_a_distinct_ordered_dual_price_schema_and_keeps_v1() -> None:
    v1 = _v3_table_fields("cash_execution_evidence")
    v2 = _v3_table_fields("cash_execution_evidence_v2")

    assert [field["name"] for field in v1 if "price_atoms" in field["name"]] == [
        "raw_price_atoms"
    ]
    assert [field["name"] for field in v2] == [
        "source_row_id",
        "stream_id",
        "symbol",
        "instrument_id",
        "event_timestamp",
        "available_timestamp",
        "session_label",
        "open_price_atoms",
        "close_price_atoms",
        "price_scale",
        "price_increment",
        "raw_price_source_identity",
        "price_basis",
        "corporate_action_status",
        "capacity_atoms",
        "quantity_scale",
        "quantity_increment",
        "capacity_completed_at",
        "capacity_source_row_id",
        "capacity_source_identity",
        "settlement_currency",
        "currency_source_identity",
        "money_scale",
        "money_increment",
    ]


def test_shared_producer_emits_two_parent_prices_and_prior_bar_capacity() -> None:
    bars = _bars()
    evidence = materialize_cash_execution_evidence_v2(
        bars.iloc[1:].reset_index(drop=True), _terms(), capacity_bars=bars
    )

    assert list(evidence["source_row_id"]) == ["r1", "r2"]
    assert list(evidence["open_price_atoms"]) == ["10000", "12000"]
    assert list(evidence["close_price_atoms"]) == ["12000", "12500"]
    assert list(evidence["capacity_source_row_id"]) == ["r0", "r1"]
    assert list(evidence["capacity_atoms"]) == ["10", "20"]
    assert list(evidence["capacity_completed_at"]) == [
        pd.Timestamp("2024-01-01T16:00:00Z"),
        pd.Timestamp("2024-01-02T16:00:00Z"),
    ]


def test_shared_producer_rejects_prices_that_need_rounding() -> None:
    bars = _bars()
    bars.loc[2, "open"] = 120.00000000000001

    with pytest.raises(ValueError, match="exactly round-trip"):
        materialize_cash_execution_evidence_v2(
            bars.iloc[1:].reset_index(drop=True), _terms(), capacity_bars=bars
        )


def test_shared_producer_requires_explicit_instrument_and_currency_terms() -> None:
    bars = _bars()
    with pytest.raises(ValueError, match="settlement_currency"):
        terms = replace(_terms(), settlement_currency="")
        materialize_cash_execution_evidence_v2(
            bars.iloc[1:].reset_index(drop=True), terms, capacity_bars=bars
        )


def test_shared_producer_fails_closed_without_capacity_available_before_open() -> None:
    bars = _bars()
    late_capacity = bars.copy()
    late_capacity.loc[0, "available_timestamp"] = "2024-01-02T09:30:00.000000001Z"

    with pytest.raises(ValueError, match="no prior completed capacity bar"):
        materialize_cash_execution_evidence_v2(
            bars.iloc[1:2].reset_index(drop=True),
            _terms(),
            capacity_bars=late_capacity,
        )


def test_first_execution_bar_uses_only_the_zero_capacity_sentinel() -> None:
    bars = _bars().iloc[:1].reset_index(drop=True)
    evidence = materialize_cash_execution_evidence_v2(bars, _terms())

    assert evidence.loc[0, "capacity_atoms"] == "0"
    assert evidence.loc[0, "capacity_source_row_id"] == "r0"
    assert evidence.loc[0, "capacity_completed_at"] == pd.Timestamp(
        "2024-01-01T16:00:00Z"
    )


def test_shared_producer_rejects_atoms_outside_declared_increment() -> None:
    bars = _bars()
    terms = replace(_terms(), price_increment=3)

    with pytest.raises(ValueError, match="violates declared increment"):
        materialize_cash_execution_evidence_v2(
            bars.iloc[1:].reset_index(drop=True), terms, capacity_bars=bars
        )
