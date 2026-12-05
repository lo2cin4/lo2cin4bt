from __future__ import annotations

import struct

import pandas as pd
import pytest
from dataclasses import replace

from dataloader.cash_execution_evidence import (
    CashInstrumentTerms,
    materialize_cash_execution_evidence_v3,
)
from dataloader.market_data_bundle import _v3_table_fields


def _bars(open_price: float = 763.1500244140625) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "source_row_id": "spy-2026-09-17",
                "execution_stream_id": "spy-daily",
                "symbol": "SPY",
                "session_label": "2026-09-17",
                "event_timestamp": "2026-09-17T20:00:00Z",
                "available_timestamp": "2026-09-17T20:00:00Z",
                "bar_open_timestamp": "2026-09-17T13:30:00Z",
                "open": open_price,
                "high": 764.0,
                "low": 762.0,
                "close": 763.25,
                "volume": 1000.0,
            },
            {
                "source_row_id": "spy-2026-09-18",
                "execution_stream_id": "spy-daily",
                "symbol": "SPY",
                "session_label": "2026-09-18",
                "event_timestamp": "2026-09-18T20:00:00Z",
                "available_timestamp": "2026-09-18T20:00:00Z",
                "bar_open_timestamp": "2026-09-18T13:30:00Z",
                "open": 763.1500244140625,
                "high": 764.0,
                "low": 762.0,
                "close": 763.25,
                "volume": 1100.0,
            },
        ]
    )


def _terms(*, increment: int = 1) -> CashInstrumentTerms:
    return CashInstrumentTerms(
        symbol="SPY",
        instrument_id="US:ARCX:SPY:ETF",
        settlement_currency="USD",
        price_scale=2,
        price_increment=increment,
        quantity_scale=0,
        quantity_increment=1,
        money_scale=2,
        money_increment=1,
        price_basis="raw_tradable",
        corporate_action_status="none",
        raw_price_source_identity="yfinance:daily:ohlcv",
        capacity_source_identity="yfinance:daily:prior-volume",
        currency_source_identity="instrument_master:SPY:USD",
    )


def test_v3_schema_is_additive_and_records_binary_source_and_normalization() -> None:
    names = [field["name"] for field in _v3_table_fields("cash_execution_evidence_v3")]
    assert names[:9] == [
        "source_row_id",
        "stream_id",
        "symbol",
        "instrument_id",
        "event_timestamp",
        "available_timestamp",
        "session_label",
        "open_price_atoms",
        "close_price_atoms",
    ]
    assert "open_source_f64_bits" in names
    assert "close_source_f64_bits" in names
    assert "open_normalization_method" in names
    assert "close_normalization_method" in names
    assert "open_source_precision" in names
    assert "close_source_precision" in names


def test_v3_accepts_widened_binary32_near_unique_cent_tick_and_preserves_bits() -> None:
    bars = _bars()
    result = materialize_cash_execution_evidence_v3(bars, _terms())
    first = result.iloc[0]
    assert first["open_price_atoms"] == "76315"
    assert first["open_source_f64_bits"] == f"{struct.unpack('!Q', struct.pack('!d', 763.1500244140625))[0]:016x}"
    assert first["open_source_precision"] == "binary32_widened_float64"
    assert first["open_normalization_method"] == "nearest_tick_within_half_binary32_ulp"
    assert first["close_price_atoms"] == "76325"
    assert first["close_normalization_method"] == "exact_tick"


def test_v3_keeps_exact_tick_direct_even_when_source_is_not_binary32_widened() -> None:
    bars = _bars(763.15)
    evidence = materialize_cash_execution_evidence_v3(bars, _terms())
    assert evidence.loc[0, "open_price_atoms"] == "76315"
    assert evidence.loc[0, "open_normalization_method"] == "exact_tick"
    assert evidence.loc[0, "open_source_precision"] == "float64_exact_tick"


def test_v3_rejects_non_binary32_off_tick_and_increment_not_larger_than_ulp() -> None:
    bars = _bars()
    bars.loc[0, "open"] = 763.1500000001
    with pytest.raises(ValueError, match="not exactly widened from binary32"):
        materialize_cash_execution_evidence_v3(bars, _terms())

    bars = _bars()
    with pytest.raises(ValueError, match="tick increment is not larger than binary32 ULP"):
        materialize_cash_execution_evidence_v3(bars, replace(_terms(), price_scale=8))


def test_v3_rejects_residual_beyond_half_ulp_and_ambiguous_midpoint() -> None:
    bars = _bars()
    # A binary32 source value around 763.15 whose nearest cent is farther than half ULP.
    bars.loc[0, "open"] = float(struct.unpack("!f", struct.pack("!f", 763.1500854492188))[0])
    with pytest.raises(ValueError, match="outside half binary32 ULP"):
        materialize_cash_execution_evidence_v3(bars, _terms())

    # At 1.25, a declared 0.50 grid has two equally near ticks.
    bars = _bars()
    bars.loc[0, "open"] = 1.25
    bars.loc[0, "close"] = 1.5
    bars.loc[0, "high"] = 2.0
    bars.loc[0, "low"] = 1.0
    bars.loc[1, "open"] = 1.5
    bars.loc[1, "close"] = 1.5
    bars.loc[1, "high"] = 2.0
    bars.loc[1, "low"] = 1.0
    with pytest.raises(ValueError, match="ambiguous midpoint"):
        materialize_cash_execution_evidence_v3(
            bars, replace(_terms(), price_scale=1, price_increment=5)
        )


def test_v2_contract_remains_unchanged_for_exact_tick_inputs() -> None:
    from dataloader.cash_execution_evidence import materialize_cash_execution_evidence_v2

    bars = _bars(763.15)
    bars["open"] = 763.15
    rows = materialize_cash_execution_evidence_v2(bars, _terms())
    assert list(rows["open_price_atoms"]) == ["76315", "76315"]


def test_v3_prior_capacity_excludes_delayed_same_row_and_open_boundary() -> None:
    template = _bars().iloc[0].to_dict()
    def bar(row_id, event, available):
        return {**template, "source_row_id": row_id, "event_timestamp": event,
                "available_timestamp": available, "bar_open_timestamp": event}

    open_at = "2026-09-21T13:30:00Z"
    parent = pd.DataFrame([bar("same", "2026-09-21T20:00:00Z", "2026-09-21T20:00:00Z")])
    parent.loc[0, "bar_open_timestamp"] = open_at
    capacities = pd.DataFrame([
        bar("eligible", "2026-09-17T20:00:00Z", "2026-09-17T20:00:00Z"),
        bar("delayed", "2026-09-18T20:00:00Z", "2026-09-22T20:00:00Z"),
        bar("same", "2026-09-19T20:00:00Z", "2026-09-19T20:00:00Z"),
        bar("boundary", open_at, open_at),
    ])
    result = materialize_cash_execution_evidence_v3(parent, _terms(), capacity_bars=capacities)
    assert result.loc[0, "capacity_source_row_id"] == "eligible"
    assert result.loc[0, "capacity_completed_at"] == pd.Timestamp("2026-09-17T20:00:00Z")


def test_v3_accepts_exact_us_pre_decimalization_sixtyfourth_ticks_on_subcent_grid() -> None:
    # Exact SPY 1993-01-29..2001-01-19 Yahoo Finance quotes:
    # 43.96875 = 1407/32 -> 43969 (nearest mill, residual 0.00025)
    # 43.9375  = 703/16  -> 43938 (exact midpoint 43937.5 -> round-half-even to 43938)
    # 44.8125  = 717/16  -> 44812 (exact midpoint 44812.5 -> round-half-even to 44812)
    # 133.453125 = 8541/64 -> 133453 (nearest mill, residual 0.000125)
    # 134.015625 = 8577/64 -> 134016 (nearest mill, residual 0.000375)
    bars = pd.DataFrame(
        [
            {
                "source_row_id": "spy-1993-01-29",
                "execution_stream_id": "execution_daily",
                "symbol": "SPY",
                "session_label": "1993-01-29",
                "event_timestamp": "1993-01-29T21:00:00Z",
                "available_timestamp": "1993-01-29T21:00:00Z",
                "bar_open_timestamp": "1993-01-29T14:30:00Z",
                "open": 43.96875,
                "high": 43.96875,
                "low": 43.75,
                "close": 43.9375,
                "volume": 1003200.0,
            },
            {
                "source_row_id": "spy-1993-02-03",
                "execution_stream_id": "execution_daily",
                "symbol": "SPY",
                "session_label": "1993-02-03",
                "event_timestamp": "1993-02-03T21:00:00Z",
                "available_timestamp": "1993-02-03T21:00:00Z",
                "bar_open_timestamp": "1993-02-03T14:30:00Z",
                "open": 44.40625,
                "high": 44.84375,
                "low": 44.375,
                "close": 44.8125,
                "volume": 529400.0,
            },
            {
                "source_row_id": "spy-2001-01-19",
                "execution_stream_id": "execution_daily",
                "symbol": "SPY",
                "session_label": "2001-01-19",
                "event_timestamp": "2001-01-19T21:00:00Z",
                "available_timestamp": "2001-01-19T21:00:00Z",
                "bar_open_timestamp": "2001-01-19T14:30:00Z",
                "open": 133.453125,
                "high": 136.25,
                "low": 133.0,
                "close": 134.015625,
                "volume": 9000000.0,
            },
        ]
    )
    terms = replace(_terms(), price_scale=3, price_increment=1, money_scale=9)
    result = materialize_cash_execution_evidence_v3(bars, terms)

    assert list(result["open_price_atoms"]) == ["43969", "44406", "133453"]
    assert list(result["close_price_atoms"]) == ["43938", "44812", "134016"]
    assert list(result["open_source_precision"]) == [
        "exact_fractional_sixtyfourth_float64",
        "exact_fractional_sixtyfourth_float64",
        "exact_fractional_sixtyfourth_float64",
    ]
    assert list(result["close_source_precision"]) == [
        "exact_fractional_sixtyfourth_float64",
        "exact_fractional_sixtyfourth_float64",
        "exact_fractional_sixtyfourth_float64",
    ]
    assert list(result["open_normalization_method"]) == [
        "nearest_tick_round_half_even_from_exact_sixtyfourth",
        "nearest_tick_round_half_even_from_exact_sixtyfourth",
        "nearest_tick_round_half_even_from_exact_sixtyfourth",
    ]
    assert list(result["close_normalization_method"]) == [
        "nearest_tick_round_half_even_from_exact_sixtyfourth",
        "nearest_tick_round_half_even_from_exact_sixtyfourth",
        "nearest_tick_round_half_even_from_exact_sixtyfourth",
    ]
    assert result.loc[0, "open_source_f64_bits"] == "4045fc0000000000"
    assert result.loc[0, "close_source_f64_bits"] == "4045f80000000000"


def test_v3_rejects_non_sixtyfourth_bad_prices_and_coarse_cent_grid_fractional_ticks() -> None:
    terms_scale3 = replace(_terms(), price_scale=3, price_increment=1, money_scale=9)

    # Corrupted arbitrary off-tick price near 43.96875 must fail closed.
    bars = _bars(43.9688)
    with pytest.raises(ValueError, match="not exactly widened from binary32"):
        materialize_cash_execution_evidence_v3(bars, terms_scale3)

    # Binary32-widened price outside half binary32 ULP that is NOT an exact 1/16, 1/32, 1/64 tick must fail closed.
    bars = _bars(float(struct.unpack("!f", struct.pack("!f", 43.96885))[0]))
    with pytest.raises(ValueError, match="outside half binary32 ULP"):
        materialize_cash_execution_evidence_v3(bars, terms_scale3)

    # Finer dyadic denominator (1/128 = 0.0078125) is outside historical 1/64 US equity tick boundary and must fail closed.
    bars = _bars(43.9765625)
    with pytest.raises(ValueError, match="outside half binary32 ULP"):
        materialize_cash_execution_evidence_v3(bars, terms_scale3)

    # Coarse cent grid (price_scale=2, tick=0.01 > 0.001) must NOT silently round 1/32 or 1/16 fractional prices.
    bars = _bars(43.96875)
    with pytest.raises(ValueError, match="outside half binary32 ULP"):
        materialize_cash_execution_evidence_v3(bars, _terms())
