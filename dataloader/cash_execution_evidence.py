"""Shared materializers for per-bar cash execution evidence v2 and v3."""

from __future__ import annotations

import math
import struct
from bisect import bisect_left
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import Any

import pandas as pd


_REQUIRED_BAR_FIELDS = (
    "source_row_id",
    "execution_stream_id",
    "symbol",
    "session_label",
    "event_timestamp",
    "available_timestamp",
    "bar_open_timestamp",
    "open",
    "close",
    "volume",
)


@dataclass(frozen=True)
class CashInstrumentTerms:
    """Explicit instrument, settlement, precision, and source declarations."""

    symbol: str
    instrument_id: str
    settlement_currency: str
    price_scale: int
    price_increment: int
    quantity_scale: int
    quantity_increment: int
    money_scale: int
    money_increment: int
    price_basis: str
    corporate_action_status: str
    raw_price_source_identity: str
    capacity_source_identity: str
    currency_source_identity: str

    def __post_init__(self) -> None:
        for field in (
            "symbol",
            "instrument_id",
            "settlement_currency",
            "price_basis",
            "corporate_action_status",
            "raw_price_source_identity",
            "capacity_source_identity",
            "currency_source_identity",
        ):
            if not str(getattr(self, field) or "").strip():
                raise ValueError(f"explicit {field} is required")
        if self.price_basis != "raw_tradable":
            raise ValueError("cash evidence v2 currently requires raw_tradable price_basis")
        if self.corporate_action_status not in {"none", "stock_basis_action_evidence"}:
            raise ValueError("cash evidence v2 requires corporate_action_status none")
        for scale_name in ("price_scale", "quantity_scale", "money_scale"):
            scale = getattr(self, scale_name)
            if type(scale) is not int or not 0 <= scale <= 18:
                raise ValueError(f"{scale_name} must be an integer within 0..18")
        for increment_name in (
            "price_increment",
            "quantity_increment",
            "money_increment",
        ):
            increment = getattr(self, increment_name)
            if type(increment) is not int or increment <= 0:
                raise ValueError(f"{increment_name} must be a positive integer")


def _text(value: Any, field: str) -> str:
    result = str(value or "").strip()
    if not result:
        raise ValueError(f"canonical OHLC {field} is required")
    return result


def _timestamp(value: Any, field: str) -> pd.Timestamp:
    try:
        result = pd.Timestamp(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"canonical OHLC {field} is invalid") from exc
    if result.tzinfo is None:
        raise ValueError(f"canonical OHLC {field} must include a timezone")
    return result.tz_convert("UTC")


def _atoms_from_float(
    value: Any, *, scale: int, increment: int, field: str, positive: bool
) -> str:
    if isinstance(value, bool):
        raise ValueError(f"canonical OHLC {field} must be finite numeric data")
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"canonical OHLC {field} must be finite numeric data") from exc
    if not math.isfinite(number) or (number <= 0 if positive else number < 0):
        raise ValueError(f"canonical OHLC {field} is outside its valid range")
    try:
        scaled = Decimal(str(number)) * (Decimal(10) ** scale)
    except InvalidOperation as exc:
        raise ValueError(f"canonical OHLC {field} cannot be represented as atoms") from exc
    integral = scaled.to_integral_value()
    if scaled != integral:
        raise ValueError(f"canonical OHLC {field} does not exactly round-trip at declared scale")
    atoms = int(integral)
    if atoms % increment:
        raise ValueError(f"canonical OHLC {field} violates declared increment")
    restored = float(Decimal(atoms) / (Decimal(10) ** scale))
    if struct.pack("!d", restored) != struct.pack("!d", number):
        raise ValueError(f"canonical OHLC {field} does not exactly round-trip to float64")
    return str(atoms)


def _float64_bits(number: float) -> str:
    return f"{struct.unpack('!Q', struct.pack('!d', number))[0]:016x}"


_MAX_EXACT_SIXTYFOURTH_PRICE = float(1 << 40)
_HISTORICAL_FRACTIONAL_DENOMINATORS = frozenset({16, 32, 64})


def _exact_fractional_sixtyfourth_atoms(
    number: float, *, scale: int, increment: int
) -> int | None:
    """Normalize exact pre-decimalization US 1/16, 1/32, 1/64 quotes onto a sub-cent grid.

    Admits only exact IEEE-754 dyadic rationals whose reduced denominator is in
    {16, 32, 64} and only when the declared simulation price tick is <= 0.001
    (worst-case rounding residual <= 0.0005), using unbiased round-half-even.
    """
    if not math.isfinite(number) or number <= 0 or number >= _MAX_EXACT_SIXTYFOURTH_PRICE:
        return None
    if scale < 3 or increment <= 0 or increment * 1000 > 10**scale:
        return None
    exact = Fraction.from_float(number)
    if exact.denominator not in _HISTORICAL_FRACTIONAL_DENOMINATORS:
        return None
    numerator = exact.numerator * (10**scale)
    denominator = exact.denominator * increment
    quotient, remainder = divmod(numerator, denominator)
    if remainder == 0:
        return None
    twice_remainder = remainder * 2
    if twice_remainder > denominator or (
        twice_remainder == denominator and quotient % 2 == 1
    ):
        quotient += 1
    atoms = quotient * increment
    if atoms <= 0 or atoms > (1 << 127) - 1:
        return None
    return atoms


def _binary32_widening(number: float) -> tuple[int, float, Fraction] | None:
    """Return (bits, widened_value, local ULP) only for an exact f32 widening."""
    try:
        packed = struct.pack("!f", number)
    except (OverflowError, struct.error):
        return None
    widened = float(struct.unpack("!f", packed)[0])
    if struct.pack("!d", widened) != struct.pack("!d", number) or widened <= 0:
        return None
    bits = struct.unpack("!I", packed)[0]
    if bits >= 0x7F7FFFFF:
        return None
    previous = float(struct.unpack("!f", struct.pack("!I", bits - 1))[0])
    following = float(struct.unpack("!f", struct.pack("!I", bits + 1))[0])
    # At powers of two the spacing below is half the spacing above; the smaller
    # adjacent spacing is the conservative local resolution bound.
    ulp = min(
        Fraction.from_float(widened) - Fraction.from_float(previous),
        Fraction.from_float(following) - Fraction.from_float(widened),
    )
    if ulp <= 0:
        return None
    return bits, widened, ulp


def _atoms_from_float_v3(
    value: Any, *, scale: int, increment: int, field: str
) -> dict[str, str]:
    """Bind source Float64 bits to exact or tightly bounded tick atoms.

    Exact decimal ticks use the stable shortest round-trip representation that
    the existing v2 producer has always accepted. Off-tick normalization is
    allowed only for exact binary32 widenings under a uniquely resolvable tick.
    """
    if isinstance(value, bool):
        raise ValueError(f"canonical OHLC {field} must be finite numeric data")
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"canonical OHLC {field} must be finite numeric data") from exc
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"canonical OHLC {field} is outside its valid range")
    if type(scale) is not int or not 0 <= scale <= 18 or type(increment) is not int or increment <= 0:
        raise ValueError("cash evidence v3 price scale or increment is invalid")

    decimal_scale = Decimal(10) ** scale
    scaled = Decimal(str(number)) * decimal_scale
    exact_atoms = scaled.to_integral_value()
    if scaled == exact_atoms and int(exact_atoms) % increment == 0:
        atoms = int(exact_atoms)
        precision = (
            "binary32_widened_float64"
            if _binary32_widening(number) is not None
            else "float64_exact_tick"
        )
        method = "exact_tick"
    elif (
        sixtyfourth_atoms := _exact_fractional_sixtyfourth_atoms(
            number, scale=scale, increment=increment
        )
    ) is not None:
        atoms = sixtyfourth_atoms
        precision = "exact_fractional_sixtyfourth_float64"
        method = "nearest_tick_round_half_even_from_exact_sixtyfourth"
    else:
        source = _binary32_widening(number)
        if source is None:
            raise ValueError(
                f"canonical OHLC {field} is not exactly widened from binary32 and is off tick"
            )
        _source_f32_bits, _widened, ulp = source
        tick = Fraction(increment, 10**scale)
        if tick <= ulp:
            raise ValueError(
                f"canonical OHLC {field} tick increment is not larger than binary32 ULP"
            )
        scaled_ticks = Fraction.from_float(number) * 10**scale / increment
        lower_ticks = scaled_ticks.numerator // scaled_ticks.denominator
        remainder_numerator = scaled_ticks.numerator - lower_ticks * scaled_ticks.denominator
        if remainder_numerator * 2 == scaled_ticks.denominator:
            raise ValueError(f"canonical OHLC {field} is an ambiguous midpoint between ticks")
        nearest_ticks = (
            lower_ticks
            if remainder_numerator * 2 < scaled_ticks.denominator
            else lower_ticks + 1
        )
        atoms = int(nearest_ticks) * increment
        tick_value = Fraction(atoms, 10**scale)
        residual = abs(Fraction.from_float(number) - tick_value)
        if residual > ulp / 2:
            raise ValueError(f"canonical OHLC {field} residual is outside half binary32 ULP")
        precision = "binary32_widened_float64"
        method = "nearest_tick_within_half_binary32_ulp"

    if atoms <= 0 or atoms > (1 << 127) - 1 or atoms % increment:
        raise ValueError(f"canonical OHLC {field} atoms are outside supported tick bounds")
    source = _binary32_widening(number)
    return {
        "atoms": str(atoms),
        "source_f64_bits": _float64_bits(number),
        "source_precision": precision,
        "normalization_method": method,
        "binary32_source_bits": "" if source is None else f"{source[0]:08x}",
    }


def _validate_bars(frame: pd.DataFrame, label: str) -> pd.DataFrame:
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        raise ValueError(f"{label} must be a non-empty canonical OHLC DataFrame")
    missing = [field for field in _REQUIRED_BAR_FIELDS if field not in frame.columns]
    if missing:
        raise ValueError(f"{label} is missing canonical OHLC fields: {', '.join(missing)}")
    result = frame.loc[:, list(_REQUIRED_BAR_FIELDS)].copy()
    for field in ("source_row_id", "execution_stream_id", "symbol", "session_label"):
        result[field] = result[field].map(lambda value: _text(value, field))
    if result["source_row_id"].duplicated().any():
        raise ValueError(f"{label} contains duplicate source_row_id values")
    result["event_timestamp"] = result["event_timestamp"].map(
        lambda value: _timestamp(value, "event_timestamp")
    )
    result["available_timestamp"] = result["available_timestamp"].map(
        lambda value: _timestamp(value, "available_timestamp")
    )
    result["bar_open_timestamp"] = result["bar_open_timestamp"].map(
        lambda value: _timestamp(value, "bar_open_timestamp")
    )
    if result.duplicated(
        ["execution_stream_id", "symbol", "event_timestamp"]
    ).any():
        raise ValueError(f"{label} contains duplicate event timestamps for an instrument")
    if (result["available_timestamp"] < result["event_timestamp"]).any():
        raise ValueError(f"{label} availability precedes its canonical bar event")
    return result.sort_values(
        ["event_timestamp", "execution_stream_id", "symbol", "source_row_id"],
        kind="stable",
    ).reset_index(drop=True)


def materialize_cash_execution_evidence_v2(
    execution_bars: pd.DataFrame,
    terms: CashInstrumentTerms | list[CashInstrumentTerms] | tuple[CashInstrumentTerms, ...],
    *,
    capacity_bars: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Build the one-row-per-execution-bar dual-price sidecar.

    ``execution_bars`` is the exact canonical OHLC slice that will be sealed.
    ``capacity_bars`` may include earlier canonical bars from the same stream so
    the first execution row can still cite a genuinely prior completed bar.
    It defaults to ``execution_bars`` and every execution row must have a
    strictly earlier, available-by-open capacity source.
    """

    declared_terms = [terms] if isinstance(terms, CashInstrumentTerms) else list(terms)
    if not declared_terms or any(
        not isinstance(item, CashInstrumentTerms) for item in declared_terms
    ):
        raise TypeError("terms must be one or more explicit CashInstrumentTerms")
    terms_by_symbol = {item.symbol: item for item in declared_terms}
    if len(terms_by_symbol) != len(declared_terms):
        raise ValueError("instrument terms contain duplicate symbols")
    parents = _validate_bars(execution_bars, "execution_bars")
    capacities = _validate_bars(
        capacity_bars if capacity_bars is not None else execution_bars,
        "capacity_bars",
    )
    if not set(parents["symbol"]).issubset(terms_by_symbol):
        raise ValueError("instrument terms must cover execution_bars symbols")
    if set(parents["execution_stream_id"]) != set(capacities["execution_stream_id"]):
        raise ValueError("capacity_bars execution stream does not match execution_bars")
    if not set(capacities["symbol"]).issubset(terms_by_symbol):
        raise ValueError("capacity_bars symbols require explicit instrument terms")

    rows: list[dict[str, Any]] = []
    first_parent_ids = {
        str(group.iloc[0]["source_row_id"])
        for _, group in capacities.groupby(
            ["execution_stream_id", "symbol"], sort=False, dropna=False
        )
    }
    for parent in parents.to_dict(orient="records"):
        terms = terms_by_symbol[parent["symbol"]]
        open_at = parent["bar_open_timestamp"]
        candidates = capacities.loc[
            (capacities["execution_stream_id"] == parent["execution_stream_id"])
            & (capacities["symbol"] == parent["symbol"])
            & (capacities["source_row_id"] != parent["source_row_id"])
            & (capacities["event_timestamp"] < open_at)
            & (capacities["available_timestamp"] <= open_at)
        ]
        if candidates.empty and parent["source_row_id"] not in first_parent_ids:
            raise ValueError(
                f"execution row {parent['source_row_id']} has no prior completed capacity bar"
            )
        sentinel = candidates.empty
        capacity = None if sentinel else candidates.iloc[-1]
        capacity_atoms = (
            "0"
            if sentinel
            else _atoms_from_float(
                capacity["volume"],
                scale=terms.quantity_scale,
                increment=terms.quantity_increment,
                field="volume",
                positive=False,
            )
        )
        rows.append(
            {
                "source_row_id": parent["source_row_id"],
                "stream_id": parent["execution_stream_id"],
                "symbol": parent["symbol"],
                "instrument_id": terms.instrument_id,
                "event_timestamp": parent["event_timestamp"],
                "available_timestamp": parent["available_timestamp"],
                "session_label": parent["session_label"],
                "open_price_atoms": _atoms_from_float(
                    parent["open"],
                    scale=terms.price_scale,
                    increment=terms.price_increment,
                    field="open",
                    positive=True,
                ),
                "close_price_atoms": _atoms_from_float(
                    parent["close"],
                    scale=terms.price_scale,
                    increment=terms.price_increment,
                    field="close",
                    positive=True,
                ),
                "price_scale": terms.price_scale,
                "price_increment": terms.price_increment,
                "raw_price_source_identity": terms.raw_price_source_identity,
                "price_basis": terms.price_basis,
                "corporate_action_status": terms.corporate_action_status,
                "capacity_atoms": capacity_atoms,
                "quantity_scale": terms.quantity_scale,
                "quantity_increment": terms.quantity_increment,
                "capacity_completed_at": (
                    parent["event_timestamp"]
                    if sentinel
                    else capacity["event_timestamp"]
                ),
                "capacity_source_row_id": (
                    parent["source_row_id"]
                    if sentinel
                    else capacity["source_row_id"]
                ),
                "capacity_source_identity": terms.capacity_source_identity,
                "settlement_currency": terms.settlement_currency,
                "currency_source_identity": terms.currency_source_identity,
                "money_scale": terms.money_scale,
                "money_increment": terms.money_increment,
            }
        )
    return pd.DataFrame(rows)


def materialize_cash_execution_evidence_v3(
    execution_bars: pd.DataFrame,
    terms: CashInstrumentTerms | list[CashInstrumentTerms] | tuple[CashInstrumentTerms, ...],
    *,
    capacity_bars: pd.DataFrame | None = None,
    defer_native_share_units: bool = False,
) -> pd.DataFrame:
    """Build v3 dual OHLC evidence with source Float64 bit identity."""
    declared_terms = [terms] if isinstance(terms, CashInstrumentTerms) else list(terms)
    if not declared_terms or any(not isinstance(item, CashInstrumentTerms) for item in declared_terms):
        raise TypeError("terms must be one or more explicit CashInstrumentTerms")
    terms_by_symbol = {item.symbol: item for item in declared_terms}
    if len(terms_by_symbol) != len(declared_terms):
        raise ValueError("instrument terms contain duplicate symbols")
    parents = _validate_bars(execution_bars, "execution_bars")
    capacities = _validate_bars(
        capacity_bars if capacity_bars is not None else execution_bars,
        "capacity_bars",
    )
    if not set(parents["symbol"]).issubset(terms_by_symbol):
        raise ValueError("instrument terms must cover execution_bars symbols")
    if set(parents["execution_stream_id"]) != set(capacities["execution_stream_id"]):
        raise ValueError("capacity_bars execution stream does not match execution_bars")
    if not set(capacities["symbol"]).issubset(terms_by_symbol):
        raise ValueError("capacity_bars symbols require explicit instrument terms")

    capacity_groups = {}
    for key, group in capacities.groupby(
        ["execution_stream_id", "symbol"], sort=False, dropna=False
    ):
        records = group.to_dict(orient="records")
        capacity_groups[key] = ([row["event_timestamp"] for row in records], records)
    first_parent_ids = {
        str(group.iloc[0]["source_row_id"])
        for _, group in capacities.groupby(
            ["execution_stream_id", "symbol"], sort=False, dropna=False
        )
    }
    rows: list[dict[str, Any]] = []
    for parent in parents.to_dict(orient="records"):
        terms = terms_by_symbol[parent["symbol"]]
        open_at = parent["bar_open_timestamp"]
        timestamps, records = capacity_groups.get(
            (parent["execution_stream_id"], parent["symbol"]), ([], [])
        )
        index = bisect_left(timestamps, open_at) - 1
        while index >= 0:
            candidate = records[index]
            if (candidate["source_row_id"] != parent["source_row_id"]
                    and candidate["available_timestamp"] <= open_at):
                break
            index -= 1
        if index < 0 and parent["source_row_id"] not in first_parent_ids:
            raise ValueError(
                f"execution row {parent['source_row_id']} has no prior completed capacity bar"
            )
        sentinel = index < 0
        capacity = None if sentinel else records[index]
        def source_quote(value: float, field: str) -> dict[str, str]:
            if defer_native_share_units:
                number = float(value)
                if not math.isfinite(number) or number <= 0:
                    raise ValueError("native share-unit source quote must be finite and positive")
                return {"atoms": "native_share_units_pending", "source_f64_bits": _float64_bits(number),
                        "source_precision": "provider_float64_original", "normalization_method": "deferred_native_share_unit_restoration"}
            return _atoms_from_float_v3(value, scale=terms.price_scale, increment=terms.price_increment, field=field)

        open_price = source_quote(
            parent["open"], field="open",
        )
        close_price = source_quote(
            parent["close"], field="close",
        )
        rows.append({
            "source_row_id": parent["source_row_id"],
            "stream_id": parent["execution_stream_id"],
            "symbol": parent["symbol"],
            "instrument_id": terms.instrument_id,
            "event_timestamp": parent["event_timestamp"],
            "available_timestamp": parent["available_timestamp"],
            "session_label": parent["session_label"],
            "open_price_atoms": open_price["atoms"],
            "close_price_atoms": close_price["atoms"],
            "open_source_f64_bits": open_price["source_f64_bits"],
            "close_source_f64_bits": close_price["source_f64_bits"],
            "open_source_precision": open_price["source_precision"],
            "close_source_precision": close_price["source_precision"],
            "open_normalization_method": open_price["normalization_method"],
            "close_normalization_method": close_price["normalization_method"],
            "price_scale": terms.price_scale,
            "price_increment": terms.price_increment,
            "raw_price_source_identity": terms.raw_price_source_identity,
            "price_basis": terms.price_basis,
            "corporate_action_status": terms.corporate_action_status,
            "capacity_atoms": "native_share_units_pending" if defer_native_share_units else "0" if sentinel else _atoms_from_float(
                capacity["volume"], scale=terms.quantity_scale,
                increment=terms.quantity_increment, field="volume", positive=False,
            ),
            "quantity_scale": terms.quantity_scale,
            "quantity_increment": terms.quantity_increment,
            "capacity_completed_at": parent["event_timestamp"] if sentinel else capacity["event_timestamp"],
            "capacity_source_row_id": parent["source_row_id"] if sentinel else capacity["source_row_id"],
            "capacity_source_identity": terms.capacity_source_identity,
            "settlement_currency": terms.settlement_currency,
            "currency_source_identity": terms.currency_source_identity,
            "money_scale": terms.money_scale,
            "money_increment": terms.money_increment,
        })
    return pd.DataFrame(rows)
