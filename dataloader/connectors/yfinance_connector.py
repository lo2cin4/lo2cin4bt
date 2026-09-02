"""Bounded yfinance acquisition adapter for Rust-certified Arrow ingress."""

from __future__ import annotations

import threading
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Mapping

import numpy as np
import pandas as pd

from dataloader.connectors.arrow_ingress import (
    PRODUCTION_BATCH_ROWS,
    PRODUCTION_MAX_LIVE_BYTES,
    PythonLiveByteLedger,
    TransportSession,
    normalize_provider_event_key,
    new_arrow_builder,
    new_ipc_writer,
    reference_availability_evidence,
    run_python_arrow_ingress,
)
from runtime_contracts.provider_authority import MarketDataContractError


PROVIDER_ID = "yfinance"
CONNECTOR_ID = "yfinance_python_v1"
MAX_NATIVE_RESPONSE_BYTES = PRODUCTION_MAX_LIVE_BYTES
_YFINANCE_DOWNLOAD_LOCK = threading.RLock()
TEST_NATIVE_ERROR = SimpleNamespace(kind="timeout", message="provider timed out")


def _new_arrow_builder(*args: Any, **kwargs: Any) -> Any:
    return new_arrow_builder(*args, **kwargs)


def _new_ipc_writer(*args: Any, **kwargs: Any) -> Any:
    return new_ipc_writer(*args, **kwargs)


def _parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _time_text(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def plan_safe_request_units(
    request: Mapping[str, Any], *, reservation_ledger: Any | None = None
) -> list[dict[str, Any]]:
    """Cover the full symbol/window product in fixed, conservatively safe units."""

    start = _parse_time(str(request["window"]["start"]))
    end = _parse_time(str(request["window"]["end_exclusive"]))
    symbols = list(request["symbols"])
    units: list[dict[str, Any]] = []
    cursor = start
    while cursor < end:
        next_cursor = min(cursor + timedelta(days=366), end)
        estimated_sessions = max(1, (next_cursor - cursor).days)
        symbol_limit = max(1, PRODUCTION_BATCH_ROWS // estimated_sessions)
        for offset in range(0, len(symbols), symbol_limit):
            unit_symbols = symbols[offset : offset + symbol_limit]
            rows = estimated_sessions * len(unit_symbols)
            estimated_bytes = min(MAX_NATIVE_RESPONSE_BYTES, max(1024, rows * 256))
            reservation_id = f"{offset}:{_time_text(cursor)}:{_time_text(next_cursor)}"
            reservation = None
            if reservation_ledger is not None:
                reservation = reservation_ledger.reserve(reservation_id)
            try:
                units.append(
                    {
                        "window": {
                            "start": _time_text(cursor),
                            "end_exclusive": _time_text(next_cursor),
                            "boundary": "left_closed_right_open",
                        },
                        "symbols": unit_symbols,
                        "estimated_sessions": estimated_sessions,
                        "estimated_native_rows": rows,
                        "estimated_native_bytes": estimated_bytes,
                    }
                )
            finally:
                if reservation_ledger is not None:
                    reservation_ledger.release(reservation)
        cursor = next_cursor
    return units


def _native_symbols(frame: pd.DataFrame) -> list[str]:
    if not isinstance(frame.columns, pd.MultiIndex):
        return []
    fields = {"Open", "High", "Low", "Close", "Volume"}
    level0 = {str(item) for item in frame.columns.get_level_values(0)}
    symbol_level = 1 if fields & level0 else 0
    return list(
        dict.fromkeys(
            str(item) for item in frame.columns.get_level_values(symbol_level)
        )
    )


def _series(frame: pd.DataFrame, field: str, symbol: str) -> pd.Series:
    if isinstance(frame.columns, pd.MultiIndex):
        if (field, symbol) in frame.columns:
            return frame[(field, symbol)]
        if (symbol, field) in frame.columns:
            return frame[(symbol, field)]
    if field in frame.columns:
        return frame[field]
    raise MarketDataContractError(
        "yfinance_native_schema_invalid",
        f"yfinance response is missing {field} for {symbol}",
        provider=PROVIDER_ID,
        details={"connector_id": CONNECTOR_ID, "symbol": symbol, "field": field},
    )


def _rows_from_frame(
    frame: pd.DataFrame,
    *,
    symbols: list[str],
    request: Mapping[str, Any],
    source_unit_id: str,
    source_unit_ordinal: int,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    ordinal = 0
    reference = request["stream_role"] == "reference"
    prepared: list[tuple[str, dict[str, pd.Series], pd.Series]] = []
    for symbol in symbols:
        fields = {
            name: _series(frame, name, symbol)
            for name in ("Open", "High", "Low", "Close", "Volume")
        }
        values = pd.DataFrame(
            {
                "open": pd.to_numeric(fields["Open"], errors="coerce"),
                "high": pd.to_numeric(fields["High"], errors="coerce"),
                "low": pd.to_numeric(fields["Low"], errors="coerce"),
                "close": pd.to_numeric(fields["Close"], errors="coerce"),
                "volume": pd.to_numeric(fields["Volume"], errors="coerce"),
            },
            index=frame.index,
        )
        finite = np.isfinite(values.to_numpy(dtype=float)).all(axis=1)
        # Keep structural OHLC bounds in the Rust canonical validator.  The
        # Python edge only decides whether a row is available; duplicating the
        # invariant here would create a second authority and change existing
        # connector error semantics.
        valid = finite & (values["volume"] >= 0)
        valid_positions = np.flatnonzero(valid)
        if valid_positions.size == 0:
            raise MarketDataContractError(
                "yfinance_no_valid_ohlcv",
                f"yfinance returned no valid OHLCV rows for {symbol}",
                provider=PROVIDER_ID,
                details={"symbol": symbol},
            )
        prepared.append((symbol, fields, pd.Series(valid, index=frame.index)))
    common_start = None
    if request.get("start_policy") == "common_available":
        common_start = max(
            valid.index[np.flatnonzero(valid)[0]] for _, _, valid in prepared
        )
    for symbol, fields, valid in prepared:
        invalid_after_start = ~valid
        if common_start is not None:
            invalid_after_start &= frame.index >= common_start
        if invalid_after_start.any():
            first_invalid = frame.index[np.flatnonzero(invalid_after_start)[0]]
            raise MarketDataContractError(
                "yfinance_invalid_ohlcv",
                f"yfinance returned invalid OHLCV values for {symbol}",
                provider=PROVIDER_ID,
                details={"symbol": symbol, "event_time": str(first_invalid)},
            )
        for key in frame.index:
            if common_start is not None and key < common_start:
                continue
            ordinal += 1
            event_key = normalize_provider_event_key(key, request)
            if reference:
                rows.append(
                    {
                        "source_unit_id": source_unit_id,
                        "source_unit_ordinal": source_unit_ordinal,
                        "feature_id": str(request["feature_id"]),
                        "symbol": symbol,
                        "native_event_key": event_key,
                        "value": float(fields["Close"].loc[key]),
                        "availability_evidence": reference_availability_evidence(request),
                        "native_row_ordinal": ordinal,
                    }
                )
            else:
                rows.append(
                    {
                        "source_unit_id": source_unit_id,
                        "source_unit_ordinal": source_unit_ordinal,
                        "symbol": symbol,
                        "native_event_key": event_key,
                        "open": float(fields["Open"].loc[key]),
                        "high": float(fields["High"].loc[key]),
                        "low": float(fields["Low"].loc[key]),
                        "close": float(fields["Close"].loc[key]),
                        "volume": float(fields["Volume"].loc[key]),
                        "native_row_ordinal": ordinal,
                    }
                )
    return rows


def _frame_native_size(frame: pd.DataFrame, symbol_count: int) -> tuple[int, int]:
    rows = len(frame) * max(1, symbol_count)
    byte_count = int(frame.memory_usage(index=True, deep=True).sum())
    return rows, byte_count


def _enforce_native_cap(rows: int, byte_count: int) -> None:
    if rows > PRODUCTION_BATCH_ROWS:
        raise MarketDataContractError(
            "python_connector_native_row_limit_exceeded",
            "yfinance response exceeds the fixed native row limit",
            provider=PROVIDER_ID,
            details={"observed_rows": rows, "limit_rows": PRODUCTION_BATCH_ROWS},
        )
    if byte_count > MAX_NATIVE_RESPONSE_BYTES:
        raise MarketDataContractError(
            "python_connector_native_byte_limit_exceeded",
            "yfinance response exceeds the fixed native byte limit",
            provider=PROVIDER_ID,
            details={
                "observed_bytes": byte_count,
                "limit_bytes": MAX_NATIVE_RESPONSE_BYTES,
            },
        )


def _attempt(
    request: Mapping[str, Any],
    unit: Mapping[str, Any],
    symbols: list[str],
    reason: str,
    outcome: str,
    ordinal: int,
) -> dict[str, Any]:
    return {
        "attempt_ordinal": ordinal,
        "connector_id": CONNECTOR_ID,
        "endpoint_family": "yfinance.download",
        "window": unit["window"],
        "symbols": symbols,
        "price_basis": request["price_basis"],
        "reason": reason,
        "outcome": outcome,
    }


def _download(
    client: Any, request: Mapping[str, Any], unit: Mapping[str, Any], symbols: list[str]
) -> pd.DataFrame:
    # yfinance rejects a literal trailing ``Z`` in some released versions even
    # though the connector contract uses UTC ISO-8601 windows.  Convert the
    # fixed contract window to timezone-aware Python datetimes at this boundary;
    # the requested window and identity remain unchanged.
    start = pd.Timestamp(unit["window"]["start"]).to_pydatetime()
    end = pd.Timestamp(unit["window"]["end_exclusive"]).to_pydatetime()
    with _YFINANCE_DOWNLOAD_LOCK:
        return client.download(
            tickers=symbols,
            start=start,
            end=end,
            interval="1d",
            auto_adjust=request["price_basis"] == "split_dividend_adjusted",
            threads=False,
            progress=False,
        )


def produce_transport(
    request: Mapping[str, Any],
    *,
    scratch_root: Path | str,
    client: Any,
    cancellation_check: Callable[[], bool],
    live_byte_ledger: Any | None = None,
) -> dict[str, Any]:
    ledger = live_byte_ledger or PythonLiveByteLedger()
    session: TransportSession | None = None
    attempts: list[dict[str, Any]] = []
    max_rows = 0
    max_bytes = 0
    source_ordinal = 0
    try:
        for unit in plan_safe_request_units(request):
            if cancellation_check():
                raise MarketDataContractError(
                    "python_connector_canceled",
                    "Connector request canceled",
                    provider=PROVIDER_ID,
                )
            requested = list(unit["symbols"])
            response = _download(client, request, unit, requested)
            returned = [
                symbol for symbol in requested if symbol in _native_symbols(response)
            ]
            native_rows, native_bytes = _frame_native_size(response, len(returned))
            _enforce_native_cap(native_rows, native_bytes)
            max_rows, max_bytes = (
                max(max_rows, native_rows),
                max(max_bytes, native_bytes),
            )
            missing = [symbol for symbol in requested if symbol not in returned]
            attempts.append(
                _attempt(
                    request,
                    unit,
                    requested,
                    "initial",
                    "partial" if missing else "success",
                    len(attempts) + 1,
                )
            )
            responses: list[tuple[pd.DataFrame, list[str], int, int]] = [
                (response, returned, native_rows, native_bytes)
            ]
            if missing:
                retry = _download(client, request, unit, missing)
                retry_returned = [
                    symbol for symbol in missing if symbol in _native_symbols(retry)
                ]
                retry_rows, retry_bytes = _frame_native_size(retry, len(retry_returned))
                _enforce_native_cap(retry_rows, retry_bytes)
                max_rows, max_bytes = (
                    max(max_rows, retry_rows),
                    max(max_bytes, retry_bytes),
                )
                attempts.append(
                    _attempt(
                        request,
                        unit,
                        missing,
                        "partial_missing_symbols",
                        "success" if len(retry_returned) == len(missing) else "partial",
                        len(attempts) + 1,
                    )
                )
                responses.append((retry, retry_returned, retry_rows, retry_bytes))
                still_missing = [
                    symbol for symbol in missing if symbol not in retry_returned
                ]
                if still_missing:
                    raise MarketDataContractError(
                        "yfinance_missing_symbols",
                        "yfinance response omitted requested symbols",
                        provider=PROVIDER_ID,
                        details={"symbols": still_missing},
                    )
            for native_frame, symbols, response_rows, response_bytes in responses:
                if not symbols:
                    continue
                native_reservation = ledger.reserve(
                    "native_response", max(1, response_bytes)
                )
                extracted_reservation = ledger.reserve(
                    "extracted_values", max(1, response_rows * 96)
                )
                builder_reservation = ledger.reserve(
                    "arrow_builder", max(1, response_rows * 64)
                )
                try:
                    source_ordinal += 1
                    unit_id = f"{','.join(symbols)}:{unit['window']['start']}:{unit['window']['end_exclusive']}"
                    rows = _rows_from_frame(
                        native_frame,
                        symbols=symbols,
                        request=request,
                        source_unit_id=unit_id,
                        source_unit_ordinal=source_ordinal,
                    )
                    if session is None:
                        session = TransportSession(
                            request,
                            scratch_root=scratch_root,
                            live_byte_ledger=ledger,
                            builder_factory=_new_arrow_builder,
                            writer_factory=_new_ipc_writer,
                        )
                    for offset in range(0, len(rows), PRODUCTION_BATCH_ROWS):
                        session.append_batch(
                            rows[offset : offset + PRODUCTION_BATCH_ROWS],
                            source_units=[
                                {
                                    "source_unit_id": unit_id,
                                    "source_unit_ordinal": source_ordinal,
                                }
                            ],
                        )
                finally:
                    ledger.release(builder_reservation)
                    ledger.release(extracted_reservation)
                    ledger.release(native_reservation)
        if session is None:
            raise MarketDataContractError(
                "python_connector_empty_response",
                "yfinance returned no rows",
                provider=PROVIDER_ID,
            )
        return session.finish(
            attempts=attempts, max_native_rows=max_rows, max_native_bytes=max_bytes
        )
    except Exception:
        if session is not None:
            session.abort()
        raise
    finally:
        close = getattr(client, "close", None)
        if callable(close):
            close()


def map_native_error(error: Any) -> None:
    raise MarketDataContractError(
        "yfinance_provider_timeout",
        str(getattr(error, "message", error)),
        provider=PROVIDER_ID,
        details={"connector_id": CONNECTOR_ID},
    )


def run_ingress(request: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
    import yfinance as client

    class Adapter:
        @staticmethod
        def produce_transport(
            payload: Mapping[str, Any], **producer_kwargs: Any
        ) -> dict[str, Any]:
            return produce_transport(payload, client=client, **producer_kwargs)

    return run_python_arrow_ingress(request, adapter=Adapter(), **kwargs)
