"""One-page-at-a-time FUTU acquisition adapter for Rust ingress."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Mapping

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


PROVIDER_ID = "futu"
CONNECTOR_ID = "futu_python_v1"
MAX_NATIVE_RESPONSE_BYTES = PRODUCTION_MAX_LIVE_BYTES
TEST_NATIVE_ERROR = SimpleNamespace(kind="entitlement", message="permission denied")


def _new_arrow_builder(*args: Any, **kwargs: Any) -> Any:
    return new_arrow_builder(*args, **kwargs)


def _new_ipc_writer(*args: Any, **kwargs: Any) -> Any:
    return new_ipc_writer(*args, **kwargs)


def _enforce_cap(frame: pd.DataFrame) -> tuple[int, int]:
    rows = len(frame)
    byte_count = int(frame.memory_usage(index=True, deep=True).sum())
    if rows > PRODUCTION_BATCH_ROWS:
        raise MarketDataContractError(
            "python_connector_native_row_limit_exceeded",
            "FUTU page exceeds the fixed native row limit",
            provider=PROVIDER_ID,
            details={"observed_rows": rows, "limit_rows": PRODUCTION_BATCH_ROWS},
        )
    if byte_count > MAX_NATIVE_RESPONSE_BYTES:
        raise MarketDataContractError(
            "python_connector_native_byte_limit_exceeded",
            "FUTU page exceeds the fixed native byte limit",
            provider=PROVIDER_ID,
            details={
                "observed_bytes": byte_count,
                "limit_bytes": MAX_NATIVE_RESPONSE_BYTES,
            },
        )
    return rows, byte_count


def _page_rows(
    frame: pd.DataFrame,
    *,
    request: Mapping[str, Any],
    symbol: str,
    source_unit_id: str,
    source_unit_ordinal: int,
) -> list[dict[str, Any]]:
    output: list[dict[str, Any]] = []
    for ordinal, row in enumerate(frame.itertuples(index=False), start=1):
        event_key = normalize_provider_event_key(getattr(row, "time_key"), request)
        if request["stream_role"] == "reference":
            output.append(
                {
                    "source_unit_id": source_unit_id,
                    "source_unit_ordinal": source_unit_ordinal,
                    "feature_id": str(request["feature_id"]),
                    "symbol": symbol,
                    "native_event_key": event_key,
                    "value": float(getattr(row, "close")),
                    "availability_evidence": reference_availability_evidence(request),
                    "native_row_ordinal": ordinal,
                }
            )
        else:
            output.append(
                {
                    "source_unit_id": source_unit_id,
                    "source_unit_ordinal": source_unit_ordinal,
                    "symbol": symbol,
                    "native_event_key": event_key,
                    "open": float(getattr(row, "open")),
                    "high": float(getattr(row, "high")),
                    "low": float(getattr(row, "low")),
                    "close": float(getattr(row, "close")),
                    "volume": float(getattr(row, "volume")),
                    "native_row_ordinal": ordinal,
                }
            )
    return output


def produce_transport(
    request: Mapping[str, Any],
    *,
    scratch_root: Path | str,
    quote_context: Any,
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
        for symbol in request["symbols"]:
            page_key: Any = None
            seen_keys: set[str] = set()
            while True:
                if cancellation_check():
                    raise MarketDataContractError(
                        "python_connector_canceled",
                        "Connector request canceled",
                        provider=PROVIDER_ID,
                    )
                result_code, native_frame, next_key = (
                    quote_context.request_history_kline(
                        code=symbol,
                        start=request["window"]["start"],
                        end=request["window"]["end_exclusive"],
                        page_req_key=page_key,
                    )
                )
                if int(result_code) != 0:
                    map_native_error(native_frame)
                if next_key is not None and str(next_key) in seen_keys:
                    raise MarketDataContractError(
                        "futu_page_cursor_not_advancing",
                        "FUTU page cursor repeated",
                        provider=PROVIDER_ID,
                        details={
                            "connector_id": CONNECTOR_ID,
                            "page_key": str(next_key),
                        },
                    )
                if next_key is not None:
                    seen_keys.add(str(next_key))
                frame = (
                    native_frame
                    if isinstance(native_frame, pd.DataFrame)
                    else pd.DataFrame(native_frame)
                )
                native_rows, native_bytes = _enforce_cap(frame)
                max_rows, max_bytes = (
                    max(max_rows, native_rows),
                    max(max_bytes, native_bytes),
                )
                attempts.append(
                    {
                        "attempt_ordinal": len(attempts) + 1,
                        "connector_id": CONNECTOR_ID,
                        "endpoint_family": "futu.request_history_kline",
                        "window": request["window"],
                        "symbols": [symbol],
                        "price_basis": request["price_basis"],
                        "reason": "initial" if page_key is None else "next_page",
                        "outcome": "success" if native_rows else "empty",
                    }
                )
                if native_rows:
                    native_reservation = ledger.reserve(
                        "native_response", max(1, native_bytes)
                    )
                    extracted_reservation = ledger.reserve(
                        "extracted_values", max(1, native_rows * 96)
                    )
                    builder_reservation = ledger.reserve(
                        "arrow_builder", max(1, native_rows * 64)
                    )
                    try:
                        source_ordinal += 1
                        unit_id = f"{symbol}:page:{source_ordinal}"
                        rows = _page_rows(
                            frame,
                            request=request,
                            symbol=str(symbol),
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
                        session.append_batch(
                            rows,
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
                if next_key is None:
                    break
                page_key = next_key
        if session is None:
            raise MarketDataContractError(
                "python_connector_empty_response",
                "FUTU returned no rows",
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
        close = getattr(quote_context, "close", None)
        if callable(close):
            close()


def map_native_error(error: Any) -> None:
    raise MarketDataContractError(
        "futu_entitlement_denied",
        str(getattr(error, "message", error)),
        provider=PROVIDER_ID,
        details={"connector_id": CONNECTOR_ID},
    )


def run_ingress(request: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
    try:
        from futu import OpenQuoteContext  # type: ignore[import-not-found]
    except ImportError as exc:
        raise MarketDataContractError(
            "futu_sdk_unavailable",
            "FUTU connector requires the futu SDK",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID},
        ) from exc
    options = request.get("provider_options") or {}
    context = OpenQuoteContext(
        host=str(options.get("host", "127.0.0.1")),
        port=int(options.get("port", 11111)),
    )

    producer_entered = False

    class Adapter:
        @staticmethod
        def produce_transport(
            payload: Mapping[str, Any], **producer_kwargs: Any
        ) -> dict[str, Any]:
            nonlocal producer_entered
            producer_entered = True
            return produce_transport(payload, quote_context=context, **producer_kwargs)

    try:
        return run_python_arrow_ingress(request, adapter=Adapter(), **kwargs)
    finally:
        if not producer_entered:
            close = getattr(context, "close", None)
            if callable(close):
                close()
