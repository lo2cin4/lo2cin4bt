"""Bounded ib_insync acquisition adapter for Rust ingress."""

from __future__ import annotations

import math
import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Mapping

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


PROVIDER_ID = "ibkr"
CONNECTOR_ID = "ibkr_python_v1"
MAX_NATIVE_RESPONSE_BYTES = PRODUCTION_MAX_LIVE_BYTES
TEST_NATIVE_ERROR = SimpleNamespace(
    kind="entitlement", message="market-data subscription denied"
)


def _new_arrow_builder(*args: Any, **kwargs: Any) -> Any:
    return new_arrow_builder(*args, **kwargs)


def _new_ipc_writer(*args: Any, **kwargs: Any) -> Any:
    return new_ipc_writer(*args, **kwargs)


def _enforce_cap(bars: list[Any]) -> tuple[int, int]:
    rows = len(bars)
    byte_count = max(1, sum(sys.getsizeof(bar) for bar in bars))
    if rows > PRODUCTION_BATCH_ROWS:
        raise MarketDataContractError(
            "python_connector_native_row_limit_exceeded",
            "IBKR response exceeds the fixed native row limit",
            provider=PROVIDER_ID,
            details={"observed_rows": rows, "limit_rows": PRODUCTION_BATCH_ROWS},
        )
    if byte_count > MAX_NATIVE_RESPONSE_BYTES:
        raise MarketDataContractError(
            "python_connector_native_byte_limit_exceeded",
            "IBKR response exceeds the fixed native byte limit",
            provider=PROVIDER_ID,
            details={
                "observed_bytes": byte_count,
                "limit_bytes": MAX_NATIVE_RESPONSE_BYTES,
            },
        )
    return rows, byte_count


def _bar_rows(
    bars: list[Any],
    *,
    request: Mapping[str, Any],
    symbol: str,
    source_unit_id: str,
    source_unit_ordinal: int,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for ordinal, bar in enumerate(bars, start=1):
        event_key = normalize_provider_event_key(getattr(bar, "date"), request)
        if request["stream_role"] == "reference":
            rows.append(
                {
                    "source_unit_id": source_unit_id,
                    "source_unit_ordinal": source_unit_ordinal,
                    "feature_id": str(request["feature_id"]),
                    "symbol": symbol,
                    "native_event_key": event_key,
                    "value": float(getattr(bar, "close")),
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
                    "open": float(getattr(bar, "open")),
                    "high": float(getattr(bar, "high")),
                    "low": float(getattr(bar, "low")),
                    "close": float(getattr(bar, "close")),
                    "volume": float(getattr(bar, "volume")),
                    "native_row_ordinal": ordinal,
                }
            )
    return rows


_IBKR_BAR_SIZES: dict[tuple[int, str], str] = {
    (1, "day"): "1 day",
    (1, "hour"): "1 hour",
    (30, "minute"): "30 mins",
    (15, "minute"): "15 mins",
    (5, "minute"): "5 mins",
    (1, "minute"): "1 min",
}
_IBKR_WHAT_TO_SHOW: dict[str, str] = {
    "split_adjusted": "TRADES",
    "split_dividend_adjusted": "ADJUSTED_LAST",
}


def _duration_str(window: Any) -> str:
    if not isinstance(window, Mapping):
        raise MarketDataContractError(
            "ibkr_invalid_window",
            "IBKR request window must be a mapping with start and end_exclusive",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID},
        )
    try:
        start_dt = datetime.fromisoformat(str(window["start"]).replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(
            str(window["end_exclusive"]).replace("Z", "+00:00")
        )
    except (KeyError, ValueError, TypeError) as exc:
        raise MarketDataContractError(
            "ibkr_invalid_window",
            "IBKR request window start and end_exclusive must be ISO-8601 timestamps",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID},
        ) from exc
    seconds = (end_dt - start_dt).total_seconds()
    if seconds <= 0:
        raise MarketDataContractError(
            "ibkr_invalid_window",
            "IBKR request window end_exclusive must be after start",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID},
        )
    days = max(math.ceil(seconds / 86_400), 1)
    if days <= 7:
        return f"{days} D"
    if days <= 31:
        return "1 M"
    if days <= 365:
        return "1 Y"
    return f"{math.ceil(days / 365)} Y"


def _bar_size_setting(bar_spec: Any) -> str:
    if not isinstance(bar_spec, Mapping):
        raise MarketDataContractError(
            "ibkr_unsupported_bar_spec",
            "IBKR requires a typed bar_spec mapping",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID},
        )
    aggregation = bar_spec.get("aggregation", "time")
    step = bar_spec.get("step")
    unit = bar_spec.get("unit")
    if (
        aggregation != "time"
        or not isinstance(step, int)
        or isinstance(step, bool)
        or step <= 0
        or not isinstance(unit, str)
    ):
        raise MarketDataContractError(
            "ibkr_unsupported_bar_spec",
            "IBKR requires a positive time-aggregated bar_spec",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID, "bar_spec": dict(bar_spec)},
        )
    bar_size = _IBKR_BAR_SIZES.get((step, unit))
    if bar_size is None:
        raise MarketDataContractError(
            "ibkr_unsupported_bar_spec",
            f"IBKR does not support bar_spec step={step}, unit={unit}",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID, "bar_spec": dict(bar_spec)},
        )
    return bar_size


def _what_to_show(price_basis: Any) -> str:
    what = _IBKR_WHAT_TO_SHOW.get(str(price_basis or ""))
    if what is None:
        raise MarketDataContractError(
            "ibkr_unsupported_price_basis",
            f"IBKR does not support price_basis={price_basis!r}",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID, "price_basis": price_basis},
        )
    return what


def produce_transport(
    request: Mapping[str, Any],
    *,
    scratch_root: Path | str,
    client: Any,
    contract_factory: Any,
    cancellation_check: Callable[[], bool],
    live_byte_ledger: Any | None = None,
) -> dict[str, Any]:
    ledger = live_byte_ledger or PythonLiveByteLedger()
    session: TransportSession | None = None
    attempts: list[dict[str, Any]] = []
    max_rows = 0
    max_bytes = 0
    contract_identities: list[dict[str, Any]] = []
    try:
        duration_str = _duration_str(request.get("window"))
        bar_size_setting = _bar_size_setting(request.get("bar_spec"))
        what_to_show = _what_to_show(request.get("price_basis"))
        for source_ordinal, symbol in enumerate(request["symbols"], start=1):
            if cancellation_check():
                raise MarketDataContractError(
                    "python_connector_canceled",
                    "Connector request canceled",
                    provider=PROVIDER_ID,
                )
            contract = contract_factory(str(symbol))
            qualified = client.qualifyContracts(contract)
            if len(qualified) != 1 or int(getattr(qualified[0], "conId", 0)) <= 0:
                raise MarketDataContractError(
                    "ibkr_contract_qualification_failed",
                    "IBKR did not return exactly one qualified contract",
                    provider=PROVIDER_ID,
                    details={"connector_id": CONNECTOR_ID, "symbol": symbol},
                )
            contract = qualified[0]
            contract_identities.append(
                {
                    "symbol": str(symbol),
                    "con_id": int(contract.conId),
                    "exchange": str(getattr(contract, "exchange", "")),
                    "currency": str(getattr(contract, "currency", "")),
                }
            )
            bars = list(
                client.reqHistoricalData(
                    contract,
                    endDateTime=request["window"]["end_exclusive"],
                    durationStr=duration_str,
                    barSizeSetting=bar_size_setting,
                    whatToShow=what_to_show,
                    useRTH=True,
                    formatDate=2,
                    keepUpToDate=False,
                )
            )
            native_rows, native_bytes = _enforce_cap(bars)
            max_rows, max_bytes = (
                max(max_rows, native_rows),
                max(max_bytes, native_bytes),
            )
            attempts.append(
                {
                    "attempt_ordinal": len(attempts) + 1,
                    "connector_id": CONNECTOR_ID,
                    "endpoint_family": "ibkr.reqHistoricalData",
                    "window": request["window"],
                    "symbols": [str(symbol)],
                    "price_basis": request["price_basis"],
                    "reason": "initial",
                    "outcome": "success" if native_rows else "empty",
                }
            )
            if not bars:
                continue
            native_reservation = ledger.reserve("native_response", native_bytes)
            extracted_reservation = ledger.reserve(
                "extracted_values", max(1, native_rows * 96)
            )
            builder_reservation = ledger.reserve(
                "arrow_builder", max(1, native_rows * 64)
            )
            try:
                unit_id = f"{symbol}:conId={contract.conId}:{request['window']['start']}:{request['window']['end_exclusive']}"
                rows = _bar_rows(
                    bars,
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
        if session is None:
            raise MarketDataContractError(
                "python_connector_empty_response",
                "IBKR returned no rows",
                provider=PROVIDER_ID,
            )
        primary = contract_identities[0]
        return session.finish(
            attempts=attempts,
            max_native_rows=max_rows,
            max_native_bytes=max_bytes,
            request_identity_extra={
                "provider_contract_identity": {
                    "con_id": primary["con_id"],
                    "symbol": primary["symbol"],
                    "exchange": primary["exchange"],
                    "currency": primary["currency"],
                    "qualified_contracts": contract_identities,
                }
            },
        )
    except Exception:
        if session is not None:
            session.abort()
        raise
    finally:
        disconnect = getattr(client, "disconnect", None)
        if callable(disconnect):
            disconnect()


def map_native_error(error: Any) -> None:
    raise MarketDataContractError(
        "ibkr_entitlement_denied",
        str(getattr(error, "message", error)),
        provider=PROVIDER_ID,
        details={"connector_id": CONNECTOR_ID},
    )


def run_ingress(request: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
    try:
        from ib_insync import IB, Stock  # type: ignore[import-not-found]
    except ImportError as exc:
        raise MarketDataContractError(
            "ibkr_sdk_unavailable",
            "IBKR connector requires the ib_insync SDK",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID},
        ) from exc
    options = request.get("provider_options") or {}
    client = IB()
    client.connect(
        str(options.get("host", "127.0.0.1")),
        int(options.get("port", 7497)),
        clientId=int(options.get("client_id", 1)),
        readonly=True,
    )

    def contract_factory(symbol: str) -> Any:
        return Stock(symbol, "SMART", str(options.get("currency", "USD")))

    producer_entered = False

    class Adapter:
        @staticmethod
        def produce_transport(
            payload: Mapping[str, Any], **producer_kwargs: Any
        ) -> dict[str, Any]:
            nonlocal producer_entered
            producer_entered = True
            return produce_transport(
                payload,
                client=client,
                contract_factory=contract_factory,
                **producer_kwargs,
            )

    try:
        return run_python_arrow_ingress(request, adapter=Adapter(), **kwargs)
    finally:
        if not producer_entered:
            disconnect = getattr(client, "disconnect", None)
            if callable(disconnect):
                disconnect()
