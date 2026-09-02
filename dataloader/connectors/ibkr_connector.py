"""Bounded ib_insync acquisition adapter for Rust ingress."""

from __future__ import annotations

import sys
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
                    durationStr="1 Y",
                    barSizeSetting="1 day",
                    whatToShow="ADJUSTED_LAST",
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

    class Adapter:
        @staticmethod
        def produce_transport(
            payload: Mapping[str, Any], **producer_kwargs: Any
        ) -> dict[str, Any]:
            return produce_transport(
                payload,
                client=client,
                contract_factory=contract_factory,
                **producer_kwargs,
            )

    return run_python_arrow_ingress(request, adapter=Adapter(), **kwargs)
